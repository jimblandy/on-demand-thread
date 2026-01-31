/*! A worker thread that exits when it's idle, and automatically restarts when given more work.
!*/

use std::collections::VecDeque;
use std::panic::UnwindSafe;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

/// A worker thread that exits when idle.
///
/// A `LazyIdleThread` processes a queue of work items on a separate worker
/// thread. You supply a closure for the worker to call on each work item.
///
/// If the worker thread is idle for more than a duration that you supply, it
/// exits. (This is what makes it "lazy".) If you submit new work, the
/// `LazyIdleThread` will automatically start a new worker thread for it. Work
/// items will not be lost even if a worker thread decides to exit just as new
/// work is submitted.
///
/// Work items are passed to your closure in the order submitted.
///
/// Dropping a `LazyIdleThread` causes the worker thread to exit, as soon as it
/// has finished processing all submitted work items.
///
/// # Panics
///
/// If the handler function panics while processing a work item, that panic will
/// be propagated from the next call to a `LazyIdleThread` method.
pub struct LazyIdleThread<T>(Arc<Inner<T>>);

struct Inner<T> {
    queue: Mutex<Queue<T>>,
    queue_changed: Condvar,
    work_completed: Condvar,
    timeout: Duration,
}

struct Queue<T> {
    state: State<T>,
    tasks: VecDeque<NumberedTask<T>>,
    last_serial: u64,
    completed_serial: u64,
    panic_cause: Option<Box<dyn std::any::Any + Send + 'static>>,
}

enum State<T> {
    /// The worker thread is not running.
    ///
    /// If/when we start the worker thread, we'll pass it ownership of
    /// `handler`, so that it can call it without synchronization.
    ///
    /// If the worker thread times out, then it puts `handler` back here.
    NotRunning {
        handler: Box<DynHandler<T>>,
    },

    /// The worker thread is running or waiting for new tasks.
    Working,

    /// This `LazyIdleThread` has been dropped, so the worker thread should
    /// finishing processing the queue and exit.
    Dropped,
}

type DynHandler<T> = dyn FnMut(T) + Send + UnwindSafe + 'static;

struct NumberedTask<T> {
    serial: u64,
    task: T,
}

impl<T: Send + UnwindSafe + 'static> LazyIdleThread<T> {
    /// Create a new `LazyIdleThread`.
    ///
    /// This new `LazyIdleThread` will call `handler` on a worker thread to
    /// process all submitted work items.
    ///
    /// If the worker thread is idle for `timeout`, it exits. Submitting new
    /// work automatically restarts it.
    pub fn new(timeout: Duration, handler: impl FnMut(T) + Send + UnwindSafe + 'static) -> Self {
        LazyIdleThread(Arc::new(Inner {
            queue: Mutex::new(Queue {
                state: State::NotRunning {
                    handler: Box::new(handler),
                },
                tasks: VecDeque::new(),
                last_serial: 0,
                completed_serial: 0,
                panic_cause: None,
            }),
            queue_changed: Condvar::new(),
            work_completed: Condvar::new(),
            timeout,
        }))
    }

    /// Submit `task` for execution on the worker thread.
    ///
    /// If a previous handler invocation panicked, resume that panic now.
    pub fn submit(&self, task: T) {
        let mut queue_guard = self.0.queue.lock().unwrap();
        check_for_panic(&mut *queue_guard);

        // Ensure the worker thread is running.
        //
        // Note that we hold the queue guard until we return, so the thread
        // can't actually see the queue until we're done adding `task` to it.
        let state = std::mem::replace(&mut queue_guard.state, State::Working);
        if let State::NotRunning { handler } = state {
            let cloned_inner = Arc::clone(&self.0);
            std::thread::spawn(move || worker(cloned_inner, handler));
        }

        let serial = queue_guard.last_serial.checked_add(1).unwrap();
        queue_guard.last_serial = serial;
        let task = NumberedTask { serial, task };
        queue_guard.tasks.push_back(task);
        self.0.queue_changed.notify_one();
    }

    /// Block the calling thread until all previously submitted work has completed.
    ///
    /// If a previous handler invocation panicked, resume that panic now.
    pub fn wait_for_submitted_work_done(&self) {
        let mut queue_guard = self.0.queue.lock().unwrap();
        check_for_panic(&mut *queue_guard);

        let waiting_for = queue_guard.last_serial;
        while queue_guard.completed_serial < waiting_for {
            queue_guard = self.0.work_completed.wait(queue_guard).unwrap();
            check_for_panic(&mut *queue_guard);
        }
    }
}

fn check_for_panic<T>(queue: &mut Queue<T>) {
    let Some(cause) = queue.panic_cause.take() else {
        return;
    };
    
    std::panic::resume_unwind(cause);
}

impl<T> Drop for LazyIdleThread<T> {
    fn drop(&mut self) {
        let mut queue_guard = self.0.queue.lock().unwrap();
        check_for_panic(&mut *queue_guard);
        if let State::Working = queue_guard.state {
            // Let the worker thread know it should exit once it's drained the
            // queue.
            queue_guard.state = State::Dropped;
            self.0.queue_changed.notify_one();
        }
    }
}

fn worker<T: UnwindSafe>(inner: Arc<Inner<T>>, mut handler: Box<DynHandler<T>>) {
    let mut queue_guard = inner.queue.lock().unwrap();

    match queue_guard.state {
        State::Working => {}
        State::Dropped => return,
        State::NotRunning { .. } => panic!("LazyIdleThread thread is actually running"),
    }

    // We don't want spurious wakeups to affect the amount of idle time we
    // tolerate, so keep track of the last time we did actual work.
    let mut last_work = Instant::now();

    loop {
        // Process the queue, dropping the guard while we run the handler, to
        // allow new tasks to come in.
        while let Some(NumberedTask { serial, task }) = queue_guard.tasks.pop_front() {
            drop(queue_guard);
            let catch_result = std::panic::catch_unwind(|| handler(task));
            queue_guard = inner.queue.lock().unwrap();
            if let Err(cause) = catch_result {
                //
                if queue_guard.panic_cause.is_none() {
                    queue_guard.panic_cause = Some(cause);
                }
            }

            queue_guard.completed_serial = serial;
            inner.work_completed.notify_all();

            // Note that we were busy until this moment.
            last_work = Instant::now();
        }

        // Wait for more work, or to get bored. Check how long it's been since
        // we last had real work, so we're not fooled by spurious wakeups.
        let this_timeout = inner.timeout.saturating_sub(last_work.elapsed());
        let (relocked, timeout) = inner
            .queue_changed
            .wait_timeout(queue_guard, this_timeout)
            .unwrap();
        queue_guard = relocked;

        // The wait could return because we have new work, we hit the timeout,
        // both, or neither. In the "both" case, we must not neglect the new
        // work, so we must check the queue before checking for a timeout.
        if !queue_guard.tasks.is_empty() {
            continue;
        }

        if matches!(queue_guard.state, State::Dropped) {
            return;
        }

        if timeout.timed_out() {
            queue_guard.state = State::NotRunning { handler };
            return;
        }

        // Fall through; the while loop will again find no work, and we'll wait
        // again. This is the appropriate response to spurious wakeups.
    }
}

#[test]
fn in_order() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let counter = Arc::new(AtomicU32::new(0));
    let counter_clone = Arc::clone(&counter);
    let lit = LazyIdleThread::new(Duration::from_millis(1), move |(from, to)| {
        assert_eq!(counter_clone.load(Ordering::SeqCst), from);
        counter_clone.store(to, Ordering::SeqCst);
    });

    for i in 0..1000 {
        lit.submit((i, i + 2));
    }

    lit.wait_for_submitted_work_done();
    assert_eq!(counter.load(Ordering::SeqCst), 1000);
}
