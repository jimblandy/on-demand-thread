/*! A worker thread that exits when it's idle, and automatically restarts when given more work.
!*/

use std::collections::VecDeque;
use std::panic::UnwindSafe;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

/// A worker thread that exits when idle.
///
/// A `OnDemandThread` processes a queue of work items on a separate
/// worker thread. You supply a closure for the worker to call on each work
/// item.
///
/// If the worker thread is idle for more than a duration that you supply, it
/// exits. (This is what makes it "on demand".) If you submit new work, the
/// `OnDemandThread` will automatically start a new worker thread for it. Work
/// items will not be lost even if a worker thread decides to exit just as new
/// work is submitted.
///
/// Work items are passed to your closure in the order submitted.
///
/// Dropping a `OnDemandThread` causes the worker thread to exit, as soon as it
/// has finished processing all submitted work items.
///
/// # Panics
///
/// If the handler function panics while processing a work item, that panic will
/// be propagated from the next call to a `OnDemandThread` method.
pub struct OnDemandThread<T>(Arc<Inner<T>>);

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
    dropped: bool,

    #[cfg(test)]
    thread_start_count: u64,
}

enum State<T> {
    Running { thread: std::thread::JoinHandle<()> },
    Stopped { handler: Box<DynHandler<T>> },
    Starting,
}

type DynHandler<T> = dyn FnMut(T) + Send + UnwindSafe + 'static;

struct NumberedTask<T> {
    serial: u64,
    task: T,
}

impl<T: Send + UnwindSafe + 'static> OnDemandThread<T> {
    /// Create a new `OnDemandThread`.
    ///
    /// This new `OnDemandThread` will call `handler` on a worker thread to
    /// process all submitted work items.
    ///
    /// If the worker thread is idle for `timeout`, it exits. Submitting new
    /// work automatically restarts it.
    pub fn new(timeout: Duration, handler: impl FnMut(T) + Send + UnwindSafe + 'static) -> Self {
        OnDemandThread(Arc::new(Inner {
            queue: Mutex::new(Queue {
                state: State::Stopped {
                    handler: Box::new(handler),
                },
                tasks: VecDeque::new(),
                last_serial: 0,
                completed_serial: 0,
                dropped: false,
                #[cfg(test)]
                thread_start_count: 0,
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
        queue_guard.check_for_panic();

        // Ensure the worker thread is running.
        //
        // Note that we hold the queue guard until we return, so the thread
        // can't actually see the queue until we're done adding `task` to it.
        if let State::Stopped { .. } = queue_guard.state {
            let State::Stopped { handler } =
                std::mem::replace(&mut queue_guard.state, State::Starting)
            else {
                unreachable!();
            };
            let cloned_inner = Arc::clone(&self.0);
            let thread = std::thread::spawn(move || cloned_inner.run_tasks(handler));
            queue_guard.state = State::Running { thread };
            #[cfg(test)]
            {
                queue_guard.thread_start_count += 1;
            }
        }

        let serial = queue_guard.last_serial.checked_add(1).unwrap();
        queue_guard.last_serial = serial;
        queue_guard.tasks.push_back(NumberedTask { serial, task });
        self.0.queue_changed.notify_one();
    }

    /// Block the calling thread until all previously submitted work has completed.
    ///
    /// If a previous handler invocation panicked, resume that panic now.
    pub fn wait_for_submitted_work_done(&self) {
        let mut queue_guard = self.0.queue.lock().unwrap();
        queue_guard.check_for_panic();

        let waiting_for = queue_guard.last_serial;
        while queue_guard.completed_serial < waiting_for {
            queue_guard = self.0.work_completed.wait(queue_guard).unwrap();
            queue_guard.check_for_panic();
        }
    }

    #[cfg(test)]
    fn thread_is_running(&self) -> bool {
        let mut queue_guard = self.0.queue.lock().unwrap();
        queue_guard.check_for_panic();
        matches!(queue_guard.state, State::Running { .. })
    }

    #[cfg(test)]
    fn thread_start_count(&self) -> u64 {
        let mut queue_guard = self.0.queue.lock().unwrap();
        queue_guard.check_for_panic();
        queue_guard.thread_start_count
    }
}

impl<T> Queue<T> {
    fn check_for_panic(&mut self) {
        if let State::Running { ref thread } = self.state {
            if thread.is_finished() {
                let State::Running { thread } = std::mem::replace(&mut self.state, State::Starting)
                else {
                    unreachable!();
                };
                thread.join().unwrap();
            }
        }
    }
}

impl<T> Drop for OnDemandThread<T> {
    fn drop(&mut self) {
        let mut queue_guard = self.0.queue.lock().unwrap();
        queue_guard.check_for_panic();

        // If the worker thread is running, let it know it should exit
        // once it's drained the queue.
        if let State::Running { .. } = queue_guard.state {
            queue_guard.dropped = true;
            self.0.queue_changed.notify_one();
        }
    }
}

impl<T> Inner<T> {
    fn run_tasks(&self, mut handler: Box<DynHandler<T>>) {
        let mut queue_guard = self.queue.lock().unwrap();

        // We may get spurious wakeups, so decide ahead of time when the thread
        // should exit of boredom. Reset this whenever we actually run a task.
        let mut timeout_deadline = std::time::Instant::now() + self.timeout;

        loop {
            if let Some(NumberedTask { serial, task }) = queue_guard.tasks.pop_front() {
                // Handle this task. If this panics, the thread's join handle
                // will become finished, and `Queue::check_for_panic` will see
                // the problem and propagate the panic.
                //
                // Drop `queue_guard` while we do so, so that more work can come
                // in while tasks are running.
                drop(queue_guard);
                handler(task);
                queue_guard = self.queue.lock().unwrap();
                queue_guard.completed_serial = serial;
                self.work_completed.notify_all();
                timeout_deadline = std::time::Instant::now() + self.timeout;
            } else if queue_guard.dropped {
                // We know the queue is empty, so we can exit this thread.
                return;
            } else {
                // How much time is left before we should give up?
                let remaining_timeout =
                    timeout_deadline.saturating_duration_since(std::time::Instant::now());

                // If we've timed out, put the handler closure back where the
                // next thread can find it, and exit this thread.
                if remaining_timeout.is_zero() {
                    queue_guard.state = State::Stopped { handler };
                    return;
                }

                let (relocked, _) = self
                    .queue_changed
                    .wait_timeout(queue_guard, remaining_timeout)
                    .unwrap();
                queue_guard = relocked;
            }
        }
    }
}

#[test]
fn in_order() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let counter = Arc::new(AtomicU32::new(0));
    let counter_clone = Arc::clone(&counter);
    let lit = OnDemandThread::new(Duration::from_millis(2), move |(from, to)| {
        assert_eq!(counter_clone.load(Ordering::SeqCst), from);
        counter_clone.store(to, Ordering::SeqCst);
    });

    for i in 0..1000 {
        lit.submit((i, i + 1));
        // Sleep varying amounts between submissions, some shorter than the
        // timeout, some longer.
        std::thread::sleep(Duration::from_millis(i as u64 & 3));
    }

    lit.wait_for_submitted_work_done();
    assert_eq!(counter.load(Ordering::SeqCst), 1000);

    // Exactly how many times it'll get around to timing out depends on system
    // load, but it should happen a lot.
    let thread_start_count = lit.thread_start_count();
    eprintln!("thread start count: {thread_start_count}");
    assert!(
        200 <= thread_start_count && thread_start_count <= 800,
        "unexpected thread start count: {thread_start_count}"
    );

    // Give the thread time to time out, and then check that it has.
    std::thread::sleep(Duration::from_millis(20));
    assert!(!lit.thread_is_running());
}
