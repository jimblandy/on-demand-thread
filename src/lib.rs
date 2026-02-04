/*! A worker thread that exits when it's idle, and automatically restarts when given more work.

This module defines [`OnDemandThread`].
!*/

use std::collections::VecDeque;
use std::sync::{Arc, Condvar, Mutex};
use std::time::Duration;

#[cfg(test)]
use std::sync::atomic::Ordering;

/// A worker thread that exits when idle.
///
/// A `OnDemandThread` processes a queue of work items on a separate
/// worker thread. You supply a closure for the worker to call on each work
/// item.
///
/// If the worker thread is idle for more than a duration of your choice, it
/// exits. (This is what makes it "on demand".) If you submit new work, the
/// `OnDemandThread` will automatically start a new worker thread for it.
/// Naturally, work items will not be lost even if a worker thread decides to
/// exit just as new work is submitted.
///
/// Work items are passed to your closure in the order submitted.
///
/// Dropping a `OnDemandThread` causes the worker thread to exit once it has
/// finished processing all submitted work items.
///
/// # Panics
///
/// If the handler function panics while processing a work item, that panic will
/// be propagated from the next call to a `OnDemandThread` method.
pub struct OnDemandThread<T>(Arc<Inner<T>>);

/// All state shared between the user and the worker thread.
struct Inner<T> {
    /// Shared, mutable task queue state.
    queue: Mutex<Queue<T>>,

    /// How long a worker thread should sit idle waiting for new work before
    /// giving up and exiting.
    timeout: Duration,

    /// The worker thread waits on this condition variable for new tasks or the
    /// `OnDemandThread` to be dropped.
    queue_changed: Condvar,

    /// User threads wait on this condition variable for tasks to be finished.
    work_completed: Condvar,

    #[cfg(test)]
    test_events: Arc<TestEvents>,
}

/// The task queue, shared between the user and the worker thread.
struct Queue<T> {
    /// A first-in, first-out queue of tasks for the worker to carry out.
    tasks: VecDeque<NumberedTask<T>>,

    /// Whether the worker thread is running or stopped.
    state: State<T>,

    /// The serial number of the last task the user enqueued.
    /// If this overflows, we just panic.
    last_serial: u64,

    /// The serial number of the last task the worker thread completed.
    completed_serial: u64,

    /// True if the `OnDemandThread` has been dropped. When the worker thread
    /// sees that this is true, it exits as soon as it has finished all its
    /// enqueued tasks.
    dropped: bool,
}

enum State<T> {
    /// The worker thread is running.
    Running {
        /// The worker thread's join handle, for propagating panics.
        thread: std::thread::JoinHandle<()>,
    },

    /// The worker thread is not running.
    Stopped {
        /// The closure the thread should use for running tasks. When we start
        /// the worker thread, we pass ownership of this closure to the thread
        /// function, so that we don't have to hold `Inner::queue` locked while
        /// the handler runs.
        handler: Box<DynHandler<T>>,
    },

    /// We're in the midst of manipulating the queue's state. This is just for
    /// ownership shuffling, and should never be the value of an unlocked
    /// `Inner::queue`.
    InTransit,
}

type DynHandler<T> = dyn FnMut(T) + Send + 'static;

struct NumberedTask<T> {
    serial: u64,
    task: T,
}

/// Data about worker thread activity, for testing.
#[cfg(test)]
#[derive(Default)]
struct TestEvents {
    thread_starts: std::sync::atomic::AtomicUsize,
    timeouts: std::sync::atomic::AtomicUsize,
    drops: std::sync::atomic::AtomicUsize,
}

impl<T: Send + 'static> OnDemandThread<T> {
    /// Create a new `OnDemandThread`.
    ///
    /// This new `OnDemandThread` will call `handler` on a worker thread to
    /// process all work items in the order they are passed to [`submit`].
    ///
    /// If the worker thread is idle for `timeout`, it exits. Submitting new
    /// work automatically restarts it.
    ///
    /// [`submit`]: Self::submit
    pub fn new(timeout: Duration, handler: impl FnMut(T) + Send + 'static) -> Self {
        let queue = Mutex::new(Queue {
            state: State::Stopped {
                handler: Box::new(handler),
            },
            tasks: VecDeque::new(),
            last_serial: 0,
            completed_serial: 0,
            dropped: false,
        });

        OnDemandThread(Arc::new(Inner {
            queue,
            timeout,
            queue_changed: Condvar::new(),
            work_completed: Condvar::new(),

            #[cfg(test)]
            test_events: Arc::default(),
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
                std::mem::replace(&mut queue_guard.state, State::InTransit)
            else {
                unreachable!();
            };
            let cloned_inner = Arc::clone(&self.0);
            let thread = std::thread::spawn(move || cloned_inner.run_tasks(handler));
            queue_guard.state = State::Running { thread };

            #[cfg(test)]
            {
                self.0
                    .test_events
                    .thread_starts
                    .fetch_add(1, Ordering::SeqCst);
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
    fn test_events(&self) -> Arc<TestEvents> {
        Arc::clone(&self.0.test_events)
    }
}

impl<T> Queue<T> {
    fn check_for_panic(&mut self) {
        if let State::Running { ref thread } = self.state {
            if thread.is_finished() {
                let State::Running { thread } =
                    std::mem::replace(&mut self.state, State::InTransit)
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
                #[cfg(test)]
                {
                    self.test_events.drops.fetch_add(1, Ordering::SeqCst);
                }
                return;
            } else {
                // How much time is left before we should give up?
                let remaining_timeout =
                    timeout_deadline.saturating_duration_since(std::time::Instant::now());

                // If we've timed out, put the handler closure back where the
                // next thread can find it, and exit this thread.
                if remaining_timeout.is_zero() {
                    queue_guard.state = State::Stopped { handler };
                    #[cfg(test)]
                    {
                        self.test_events.timeouts.fetch_add(1, Ordering::SeqCst);
                    }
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

#[cfg(test)]
impl TestEvents {
    fn is_running(&self) -> bool {
        let starts = self.thread_starts.load(Ordering::SeqCst);
        let timeouts = self.timeouts.load(Ordering::SeqCst);
        let drops = self.drops.load(Ordering::SeqCst);
        starts > timeouts + drops
    }
}

#[test]
fn in_order_with_timeouts() {
    use std::sync::atomic::{AtomicU32, Ordering};
    let counter = Arc::new(AtomicU32::new(0));
    let counter_clone = Arc::clone(&counter);
    let odt = OnDemandThread::new(Duration::from_millis(2), move |(from, to)| {
        assert_eq!(counter_clone.load(Ordering::SeqCst), from);
        counter_clone.store(to, Ordering::SeqCst);
    });

    for i in 0..1000 {
        odt.submit((i, i + 1));
        // Sleep varying amounts between submissions, some shorter than the
        // timeout, some longer.
        std::thread::sleep(Duration::from_millis(i as u64 & 3));
    }

    odt.wait_for_submitted_work_done();
    assert_eq!(counter.load(Ordering::SeqCst), 1000);

    // Exactly how many times it'll get around to timing out depends on system
    // load, but it should happen a lot.
    let test_events = odt.test_events();
    let thread_start_count = test_events.thread_starts.load(Ordering::SeqCst);
    eprintln!("thread start count: {thread_start_count}");
    assert!(
        200 <= thread_start_count && thread_start_count <= 800,
        "unexpected thread start count: {thread_start_count}"
    );

    // Give the thread time to time out, and then check that it has.
    std::thread::sleep(Duration::from_millis(20));
    assert!(!test_events.is_running());
}

#[test]
fn starts_and_stops() {
    let (tx, rx) = std::sync::mpsc::channel();
    let odt = OnDemandThread::new(Duration::from_millis(10), move |()| {
        tx.send(()).unwrap();
    });
    let test_events = odt.test_events();

    // At first, there should be no thread running.
    assert_eq!(test_events.thread_starts.load(Ordering::SeqCst), 0);

    // Submit a task to start the thread running.
    odt.submit(());

    // Wait for notification that the thread actually served the task.
    rx.recv().unwrap();

    // Check that the thread has been started once.
    assert_eq!(test_events.thread_starts.load(Ordering::SeqCst), 1);

    // Submit another task and check that the same thread stuck around and
    // served this one too. This is racy, but it really shouldn't take 10ms to
    // get around to this.
    odt.submit(());
    rx.recv().unwrap();
    assert_eq!(test_events.thread_starts.load(Ordering::SeqCst), 1);

    // Drop the OnDemandThread and check that the thread exits without waiting
    // for the timeout. This is racy, but:
    // 1) It really shouldn't take a whole millisecond to get the wakeup from
    //    `OnDemandThread::Drop` and exit.
    // 2) We should be able to get through all this before the 10ms timeout.
    drop(odt);
    std::thread::sleep(Duration::from_millis(1));
    assert_eq!(test_events.drops.load(Ordering::SeqCst), 1);

    // The `TestEvents` struct should have only one owner now.
    let _test_events = Arc::into_inner(test_events).unwrap();
}
