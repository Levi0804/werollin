mod io;
mod join_handle;
mod primitives;
mod task;
use crate::task::Task;
use std::cell::RefCell;
use std::collections::LinkedList;
use std::collections::VecDeque;
use std::num::NonZeroUsize;
use std::rc::Rc;
use std::sync::OnceLock;
use std::sync::{Arc, Condvar, Mutex};
use std::task::{Context, Wake, Waker};
use std::thread::{self, Thread};

use crate::join_handle::JoinHandle;
use crate::task::DynTask;

pub struct MultiThreadedRuntime {
    global_queue: Mutex<LinkedList<Arc<dyn DynTask>>>,
    workers: OnceLock<Box<[Worker]>>,
    parked_workers: Mutex<Vec<usize>>,
}

#[derive(Debug)]
pub struct Worker {
    thread: Thread,
    parker: Mutex<Option<WorkerThreadWaker>>,
    unparker: Condvar,
}

#[derive(Debug)]
enum WorkerThreadWaker {
    Parked,
}

impl MultiThreadedRuntime {
    fn new(n: NonZeroUsize) -> Arc<Self> {
        let shared = Arc::new(Self {
            global_queue: Mutex::new(LinkedList::new()),
            workers: OnceLock::new(),
            parked_workers: Mutex::new(Vec::with_capacity(n.get())),
        });

        shared.clone().init_workers(n);

        shared
    }

    pub fn block_on<F: Future>(self: &Arc<Self>, f: F) -> F::Output {
        let fake_exec = Rc::new(ExecutorHandle {
            worker_index: usize::MAX,
            shared: self.clone(),
            local_queue: RefCell::new(VecDeque::with_capacity(0)),
        });
        HANDLE.with(|x| {
            let mut current = x.borrow_mut();
            assert!(
                current.is_none(),
                "block on called within the context of another runtime. this is most likely a bug"
            );
            *current = Some(fake_exec);
        });

        struct ResetHandle;
        impl Drop for ResetHandle {
            fn drop(&mut self) {
                HANDLE.with(|x| x.borrow_mut().take());
            }
        }
        let _reset = ResetHandle;

        struct ThreadWaker {
            thread: Thread,
        }

        impl Wake for ThreadWaker {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref()
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.thread.unpark()
            }
        }

        let waker = Waker::from(Arc::new(ThreadWaker {
            thread: std::thread::current(),
        }));
        let mut cx = Context::from_waker(&waker);
        futures_util::pin_mut!(f);

        loop {
            if let std::task::Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                break v;
            }
            thread::park();
        }
    }

    pub fn thread_per_core() -> Arc<Self> {
        let threads = std::thread::available_parallelism().unwrap();
        Self::new(threads)
    }

    fn init_workers(self: &Arc<Self>, worker_init: NonZeroUsize) {
        let mut workers = Vec::with_capacity(worker_init.get());
        for i in 0..worker_init.get() {
            let exec = ExecutorHandle {
                worker_index: i,
                shared: self.clone(),
                local_queue: RefCell::new(VecDeque::with_capacity(32)),
            };
            let thread = thread::Builder::new()
                .name(format!("arc-dispatch-worker-{i}"))
                .spawn(|| {
                    // park until we can start
                    while exec.shared.workers.get().is_none() {
                        thread::park();
                    }

                    let exec = Rc::new(exec);
                    exec.run_forever();
                })
                .unwrap();
            workers.push({
                Worker {
                    thread: thread.thread().clone(),
                    parker: Mutex::new(None),
                    unparker: Condvar::new(),
                }
            });
        }

        self.workers.set(workers.into_boxed_slice()).unwrap();

        for i in &**self.workers.get().unwrap() {
            i.thread.unpark();
        }
    }
}

// Each thread will have this locally.
struct ExecutorHandle {
    worker_index: usize,
    shared: Arc<MultiThreadedRuntime>,
    local_queue: RefCell<VecDeque<Arc<dyn DynTask>>>,
}

thread_local! {
    static HANDLE: RefCell<Option<Rc<ExecutorHandle>>> = RefCell::new(None);
}

impl ExecutorHandle {
    fn run_forever(self: Rc<Self>) {
        loop {
            let workers = match self.shared.workers.get() {
                Some(workers) => workers,
                None => continue,
            };
            let worker = &workers[self.worker_index];
            HANDLE.with(|handle| {
                *handle.borrow_mut() = Some(self.clone());
            });
            loop {
                let task = if self.local_queue.borrow().len() > 0 {
                    self.get_local_task()
                } else {
                    self.get_global_task()
                };
                if let Some(task) = task {
                    task.run();
                }
                // TODO: handle io here!
                //  else if todo!() { todo!() }
                else {
                    // No work to do, sleep!
                    let mut parking = worker.parker.lock().unwrap();
                    if parking.is_none() {
                        {
                            let mut parked_workers = self.shared.parked_workers.lock().unwrap();
                            parked_workers.push(self.worker_index);
                        }
                        *parking = Some(WorkerThreadWaker::Parked);
                        *worker.unparker.wait(parking).unwrap() = None;
                    }
                }
            }
        }
    }

    fn get_local_task(&self) -> Option<Arc<dyn DynTask>> {
        let mut queue = self.local_queue.borrow_mut();
        queue.pop_front()
    }

    fn get_global_task(&self) -> Option<Arc<dyn DynTask>> {
        let mut global = self.shared.global_queue.lock().unwrap();
        global.pop_front()
    }

    fn schedule_local(&self, task: Arc<dyn DynTask>) {
        let mut queue = self.local_queue.borrow_mut();
        if queue.len() < queue.capacity() {
            queue.push_back(task);
        } else {
            task.schedule_global();
        }
    }

    fn spawn<F: Future + Send + 'static>(&self, f: F) -> JoinHandle<F::Output>
    where
        F::Output: Send + 'static,
    {
        let task = Task::new(self.shared.clone(), f);
        let (task, join) = JoinHandle::new(task);

        self.schedule_local(task);

        join
    }
}

pub fn spawn<F: Future + Send + 'static>(f: F) -> JoinHandle<F::Output>
where
    F::Output: Send + 'static,
{
    HANDLE.with(|x| {
        x.borrow()
            .as_ref()
            .expect("spawn called outside of the context of a runtime")
            .spawn(f)
    })
}

#[cfg(test)]
mod tests {
    use std::{
        sync::{Arc, atomic::AtomicUsize},
        task::Poll,
        thread,
        time::{Duration, Instant},
    };

    use futures_util::Future;

    use crate::{MultiThreadedRuntime, spawn};

    #[test]
    fn timers() {
        let rt = MultiThreadedRuntime::thread_per_core();

        let counter = Arc::new(AtomicUsize::new(0));
        let start = Instant::now();

        let output = rt.block_on(async {
            let counter1 = counter.clone();
            let a = spawn(async move {
                for _ in 0..10 {
                    sleep(Duration::from_secs(1)).await;
                    counter1.fetch_add(10, std::sync::atomic::Ordering::Relaxed);
                }
                42
            });

            let counter2 = counter.clone();
            let b = spawn(async move {
                for _ in 0..10 {
                    sleep(Duration::from_secs(1)).await;
                    counter2.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                27
            });

            a.await.unwrap() + b.await.unwrap()
        });

        assert_eq!(output, 69);
        assert_eq!(counter.load(std::sync::atomic::Ordering::Relaxed), 110);
        assert!(
            (start.elapsed().as_secs_f64() - 10.0).abs() < 0.1,
            "time taken to complete is within 0.1 seconds"
        );
    }

    async fn sleep(duration: Duration) {
        ThreadSleeper {
            instant: Instant::now() + duration,
            spawned: false,
        }
        .await
    }

    struct ThreadSleeper {
        instant: Instant,
        spawned: bool,
    }

    impl Future for ThreadSleeper {
        type Output = ();

        fn poll(
            mut self: std::pin::Pin<&mut Self>,
            cx: &mut std::task::Context<'_>,
        ) -> Poll<Self::Output> {
            if self.spawned || Instant::now() > self.instant {
                Poll::Ready(())
            } else {
                self.spawned = true;
                let instant = self.instant;
                let waker = cx.waker().clone();
                thread::spawn(move || {
                    thread::sleep(instant - Instant::now());
                    waker.wake()
                });
                Poll::Pending
            }
        }
    }
}
