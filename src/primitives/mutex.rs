//! An implementation of a mutex

use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};

#[cfg(not(loom))]
use {
    std::cell::UnsafeCell,
    std::hint::spin_loop,
    std::sync::MutexGuard,
    std::sync::atomic::{AtomicBool, Ordering, fence},
    std::thread::yield_now,
};

#[cfg(loom)]
use {
    loom::cell::UnsafeCell,
    loom::hint::spin_loop,
    loom::sync::MutexGuard,
    loom::sync::atomic::{AtomicBool, Ordering, fence},
    loom::thread::yield_now,
};

#[derive(Debug)]
pub struct Mutex<T> {
    data: Data<T>,
    view: View,
}

// on x86-64, cache lines are 128 bytes.
#[repr(C, align(128))]
#[derive(Debug)]
struct Data<T>(UnsafeCell<T>);

impl<T> Deref for Data<T> {
    type Target = UnsafeCell<T>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

#[repr(C, align(128))]
#[derive(Debug)]
struct View(AtomicBool);
impl Deref for View {
    type Target = AtomicBool;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

unsafe impl<T: Send> Send for Mutex<T> {}
unsafe impl<T: Send> Sync for Mutex<T> {}

impl<T> Mutex<T> {
    #[allow(unused)]
    pub fn new(data: T) -> Self {
        Self {
            data: Data(UnsafeCell::new(data)),
            view: View(AtomicBool::new(false)),
        }
    }

    pub fn lock(&self) -> Guard<'_, T> {
        let mut tries = 0;
        // Try CAS once and then only CAS when there's hope :)
        while self
            .view
            .compare_exchange_weak(false, true, Ordering::Relaxed, Ordering::Relaxed)
            .is_err()
        {
            loop {
                // A very similar logic is used inside `crossbeam_utils::Backoff::snooze`
                if tries <= 10 {
                    for _ in 0..1u32 << tries {
                        spin_loop();
                    }
                    tries += 1;
                } else {
                    yield_now();
                    tries = 0;
                }

                if !self.view.load(Ordering::Relaxed) {
                    break;
                }
            }
        }
        // Only Acquire on succes.
        fence(Ordering::Acquire);

        Guard {
            lock: self,
            _not_send: PhantomData,
        }
    }
}

// This `Guard` is not !Send, a lock should only be
// released from within the thread where it was created.
pub struct Guard<'a, T> {
    lock: &'a Mutex<T>,
    // or just use negative impl nightly feature!
    _not_send: PhantomData<MutexGuard<'a, T>>,
}

unsafe impl<T: Sync> Sync for Guard<'_, T> {}

impl<T> Drop for Guard<'_, T> {
    fn drop(&mut self) {
        self.lock.view.store(false, Ordering::Release);
    }
}

impl<T> Deref for Guard<'_, T> {
    type Target = T;
    fn deref(&self) -> &Self::Target {
        #[cfg(not(loom))]
        unsafe {
            &*self.lock.data.get()
        }
        #[cfg(loom)]
        return self.lock.data.with(|p| unsafe { &*p });
    }
}

impl<T> DerefMut for Guard<'_, T> {
    fn deref_mut(&mut self) -> &mut Self::Target {
        #[cfg(not(loom))]
        unsafe {
            &mut *self.lock.data.get()
        }
        #[cfg(loom)]
        return self.lock.data.with_mut(|p| unsafe { &mut *p });
    }
}

#[cfg(all(test, loom))]
mod loom_tests {
    use crate::better::Mutex;
    use loom::sync::Arc;

    fn loom_test(
        f1: impl Fn(&mut i32) + Send + Sync + Clone + 'static,
        f2: impl Fn(&mut i32) + Send + Sync + Clone + 'static,
        final_value: i32,
    ) {
        loom::model(move || {
            let Mutex = Arc::new(Mutex::new(0));
            let Mutex2 = Arc::clone(&Mutex);
            let Mutex3 = Arc::clone(&Mutex2);

            let f1 = f1.clone();
            let f2 = f2.clone();

            let handle1 = loom::thread::spawn(move || {
                let mut lock = Mutex2.lock();
                f1(&mut lock);
            });
            let handle2 = loom::thread::spawn(move || {
                let mut lock = Mutex3.lock();
                f2(&mut lock);
            });

            handle1.join().unwrap();
            handle2.join().unwrap();

            assert!(final_value == *Mutex.lock());
        });
    }

    #[test]
    fn loom_write_write() {
        loom_test(|p| *p += 1, |p| *p += 1, 2);
    }

    #[test]
    fn loom_read_write() {
        loom_test(|p| *p += 1, |p| println!("{}", *p), 1);
    }

    #[test]
    fn loom_read_read() {
        loom_test(|p| println!("{}", *p), |p| println!("{}", *p), 0);
    }
}

#[cfg(miri)]
#[test]
fn check_miri_happy() {
    let m = Mutex::new(0);
    std::hint::black_box(&m);

    std::thread::scope(|s| {
        for _ in 0..2 {
            s.spawn(|| {
                for _ in 0..100 {
                    *m.lock() += 1;
                }
            });
            s.spawn(|| {
                for _ in 0..100 {
                    std::hint::black_box(*m.lock());
                }
            });
        }
    });
}
