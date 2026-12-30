use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;
use std::time::Duration;

/// Thread-safe and lock-free object pool with exclusive access semantics.
///
/// # Usage
/// 1. Create a [`UniquePool`] with a fixed number of objects.
/// 2. Acquire a [`UniqueHandle`] to an object with [`UniquePool::try_get`], [`UniquePool::get`],
///    or [`UniquePool::get_timeout`].
/// 3. Use the handle as you would use the original object (it implements `Deref` and `DerefMut`).
/// 4. The handle returns the object to the pool when it is dropped.
///
/// The object handle models exclusive ownership of the object. It can be freely moved across threads
/// and dropped from any thread, at any time, but cannot be cloned.
///
/// [`try_get`](UniquePool::try_get) and returning objects to the pool are lock-free and perform no
/// heap allocation. [`get`](UniquePool::get) and [`get_timeout`](UniquePool::get_timeout) wait for
/// a free object instead of failing immediately; see those methods for the allocation trade-off.
///
/// This implementation is well-suited for the following scenarios:
///  * multithreaded producer-consumer scenarios
///  * high-throughput DSP code where buffers go through a serial pipeline of processing functions
///    and don't need to be shared
///
/// ```text
///                    ┌─────────────┐
///              ┌────►│ UniquePool  │
///              │     └──────┬──────┘
///              │            │
///              │            ▼
///              │     ┌─────────────┐
///              │     │  Producer   │
///              │     └──────┬──────┘
///              │            │
///              │            ▼
///              │     ┌─────────────┐
///              └─────│  Consumer   │
///                    └─────────────┘
/// ```
///
/// # Implementation notes
///
/// The pool is backed by a lock-free MPMC bounded channel used as a freelist.
///
/// The pool is held in an `Arc` that is cloned into every [`UniqueHandle`]. This keeps the pool
/// alive until the last handle is dropped.
///
/// [`try_get`](UniquePool::try_get) takes `&Arc<UniquePool>`, so the pool may be shared across
/// threads. That requires `UniquePool` to be `Sync`, which in turn requires a `Sync` channel
/// receiver. `crossbeam_channel::bounded` provides one; `std::sync::mpsc` does not (its
/// `Receiver` is `!Sync`), so the freelist cannot be built on `std::sync::mpsc` if the pool is to live
/// behind `Arc`.
///
/// It is safe to call [`try_get`](UniquePool::try_get), [`get`](UniquePool::get), and
/// [`get_timeout`](UniquePool::get_timeout) from multiple threads concurrently.
/// Handles cannot be cloned, but may be moved across threads and dropped from any thread.
///
/// # Warning
///
/// <div class="warning">
///
/// Pooled objects are moved when they are acquired from and returned to the pool.
/// As a consequence, `T` should be kept relatively small, preferably a `struct` or `enum` with only
/// a few fields. Large amounts of data in a pooled object should be kept in a `Vec` or `Box` instead.
/// </div>
///
/// # Example
///
/// Minimal usage:
/// ```
/// use buffer_pools::UniquePool;
///
/// let pool = UniquePool::new(4, || vec![0u8; 1024]);
/// if let Some(mut buf) = pool.try_get() {
///     buf[0] = 1;
/// } // returned to the pool on drop
/// ```
///
/// Producer-consumer example:
/// ```
/// use buffer_pools::{UniqueHandle, UniquePool};
/// use crossbeam_channel::bounded;
/// use std::thread;
///
/// struct Object {
///     data: Vec<f32>,
/// }
///
/// fn main() {
///     const MAX_PENDING_JOBS: usize = 10;
///     const NUMBER_OF_BUFFERS: usize = 10;
///     const BUFFER_LEN: usize = 1024;
///
///     let pool = UniquePool::<Object>::new(NUMBER_OF_BUFFERS, || Object {
///         data: vec![0.0; BUFFER_LEN],
///     });
///     let (job_tx, job_rx) = bounded::<UniqueHandle<Object>>(MAX_PENDING_JOBS);
///
///     thread::scope(|s| {
///         // Consumer thread
///         s.spawn(move || {
///             println!("Worker starting");
///             loop {
///                 match job_rx.recv() {
///                     Ok(object) => {
///                         // Do something with the buffer data
///                         let mean = object.data.iter().sum::<f32>() / (object.data.len() as f32);
///                         println!("Received job, mean value of buffer is: {mean}");
///                     }
///                     Err(err) => {
///                         let msg = err.to_string();
///                         println!("Worker could not receive job: {msg}");
///                         break;
///                     }
///                 }
///             }
///             println!("Worker exited");
///         });
///
///         // Producer thread
///         s.spawn(move || {
///             if let Some(mut object) = pool.try_get() {
///                 // Fill the buffer with data.
///                 object.data.fill(13.0);
///                 println!("Sending job");
///                 job_tx.try_send(object).unwrap_or_else(|err| {
///                     let msg = err.to_string();
///                     println!("Could not send job: {msg}");
///                 });
///             }
///             drop(job_tx);
///         });
///     });
/// }
/// ```
pub struct UniquePool<T> {
    sender: Sender<T>,
    receiver: Receiver<T>,
}

/// Exclusive lease of one pooled object.
///
/// This handle models exclusive ownership of the underlying pooled object and returns the object
/// to the pool when it's dropped.
pub struct UniqueHandle<T> {
    object: ManuallyDrop<T>,
    pool: Arc<UniquePool<T>>,
}

impl<T> UniquePool<T> {
    /// Creates a pool of `pool_size` objects, each initialized by `f`.
    ///
    /// `f` is only ever called in this constructor, never in later calls to [`UniquePool::try_get`],
    /// [`UniquePool::get`], or [`UniquePool::get_timeout`].
    ///
    /// # Arguments
    ///
    /// * `pool_size` — capacity and number of objects to prefill. A size of `0` creates an empty
    ///   pool: [`try_get`](UniquePool::try_get) always returns `None`, [`get`](UniquePool::get)
    ///   waits forever, and [`get_timeout`](UniquePool::get_timeout) returns `None`.
    /// * `f` — called `pool_size` times to build the initial objects.
    pub fn new(pool_size: usize, mut f: impl FnMut() -> T) -> Arc<Self> {
        let (sender, receiver) = bounded(pool_size);
        for _ in 0..pool_size {
            // Sending should not fail since the channel has the correct capacity.
            sender.try_send(f()).unwrap();
        }
        Arc::new(Self { sender, receiver })
    }

    /// Tries to retrieve one object from the pool without blocking, and without heap-allocation.
    ///
    /// This function doesn't initialize the object; it's in the state it was in when it was created
    /// or last returned to the pool.
    ///
    /// # Returns
    ///
    /// `Some(UniqueHandle)` if an object is free, `None` if the pool is exhausted.
    ///
    /// This method never enters the backing channel's blocking or waker path. Use
    /// [`get`](Self::get) or [`get_timeout`](Self::get_timeout) when the caller can wait for a
    /// handle to be returned.
    pub fn try_get(self: &Arc<Self>) -> Option<UniqueHandle<T>> {
        // This function takes an Arc as argument because the Handle it returns needs an Arc,
        // and it's impossible to recover an Arc<Pool<T>> from a &Pool<T>.
        self.receiver
            .try_recv()
            .ok()
            .map(|object| self.checkout(object))
    }

    /// Retrieves one object from the pool, blocking until one is available.
    ///
    /// This function doesn't initialize the object; it's in the state it was in when it was created
    /// or last returned to the pool.
    ///
    /// Unlike [`try_get`](Self::try_get), this method waits when the pool is exhausted. That is
    /// appropriate for offline readers that want backpressure. A live radio callback should keep
    /// using [`try_get`](Self::try_get) and treat `None` as an overrun.
    ///
    /// # Allocation
    ///
    /// [`try_get`](Self::try_get) never touches crossbeam's blocking or waker path. If an object is
    /// already free, this method returns it without parking. If the calling thread has to block,
    /// crossbeam may lazily set up a per-thread waker context the first time that thread blocks, so
    /// the first blocking call on a thread is not strictly allocation-free. Later blocking calls on
    /// the same thread reuse that context.
    ///
    /// # Shutdown and disconnect
    ///
    /// The pool owns both ends of the freelist channel, and this method is called through
    /// `&Arc<Self>`, so the channel cannot disconnect while the call is in progress. There is no
    /// separate shutdown API: dropping every pool `Arc` and handle disconnects the channel only
    /// after no caller can still be inside `get`.
    ///
    /// # Zero-size pools
    ///
    /// A pool created with `pool_size == 0` never contains an object, so this method waits forever.
    ///
    /// # Panics
    ///
    /// Panics if the freelist reports that it is disconnected. That cannot happen while the pool is
    /// alive.
    pub fn get(self: &Arc<Self>) -> UniqueHandle<T> {
        let object = self
            .receiver
            .recv()
            .expect("pool freelist disconnected while the pool is still alive");
        self.checkout(object)
    }

    /// Retrieves one object from the pool, waiting up to `timeout` for one to become available.
    ///
    /// This function doesn't initialize the object; it's in the state it was in when it was created
    /// or last returned to the pool.
    ///
    /// # Returns
    ///
    /// `Some(UniqueHandle)` if an object is acquired before `timeout` elapses, `None` on timeout.
    ///
    /// # Allocation
    ///
    /// The allocation trade-off is the same as for [`get`](Self::get): [`try_get`](Self::try_get)
    /// never touches crossbeam's blocking or waker path, while a call that actually waits may
    /// lazily set up crossbeam's per-thread waker context the first time that thread blocks.
    ///
    /// # Shutdown and disconnect
    ///
    /// Disconnect cannot occur while the pool is alive; see [`get`](Self::get). A timeout is
    /// reported as `None`, including for a zero-size pool.
    ///
    /// # Panics
    ///
    /// Panics if the freelist reports that it is disconnected. That cannot happen while the pool is
    /// alive.
    pub fn get_timeout(self: &Arc<Self>, timeout: Duration) -> Option<UniqueHandle<T>> {
        match self.receiver.recv_timeout(timeout) {
            Ok(object) => Some(self.checkout(object)),
            Err(RecvTimeoutError::Timeout) => None,
            Err(RecvTimeoutError::Disconnected) => {
                panic!("pool freelist disconnected while the pool is still alive")
            }
        }
    }

    /// Returns the number of objects currently available in the pool.
    pub fn num_available(&self) -> usize {
        self.receiver.len()
    }

    fn checkout(self: &Arc<Self>, object: T) -> UniqueHandle<T> {
        UniqueHandle {
            object: ManuallyDrop::new(object),
            pool: Arc::clone(self),
        }
    }
}

impl<T> Deref for UniqueHandle<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.object.deref()
    }
}

impl<T> DerefMut for UniqueHandle<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.object.deref_mut()
    }
}

impl<T> Drop for UniqueHandle<T> {
    fn drop(&mut self) {
        // Safety: self.object is not accessed anymore after this point.
        let object = unsafe { ManuallyDrop::take(&mut self.object) };
        let result = self.pool.sender.try_send(object);
        debug_assert!(
            result.is_ok(),
            "Could not return object to pool, this should not happen!"
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn get_returns_immediately_when_an_object_is_free() {
        let pool = UniquePool::new(1, || 7u32);
        let handle = pool.get();
        assert_eq!(*handle, 7);
        drop(handle);
        assert_eq!(pool.num_available(), 1);
    }

    #[test]
    fn get_wakes_when_handle_is_dropped_from_another_thread() {
        let pool = UniquePool::new(1, || 42u32);
        let handle = pool.try_get().expect("pool starts full");
        let started = Arc::new(AtomicBool::new(false));
        let finished = Arc::new(AtomicBool::new(false));

        let waiter = {
            let pool = Arc::clone(&pool);
            let started = Arc::clone(&started);
            let finished = Arc::clone(&finished);
            thread::spawn(move || {
                started.store(true, Ordering::SeqCst);
                let acquired = pool.get();
                finished.store(true, Ordering::SeqCst);
                *acquired
            })
        };

        while !started.load(Ordering::SeqCst) {
            thread::yield_now();
        }
        thread::sleep(Duration::from_millis(50));
        assert!(
            !finished.load(Ordering::SeqCst),
            "get() returned before the outstanding handle was dropped"
        );

        drop(handle);
        assert_eq!(waiter.join().expect("waiter thread panicked"), 42);
        assert!(finished.load(Ordering::SeqCst));
        assert_eq!(pool.num_available(), 1);
    }

    #[test]
    fn get_timeout_returns_none_when_the_pool_stays_empty() {
        let pool = UniquePool::new(1, || ());
        let _handle = pool.try_get().expect("pool starts full");
        let start = Instant::now();
        assert!(pool.get_timeout(Duration::from_millis(30)).is_none());
        assert!(start.elapsed() >= Duration::from_millis(30));
    }

    #[test]
    fn get_timeout_returns_a_handle_when_one_is_free() {
        let pool = UniquePool::new(1, || 9u32);
        let handle = pool
            .get_timeout(Duration::from_millis(50))
            .expect("object should be available immediately");
        assert_eq!(*handle, 9);
    }

    #[test]
    fn zero_size_pool_times_out_and_never_yields_try_get() {
        let pool = UniquePool::<u8>::new(0, || unreachable!("zero-size pool must not construct T"));
        assert!(pool.try_get().is_none());
        assert!(pool.get_timeout(Duration::from_millis(20)).is_none());
        assert_eq!(pool.num_available(), 0);
    }
}
