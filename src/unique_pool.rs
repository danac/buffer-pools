use crossbeam_channel::{Receiver, Sender, bounded};
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// Thread-safe and lock-free object pool with exclusive access semantics.
///
/// # Usage
/// 1. Create a [`UniquePool`] with a fixed number of objects.
/// 2. Acquire a [`UniqueHandle`] to an object with [`UniquePool::try_get`].
/// 3. Use the handle as you would use the original object (it implements `Deref` and `DerefMut`).
/// 4. The handle returns the object to the pool when it is dropped.
///
/// The object handle models exclusive ownership of the object. It can be freely moved across threads
/// and dropped from any thread, at any time, but cannot be cloned.
///
/// Retrieving and returning objects to the pool is lock-free and performs no heap allocation.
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
/// It is safe to call [`try_get`](UniquePool::try_get) from multiple threads concurrently.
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
    /// `f` is only ever called in this constructor, never in later calls to [`UniquePool::try_get`].
    ///
    /// # Arguments
    ///
    /// * `pool_size` — capacity and number of objects to prefill.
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
    pub fn try_get(self: &Arc<Self>) -> Option<UniqueHandle<T>> {
        // This function takes an Arc as argument because the Handle it returns needs an Arc,
        // and it's impossible to recover an Arc<Pool<T>> from a &Pool<T>.
        self.receiver.try_recv().ok().map(|object| UniqueHandle {
            object: ManuallyDrop::new(object),
            pool: Arc::clone(self),
        })
    }

    /// Returns the number of objects currently available in the pool.
    pub fn num_available(&self) -> usize {
        self.receiver.len()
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
