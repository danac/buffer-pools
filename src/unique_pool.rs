//! Thread-safe object pool for [`Send`] types with uniquely owned handles that return
//! the objects to the pool automatically when dropped.
//!
//! The pool is backed by a lock-free MPMC bounded channel used as a freelist. Consequently,
//! handles can be freely moved across threads and dropped from any thread at any time.
//! Besides, it is safe to call [`Pool::try_get`] from multiple threads concurrently.
//!
//! Objects are created once in [`Pool::new`], checked out with [`Pool::try_get`], and returned
//! when a [`Handle`] is dropped. Acquire and return are non-blocking.
//!
//! # Example
//!
//! Minimal usage:
//! ```
//! use buffer_pools::Pool;
//!
//! let pool = Pool::new(4, || vec![0u8; 1024]);
//! if let Some(mut buf) = pool.try_get() {
//!     buf[0] = 1;
//! } // returned to the pool on drop
//! ```
//! Producer-consumer example:
//! ```
//! use buffer_pools::{Handle, Pool};
//! use crossbeam_channel::bounded;
//!
//! struct Object {
//!     data: Vec<f32>,
//! }
//!
//! fn main() {
//!     const MAX_PENDING_JOBS: usize = 10;
//!     const NUMBER_OF_BUFFERS: usize = 10;
//!     const BUFFER_LEN: usize = 1024;
//!
//!     let pool = Pool::<Object>::new(NUMBER_OF_BUFFERS, || Object {
//!         data: vec![0.0; BUFFER_LEN],
//!     });
//!     let (job_tx, job_rx) = bounded::<Handle<Object>>(MAX_PENDING_JOBS);
//!
//!     let consumer = std::thread::Builder::new()
//!         .name("consumer".to_string())
//!         .spawn(move || {
//!             println!("Worker starting");
//!             loop {
//!                 match job_rx.recv() {
//!                     Ok(object) => {
//!                         // Do something with the buffer data
//!                         let mean = object.data.iter().sum::<f32>() / (object.data.len() as f32);
//!                         println!("Received job, mean value of buffer is: {mean}");
//!                     }
//!                     Err(err) => {
//!                         let msg = err.to_string();
//!                         println!("Worker could not receive job: {msg}");
//!                         break;
//!                     }
//!                 }
//!             }
//!             println!("Worker exited");
//!         })
//!         .unwrap();
//!
//!     let producer = std::thread::Builder::new()
//!         .name("producer".to_string())
//!         .spawn(move || {
//!             if let Some(mut object) = pool.try_get() {
//!                 // Fill the buffer with data.
//!                 object.data.fill(13.0);
//!                 println!("Sending job");
//!                 job_tx.try_send(object).unwrap_or_else(|err| {
//!                     let msg = err.to_string();
//!                     println!("Could not send job: {msg}");
//!                 });
//!             }
//!             drop(job_tx);
//!         })
//!         .unwrap();
//!
//!     for thread in [consumer, producer] {
//!         thread.join().unwrap_or_else(|err| {
//!             if let Some(msg) = err.downcast_ref::<&str>() {
//!                 eprintln!("Thread panicked: {msg}");
//!             } else {
//!                 eprintln!("Thread panicked with a non-string payload");
//!             }
//!         });
//!     }
//! }
//! ```

use crossbeam_channel::{Receiver, Sender, bounded};
use std::mem::ManuallyDrop;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

/// Fixed-capacity pool of reusable `T` values.
pub struct Pool<T> {
    sender: Sender<T>,
    receiver: Receiver<T>,
}

/// Unique lease of one pooled object.
///
/// [`Deref`] and [`DerefMut`] target `T`. On drop, the value is returned to the pool via
/// `try_send`; if the freelist is full, the value is dropped instead.
///
/// `T` must be [`Send`] and `'static` so the handle can be moved across threads without
/// borrowing stack data.
pub struct Handle<T: Send + 'static> {
    object: ManuallyDrop<T>,
    pool: Arc<Pool<T>>,
}

impl<T: Send + 'static> Pool<T> {
    /// Creates a pool of `pool_size` objects, each initialized by `f`.
    ///
    /// `f` is only ever called in this constructor, never in later calls to [`Pool::try_get`].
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

    /// Tries to lease one object from the pool without blocking.
    ///
    /// Does not heap-allocate or initialize objects.
    ///
    /// # Returns
    ///
    /// `Some([`Handle`])` if an object is free, `None` if the pool is exhausted.
    pub fn try_get(self: &Arc<Self>) -> Option<Handle<T>> {
        // This function takes an Arc as argument because the Handle it returns needs an Arc,
        // and it's impossible to recover an Arc<Pool<T>> from a &Pool<T>.
        self.receiver.try_recv().ok().map(|object| Handle {
            object: ManuallyDrop::new(object),
            pool: Arc::clone(self),
        })
    }

    /// Returns the number of objects currently available in the pool.
    pub fn num_available(&self) -> usize {
        self.receiver.len()
    }
}

impl<T: Send + 'static> Deref for Handle<T> {
    type Target = T;
    fn deref(&self) -> &T {
        self.object.deref()
    }
}

impl<T: Send + 'static> DerefMut for Handle<T> {
    fn deref_mut(&mut self) -> &mut T {
        self.object.deref_mut()
    }
}

impl<T: Send + 'static> Drop for Handle<T> {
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
