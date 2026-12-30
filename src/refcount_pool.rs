use crossbeam_channel::{Receiver, RecvTimeoutError, Sender, bounded};
use std::cell::UnsafeCell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering, fence};
use std::time::Duration;

/// Structure used to store objects in the pool. Each object has an associated atomic counter
/// used to track the number of live handles linked to it.
///
/// Nodes are accessed and mutated using raw `NonNull` pointers.
/// Interior mutability (and hence `UnsafeCell`) is needed to prevent the nodes from being
/// considered "frozen" in memory since no references to them are kept (only pointers).
///
/// Nodes are aligned to 128 bytes so that adjacent atomic refcounts cannot share a cache line.
/// Concurrent `clone`/`drop` of handles to neighbouring nodes would otherwise false-share: a
/// write to one refcount invalidates the line for every core holding a neighbour. 128 bytes is
/// used rather than 64 because modern x86 spatial prefetchers pull pairs of 64-byte lines, and
/// Apple Silicon as well as other aarch64 cores use 128-byte lines. The padding is small next to
/// a typical pooled sample buffer, and it also keeps a node's `UnsafeCell` off the neighbour's
/// refcount line.
#[repr(align(128))]
struct RcPoolNode<T> {
    object: UnsafeCell<T>,
    refcount: AtomicUsize,
}

/// Thread-safe and lock-free object pool with shared access semantics.
///
/// # Usage
///
/// 1. Create a [`RcPool`]
/// 2. Acquire a [`RcHandle`] to an object with [`RcPool::try_get`], [`RcPool::get`], or
///    [`RcPool::get_timeout`].
/// 3. Use [`RcHandle::get_mut`] to mutate the object
/// 4. Use the handle to read the original object (it implements `Deref`) and clone it if necessary
/// 5. The handle returns the object to the pool when it is dropped.
///
/// The handle models access semantics and provides either read-write or read-only access depending
/// on the number of active handles.
///
/// [`try_get`](RcPool::try_get) and returning objects to the pool are lock-free and perform no
/// heap allocation. [`get`](RcPool::get) and [`get_timeout`](RcPool::get_timeout) wait for a free
/// object instead of failing immediately; see those methods for the allocation trade-off.
///
/// This implementation is well-suited for the following scenarios:
///  * high-throughput DSP code where buffers go through several parallel processing chains
///
/// ```text
///                    ┌─────────────┐
///     ┌─────────────►│    Pool     │◄─────────────┐
///     │              └──────┬──────┘              │
///     │                     │                     │
///     │                     ▼                     │
///     │              ┌─────────────┐              │
///     │              │  Producer   │              │
///     │              └──────┬──────┘              │
///     │                     │                     │
///     │           ┌─────────┴─────────┐           │
///     │           │                   │           │
///     │           ▼                   ▼           │
///     │   ┌─────────────┐       ┌─────────────┐   │
///     └───│ Consumer 1  │       │ Consumer 2  │───┘
///         └─────────────┘       └─────────────┘
/// ```
///
///
/// # Implementation notes
///
/// The pool stores all objects in a fixed heap-allocated array of nodes. Each node contains one
/// pooled object and an atomic reference counter tracking how many live handles currently point to
/// that object.
///
/// A lock-free MPMC bounded channel is used as a freelist of currently available nodes. The channel
/// only stores pointers to nodes in the backing array. Consequently, acquiring, cloning, and
/// returning handles does not move the underlying objects. [`try_get`](RcPool::try_get), clone,
/// and drop perform no heap allocation after pool creation.
///
/// Each node is aligned to 128 bytes. Adjacent nodes therefore occupy distinct cache lines, so
/// concurrent `clone`/`drop` of handles to different objects does not false-share the atomic
/// refcounts.
///
/// The pool is held in an `Arc` that is cloned into every [`RcHandle`]. This keeps the backing
/// node array alive until the last handle is dropped.
///
/// [`try_get`](RcPool::try_get) takes `&Arc<RcPool>`, so the pool may be shared across threads.
/// That requires `RcPool` to be `Sync`, which in turn requires a `Sync` channel receiver.
/// `crossbeam_channel::bounded` provides one; `std::sync::mpsc` does not (its `Receiver` is
/// `!Sync`), so the freelist cannot be built on `std::mpsc` if the pool is to live behind `Arc`.
///
/// It is safe to call [`try_get`](RcPool::try_get), [`get`](RcPool::get), and
/// [`get_timeout`](RcPool::get_timeout) from multiple threads concurrently. Handles may be cloned,
/// moved across threads, and dropped from any thread.
///
/// # Address stability
///
/// The fixed backing array gives pooled objects stable addresses after pool creation (the objects are
/// moved once inside the heap allocation in the [`RcPool::new`] constructor). This can be
/// useful for address-sensitive objects or external APIs that cache object addresses. However, this
/// is not currently a pinning API: mutable access is exposed as `&mut T`, which allows safe code to
/// move or replace the value stored in a node.
///
/// # Example
///
/// ```
/// use buffer_pools::{RcHandle, RcPool};
/// use std::sync::mpsc;
/// use std::thread;
///
/// struct Object {
///     data: Vec<f32>,
/// }
///
/// fn main() -> Result<(), &'static str> {
///     let pool = RcPool::new(10, || Object {
///         data: Vec::with_capacity(10)
///     });
///     let mut handle = pool.try_get().ok_or("Failed to get object")?;
///     RcHandle::get_mut(&mut handle)
///         .ok_or("Cannot get mutable ref to object")?
///         .data
///         .resize(10, 13.13);
///
///     let (tx1, rx1) = mpsc::channel();
///     let (tx2, rx2) = mpsc::channel();
///     tx1.send(handle.clone()).unwrap();
///     tx2.send(handle).unwrap();
///
///     drop(tx1);
///     drop(tx2);
///
///     thread::scope(|s| {
///         // Consumer 1
///         s.spawn(move || {
///             while let Ok(object) = rx1.recv() {
///                 println!("From first thread: {:?}", object.data);
///             }
///         });
///
///         // Consumer 2
///         s.spawn(move || {
///             while let Ok(object) = rx2.recv() {
///                 println!("From second thread: {:?}", object.data);
///             }
///         });
///     });
///
///     Ok(())
/// }
/// ```
///
pub struct RcPool<T> {
    /// Channel endpoint used to return objects to the pool.
    sender: Sender<NonNull<RcPoolNode<T>>>,
    /// Channel endpoint used to pop objects from the pool.
    receiver: Receiver<NonNull<RcPoolNode<T>>>,
    /// Pointer to the array of pooled nodes.
    nodes: NonNull<[RcPoolNode<T>]>,
}

/// Accessor for pooled objects.
///
/// It uses an atomic reference counter to provide either:
/// * shared (i.e., read-only) access to the underlying object
/// * exclusive (i.e., read-write) access if the reference count is 1
pub struct RcHandle<T> {
    /// Arc to the pool, so it stays alive until this handle returns the node when dropped
    pool: Arc<RcPool<T>>,
    /// Pointer to the pool node containing the object
    data: NonNull<RcPoolNode<T>>,
}

impl<T> RcPool<T> {
    /// Creates a pool wrapped in an `Arc`.
    ///
    /// `pool_size` is the capacity and the number of objects to prefill. A size of `0` creates an
    /// empty pool: [`try_get`](Self::try_get) always returns `None`, [`get`](Self::get) waits
    /// forever, and [`get_timeout`](Self::get_timeout) returns `None`.
    pub fn new(pool_size: usize, mut f: impl FnMut() -> T) -> Arc<Self> {
        let node_vec: Vec<RcPoolNode<T>> = (0..pool_size)
            .map(|_| RcPoolNode {
                object: UnsafeCell::new(f()),
                refcount: AtomicUsize::new(0),
            })
            .collect();
        let nodes = NonNull::new(Box::into_raw(node_vec.into_boxed_slice())).unwrap();
        let (sender, receiver) = bounded(pool_size);
        let first: NonNull<RcPoolNode<T>> = nodes.cast();
        for i in 0..pool_size {
            // Safety: `i` is in bounds of the allocation behind `nodes`.
            let ptr = unsafe { first.add(i) };
            // Sending should not fail since the channel has the correct capacity.
            sender.try_send(ptr).unwrap();
        }
        Arc::new(Self {
            sender,
            receiver,
            nodes,
        })
    }

    /// Returns a handle to an object in the pool if one is available.
    /// Each handle keeps an `Arc` to the pool.
    ///
    /// This method never enters the backing channel's blocking or waker path. Use
    /// [`get`](Self::get) or [`get_timeout`](Self::get_timeout) when the caller can wait for a
    /// handle to be returned.
    pub fn try_get(self: &Arc<Self>) -> Option<RcHandle<T>> {
        self.receiver.try_recv().ok().map(|ptr| self.checkout(ptr))
    }

    /// Retrieves a handle to an object in the pool, blocking until one is available.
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
    pub fn get(self: &Arc<Self>) -> RcHandle<T> {
        let ptr = self
            .receiver
            .recv()
            .expect("pool freelist disconnected while the pool is still alive");
        self.checkout(ptr)
    }

    /// Retrieves a handle to an object in the pool, waiting up to `timeout` for one to become
    /// available.
    ///
    /// # Returns
    ///
    /// `Some(RcHandle)` if an object is acquired before `timeout` elapses, `None` on timeout.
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
    pub fn get_timeout(self: &Arc<Self>, timeout: Duration) -> Option<RcHandle<T>> {
        match self.receiver.recv_timeout(timeout) {
            Ok(ptr) => Some(self.checkout(ptr)),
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

    /// Builds a handle for a node just taken from the freelist and sets its refcount to 1.
    ///
    /// The previous holder returned the node with a `Release` decrement and an `Acquire` fence
    /// before sending the pointer. Receiving that pointer from the channel synchronizes with the
    /// send, so the `Relaxed` load and store below observe a quiescent node.
    fn checkout(self: &Arc<Self>, ptr: NonNull<RcPoolNode<T>>) -> RcHandle<T> {
        let handle = RcHandle {
            data: ptr,
            pool: Arc::clone(self),
        };
        debug_assert_eq!(handle.data().refcount.load(Ordering::Relaxed), 0);
        handle.data().refcount.store(1, Ordering::Relaxed);
        handle
    }
}
impl<T> Drop for RcPool<T> {
    /// Drops all object nodes that were created and turned into raw pointers in the constructor.
    fn drop(&mut self) {
        // Safety:
        // 1. No other handle is alive at this point because they all owned an Arc to the pool
        // 2. Pointer is valid because it was created in the constructor and is never changed after
        // 3. This is the only place where the nodes are freed
        drop(unsafe { Box::from_raw(self.nodes.as_ptr()) });
    }
}

impl<T> RcHandle<T> {
    /// Dereferences the pointer to the node containing the pooled object (convenience method).
    fn data(&self) -> &RcPoolNode<T> {
        // Safety: data pointer is valid during the whole lifetime of the pool instance.
        unsafe { self.data.as_ref() }
    }
}

impl<T> Clone for RcHandle<T> {
    /// Increments the reference count of the underlying object and returns a new handle.
    fn clone(&self) -> Self {
        let old_count = self.data().refcount.fetch_add(1, Ordering::Relaxed);
        // Guard against refcount overflow (e.g. via `mem::forget`-ed clones), which
        // would wrap the count and free the node while references are alive.
        if old_count > isize::MAX as usize {
            std::process::abort();
        }
        RcHandle {
            data: self.data,
            pool: self.pool.clone(),
        }
    }
}
impl<T> Deref for RcHandle<T> {
    type Target = T;
    /// Returns a shared reference to the underlying object.
    fn deref(&self) -> &T {
        // Safety: If this method is called, no mutable reference to the object exists, since one
        // can only be obtained through `get_mut`, which requires exclusive access
        // (i.e. it requires &mut self) and would prevent this method from being called.
        // So the aliasing rules are upheld.
        unsafe { self.data().object.get().as_ref_unchecked() }
    }
}

impl<T> RcHandle<T> {
    /// Returns an exclusive reference to the underlying object if there are no other handles.
    pub fn get_mut(handle: &mut Self) -> Option<&mut T> {
        if handle.data().refcount.load(Ordering::Relaxed) == 1 {
            fence(Ordering::Acquire);
            // Safety: data pointer is always non-null and valid as long as the pool instance is around
            // which it is because we hold an Arc to it, and there are no other references to the
            // object because we own the handle exclusively.
            unsafe { Some(&mut *handle.data().object.get()) }
            // Instead of: handle.data.as_mut().object.get_mut()
            // that way we don't assert &mut over the entire RcPoolNode
        } else {
            None
        }
    }
}

impl<T> Drop for RcHandle<T> {
    /// Returns an object to the pool if there are no other handles.
    fn drop(&mut self) {
        if self.data().refcount.fetch_sub(1, Ordering::Release) == 1 {
            fence(Ordering::Acquire);
            let result = self.pool.sender.try_send(self.data);
            debug_assert!(
                result.is_ok(),
                "Could not return object to pool, this should not happen!"
            );
        }
    }
}

// [`RcPool`] is not automatically `Send`/`Sync` because of the `NonNull` pointers. We need it to
// be `Send` and `Sync` because the [`RcHandle`] instances contain an `Arc` to the pool and can be
// cloned, moved to and used from different threads. This requires the pooled object type to be `Send`,
// because the pool can be dropped (and hence the objects deallocated) by any thread.
// `Sync` is not needed on the underlying object type because objects are never accessed
// concurrently by [`RcPool`] methods.
// Safety: `Send` is safe because the channel endpoints can be moved and nodes are heap-allocated.
// `Sync` is safe because the channel operations are thread-safe.
unsafe impl<T: Send> Send for RcPool<T> {}
unsafe impl<T: Send> Sync for RcPool<T> {}

// [`RcHandle`] is not automatically `Send`/`Sync` because of the `NonNull` pointers.
// [`RcHandle`] can exclusively borrow the underlying object in any thread as well as dereference it
// in several threads concurrently, so the underlying type has to be both `Send` and `Sync`.
// Safety: `Send` is safe because the node pointer remains valid during the lifetime of the pool,
// to which [`RcHandle`] holds a shared reference. `Sync` is safe since [`RcPoolNode`] is made
// thread-safe by relying on atomic refcount for synchronization. The object pool is safe to access
// thanks to the Arc and is itself thread-safe.
unsafe impl<T: Send + Sync> Send for RcHandle<T> {}
unsafe impl<T: Send + Sync> Sync for RcHandle<T> {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::mem::{align_of, size_of};
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn handles_can_be_cloned_and_moved_to_threads() -> Result<(), &'static str> {
        let pool = RcPool::new(10, || String::with_capacity(100));
        let mut handle = pool.try_get().ok_or("Failed to get object")?;
        let string = RcHandle::get_mut(&mut handle).ok_or("Cannot get mutable ref to object")?;
        string.push_str("Hi!");
        thread::scope(|s| {
            let thread_handle = handle.clone();
            s.spawn(move || {
                println!("From first thread: {}", *thread_handle);
            });
            let thread_handle = handle.clone();
            s.spawn(move || {
                println!("From second thread: {}", *thread_handle);
            });
        });

        Ok(())
    }

    #[test]
    fn get_wakes_when_handle_is_dropped_from_another_thread() {
        let pool = RcPool::new(1, || 42u32);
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
        let pool = RcPool::new(1, || ());
        let _handle = pool.try_get().expect("pool starts full");
        let start = Instant::now();
        assert!(pool.get_timeout(Duration::from_millis(30)).is_none());
        assert!(start.elapsed() >= Duration::from_millis(30));
    }

    #[test]
    fn get_timeout_succeeds_after_another_thread_drops_the_handle() {
        let pool = RcPool::new(1, || 5u32);
        let handle = pool.try_get().expect("pool starts full");
        let releaser = thread::spawn(move || {
            thread::sleep(Duration::from_millis(20));
            drop(handle);
        });

        let acquired = pool
            .get_timeout(Duration::from_secs(1))
            .expect("handle should be returned before the timeout");
        assert_eq!(*acquired, 5);
        releaser.join().expect("releaser thread panicked");
    }

    #[test]
    fn zero_size_pool_times_out_and_never_yields_try_get() {
        let pool = RcPool::<u8>::new(0, || unreachable!("zero-size pool must not construct T"));
        assert!(pool.try_get().is_none());
        assert!(pool.get_timeout(Duration::from_millis(20)).is_none());
        assert_eq!(pool.num_available(), 0);
    }

    #[test]
    fn nodes_are_cache_line_aligned_and_do_not_share_a_line() {
        assert_eq!(align_of::<RcPoolNode<u8>>(), 128);
        assert!(size_of::<RcPoolNode<u8>>() >= 128);
        assert_eq!(size_of::<RcPoolNode<u8>>() % 128, 0);

        let nodes: Box<[RcPoolNode<u8>]> = (0..3)
            .map(|value| RcPoolNode {
                object: UnsafeCell::new(value),
                refcount: AtomicUsize::new(0),
            })
            .collect();

        let first = std::ptr::from_ref(&nodes[0]) as usize;
        assert_eq!(first % 128, 0);
        for index in 1..nodes.len() {
            let previous = std::ptr::from_ref(&nodes[index - 1]) as usize;
            let current = std::ptr::from_ref(&nodes[index]) as usize;
            assert_eq!(current % 128, 0);
            assert!(
                current - previous >= 128,
                "adjacent nodes share a 128-byte line: {previous:#x} and {current:#x}"
            );
            let previous_refcount = std::ptr::from_ref(&nodes[index - 1].refcount) as usize;
            let current_refcount = std::ptr::from_ref(&nodes[index].refcount) as usize;
            assert!(
                current_refcount.abs_diff(previous_refcount) >= 128,
                "adjacent refcounts share a 128-byte line"
            );
        }
    }

    #[test]
    fn concurrent_clone_and_drop_returns_every_node() {
        const POOL_SIZE: usize = 8;
        const THREADS: usize = 4;
        const ITERATIONS: usize = 500;

        let pool = RcPool::new(POOL_SIZE, || AtomicUsize::new(0));
        thread::scope(|scope| {
            for _ in 0..THREADS {
                let pool = Arc::clone(&pool);
                scope.spawn(move || {
                    for _ in 0..ITERATIONS {
                        let handle = pool.get();
                        handle.fetch_add(1, Ordering::Relaxed);
                        let clones: Vec<_> = (0..3).map(|_| handle.clone()).collect();
                        for clone in &clones {
                            assert!(clone.load(Ordering::Relaxed) > 0);
                        }
                        drop(clones);
                        drop(handle);
                    }
                });
            }
        });

        assert_eq!(pool.num_available(), POOL_SIZE);
        let mut recovered = Vec::new();
        for _ in 0..POOL_SIZE {
            let mut handle = pool
                .try_get()
                .expect("every node should be back in the pool");
            assert!(
                RcHandle::get_mut(&mut handle).is_some(),
                "returned node must be uniquely owned"
            );
            recovered.push(handle);
        }
        assert!(pool.try_get().is_none());
        let total: usize = recovered
            .iter()
            .map(|handle| handle.load(Ordering::Relaxed))
            .sum();
        assert_eq!(total, THREADS * ITERATIONS);
    }
}
