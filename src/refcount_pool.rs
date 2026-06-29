use crossbeam_channel::{Receiver, Sender, bounded};
use std::cell::UnsafeCell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering, fence};

/// Structure used to store objects in the pool. Each object has an associated atomic counter
/// used to track the number of live handles linked to it.
///
/// Nodes are accessed and mutated using raw `NonNull` pointers.
/// Interior mutability (and hence `UnsafeCell`) is needed to prevent the nodes from being
/// considered "frozen" in memory since no references to them are kept (only pointers).
struct RcPoolNode<T> {
    object: UnsafeCell<T>,
    refcount: AtomicUsize,
}

/// Thread-safe and lock-free object pool with shared access semantics.
///
/// # Usage
///
/// 1. Create a [`RcPool`]
/// 2. Acquire a [`RcHandle`] to an object with [`RcPool::try_get`].
/// 3. Use [`RcHandle::get_mut`] to mutate the object
/// 4. Use the handle to read the original object (it implements `Deref`) and clone it if necessary
/// 5. The handle returns the object to the pool when it is dropped.
///
/// The handle models access semantics and provides either read-write or read-only access depending
/// on the number of active handles.
///
/// Retrieving and returning objects to the pool is lock-free and performs no heap allocation.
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
/// returning handles does not move the underlying objects and performs no heap allocation after
/// pool creation.
///
/// The pool is held in an `Arc` that is cloned into every [`RcHandle`]. This keeps the backing
/// node array alive until the last handle is dropped.
///
/// [`try_get`](RcPool::try_get) takes `&Arc<RcPool>`, so the pool may be shared across threads.
/// That requires `RcPool` to be `Sync`, which in turn requires a `Sync` channel receiver.
/// `crossbeam_channel::bounded` provides one; `std::sync::mpsc` does not (its `Receiver` is
/// `!Sync`), so the freelist cannot be built on `std::mpsc` if the pool is to live behind `Arc`.
///
/// It is safe to call [`try_get`](RcPool::try_get) from multiple threads concurrently. Handles
/// may be cloned, moved across threads, and dropped from any thread.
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
    pub fn try_get(self: &Arc<Self>) -> Option<RcHandle<T>> {
        self.receiver
            .try_recv()
            .ok()
            .map(|object| RcHandle {
                data: object,
                pool: Arc::clone(self),
            })
            .inspect(|handle| {
                debug_assert_eq!(handle.data().refcount.load(Ordering::Relaxed), 0);
                handle.data().refcount.store(1, Ordering::Relaxed);
            })
    }

    /// Returns the number of objects currently available in the pool.
    pub fn num_available(&self) -> usize {
        self.receiver.len()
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
    use std::thread;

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
}
