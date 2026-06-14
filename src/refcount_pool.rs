use crossbeam_channel::{Receiver, Sender, bounded};
use std::cell::UnsafeCell;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering, fence};

struct RcPoolNode<T> {
    object: UnsafeCell<T>,
    refcount: AtomicUsize,
}

pub struct RcPool<T> {
    sender: Sender<NonNull<RcPoolNode<T>>>,
    receiver: Receiver<NonNull<RcPoolNode<T>>>,
    nodes: NonNull<[RcPoolNode<T>]>,
}
// `RcPool` is not automatically `Send`/`Sync` because of the `NonNull` pointers.
// Safety: nodes are only ever accessed through handles (which enforce
// their own `T: Send + Sync` bounds), the channel endpoints are thread-safe, and a
// pooled object may migrate between threads across reuse cycles, hence `T: Send`.
unsafe impl<T: Send> Send for RcPool<T> {}
unsafe impl<T: Send> Sync for RcPool<T> {}

pub struct RcHandle<T> {
    pool: Arc<RcPool<T>>,
    data: NonNull<RcPoolNode<T>>,
}

// RcHandle is not automatically `Send`/`Sync` because of the `NonNull` pointers.
// Safety: RcPoolNode is made thread-safe by relying on the atomic refcount for synchronization.
// An object pool is safe to access thanks to the Arc
unsafe impl<T: Send + Sync> Send for RcHandle<T> {}
unsafe impl<T: Send + Sync> Sync for RcHandle<T> {}

impl<T> RcPool<T> {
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

    pub fn try_get(self: &Arc<Self>) -> Option<RcHandle<T>> {
        self.receiver.try_recv().ok().map(|object| RcHandle {
            data: object,
            pool: Arc::clone(self)
        }).map(|handle| {
            assert_eq!(handle.data().refcount.fetch_add(1, Ordering::Relaxed), 0);
            handle
        })
    }

    /// Returns the number of objects currently available in the pool.
    pub fn num_available(&self) -> usize {
        self.receiver.len()
    }
}
impl<T> Drop for RcPool<T> {
    fn drop(&mut self) {
        // Safety: `nodes` was created by `Box::into_raw` in `new` and is reclaimed only
        // here. No handles can be alive at this point because every `RcHandle` owns an
        // `Arc<RcPool<T>>`. Pointers still queued in the channel are dropped without
        // being dereferenced.
        drop(unsafe { Box::from_raw(self.nodes.as_ptr()) });
    }
}

impl<T> RcHandle<T> {
    fn data(&self) -> &RcPoolNode<T> {
        // Safety: data pointer is always non-null and valid as long as an instance is around
        unsafe { self.data.as_ref() }
    }
}

impl<T> Clone for RcHandle<T> {
    fn clone(&self) -> Self {
        self.data().refcount.fetch_add(1, Ordering::Relaxed);

        RcHandle {
            data: self.data.clone(),
            pool: self.pool.clone(),
        }
    }

}
impl<T> Deref for RcHandle<T> {
    type Target = T;
    fn deref(&self) -> &T {
        // Safety: data pointer is always non-null and valid as long as the pool instance is around
        // which it is because we hold an Arc to it, and there are no mutable references to it.
        unsafe { self.data().object.get().as_ref_unchecked() }
    }
}


impl<T> RcHandle<T> {
    pub fn get_mut(handle: &mut Self) -> Option<&mut T> {
        if handle.data().refcount.load(Ordering::Relaxed) == 1 {
            fence(Ordering::Acquire);
            // Safety: data pointer is always non-null and valid as long as the pool instance is around
            // which it is because we hold an Arc to it, and there are no other references to the
            // object because we own the handle exclusively.
            unsafe { Some(handle.data.as_mut().object.get_mut()) }
        } else {
            None
        }
    }
}

impl<T> Drop for RcHandle<T> {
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
