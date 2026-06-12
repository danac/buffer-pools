use crossbeam_channel::{Receiver, Sender, bounded};
use std::mem::ManuallyDrop;
use std::ops::Deref;
use std::ptr::NonNull;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering, fence};

pub struct RcPool<T> {
    sender: Sender<T>,
    receiver: Receiver<T>,
}

struct RcHandleData<T> {
    object: ManuallyDrop<T>,
    pool: Arc<RcPool<T>>,
    refcount: AtomicUsize,
}

pub struct RcHandle<T> {
    data: NonNull<RcHandleData<T>>,
}

impl<T> RcPool<T> {
    pub fn new(pool_size: usize, mut f: impl FnMut() -> T) -> Arc<Self> {
        let (sender, receiver) = bounded(pool_size);
        (0..pool_size).for_each(|_| {
            // Sending should not fail since the channel has the correct capacity.
            sender.try_send(f()).unwrap();
        });
        Arc::new(Self { sender, receiver })
    }

    pub fn try_get(self: &Arc<Self>) -> Option<RcHandle<T>> {
        self.receiver.try_recv().ok().map(|object| RcHandle {
            data: NonNull::from(Box::leak(Box::new(RcHandleData {
                object: ManuallyDrop::new(object),
                pool: Arc::clone(self),
                refcount: AtomicUsize::new(1),
            }))),
        })
    }

    /// Returns the number of objects currently available in the pool.
    pub fn num_available(&self) -> usize {
        self.receiver.len()
    }
}

impl<T> RcHandle<T> {
    fn data(&self) -> &RcHandleData<T> {
        // Safety: data pointer is always non-null and valid as long as an instance is around
        unsafe { self.data.as_ref() }
    }
}

impl<T> RcHandle<T> {
    pub fn get_mut(handle: &mut Self) -> Option<&mut T> {
        if handle.data().refcount.load(Ordering::Relaxed) == 1 {
            fence(Ordering::Acquire);
            unsafe { Some(&mut handle.data.as_mut().object) }
        } else {
            None
        }
    }
}

impl<T> Deref for RcHandle<T> {
    type Target = T;
    fn deref(&self) -> &T {
        &self.data().object
    }
}

impl<T> Clone for RcHandle<T> {
    fn clone(&self) -> Self {
        self.data().refcount.fetch_add(1, Ordering::Relaxed);
        RcHandle { data: self.data }
    }
}

impl<T> Drop for RcHandle<T> {
    fn drop(&mut self) {
        if self.data().refcount.fetch_sub(1, Ordering::Release) == 1 {
            fence(Ordering::Acquire);
            // Safety: if we made it here, we are the last reference to the object (the pointer
            // is not aliased and won't be used anymore). The data is valid because it was allocated
            // by Box::new in the constructor we are the only ones dropping it.
            let mut handle_data = unsafe { Box::from_raw(self.data.as_ptr()) };
            // Safety: handle_data.object is not accessed anymore after this point.
            let object = unsafe { ManuallyDrop::take(&mut handle_data.object) };
            let result = handle_data.pool.sender.try_send(object);
            debug_assert!(
                result.is_ok(),
                "Could not return object to pool, this should not happen!"
            );
            drop(handle_data);
        }
    }
}

unsafe impl<T: Send + Sync> Send for RcHandle<T> {}
unsafe impl<T: Send + Sync> Sync for RcHandle<T> {}

#[cfg(test)]
mod tests {
    use std::thread;
    use super::*;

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