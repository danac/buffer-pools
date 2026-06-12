use buffer_pools::{RcHandle, RcPool};
use std::thread;

fn main() -> Result<(), &'static str> {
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
