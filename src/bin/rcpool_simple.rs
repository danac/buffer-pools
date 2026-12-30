use buffer_pools::{RcHandle, RcPool};
use std::sync::mpsc;
use std::thread;

struct Object {
    data: Vec<f32>,
}

fn main() -> Result<(), &'static str> {
    let pool = RcPool::new(10, || Object {
        data: Vec::with_capacity(10),
    });
    let mut handle = pool.try_get().ok_or("Failed to get object")?;
    RcHandle::get_mut(&mut handle)
        .ok_or("Cannot get mutable ref to object")?
        .data
        .resize(10, 13.13);

    let (tx1, rx1) = mpsc::channel();
    let (tx2, rx2) = mpsc::channel();
    tx1.send(handle.clone()).unwrap();
    tx2.send(handle).unwrap();

    drop(tx1);
    drop(tx2);

    thread::scope(|s| {
        // Consumer 1
        s.spawn(move || {
            while let Ok(object) = rx1.recv() {
                println!("From first thread: {:?}", object.data);
            }
        });

        // Consumer 2
        s.spawn(move || {
            while let Ok(object) = rx2.recv() {
                println!("From second thread: {:?}", object.data);
            }
        });
    });

    Ok(())
}
