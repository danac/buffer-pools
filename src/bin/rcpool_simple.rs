use buffer_pools::{RcHandle, RcPool};
use std::sync::{Arc, mpsc};
use std::thread;

struct MyObject {
    string: String,
}
type ObjectPool = RcPool<MyObject>;
type ObjectHandle = RcHandle<MyObject>;
fn produce(pool: &Arc<ObjectPool>) -> Result<ObjectHandle, &'static str> {
    let mut handle = pool.try_get().ok_or("Failed to get object")?;
    RcHandle::get_mut(&mut handle)
        .ok_or("Cannot get mutable ref to object")?
        .string
        .push_str("Hi!");
    Ok(handle)
}

fn main() -> Result<(), &'static str> {
    let pool = ObjectPool::new(10, || MyObject {
        string: String::with_capacity(100),
    });
    let (tx, rx) = mpsc::channel();
    thread::scope(|s| {
        // Producer
        s.spawn(move || {
            let pool = pool.clone();
            for i in 0..10 {
                let object = produce(&pool).unwrap();
                println!("[Producer]: {}", object.string);
                tx.send(object).unwrap();
            }
        });

        // Consumer
        s.spawn(move || {
            while let Ok(object) = rx.recv() {
                println!("From second thread: {}", object.string);
            }
        });
    });

    Ok(())
}
