use buffer_pools::exclusive_pool::{Handle, Pool};
use crossbeam_channel::bounded;
use std::sync::Arc;

struct Object {
    data: Vec<f32>,
}

fn main() {
    const MAX_PENDING_JOBS: usize = 10;
    const NUMBER_OF_BUFFERS: usize = 10;
    const BUFFER_LEN: usize = 1024;

    let pool = Arc::new(Pool::<Object>::new(NUMBER_OF_BUFFERS, || Object {
        data: vec![0.0; BUFFER_LEN],
    }));
    let (job_tx, job_rx) = bounded::<Handle<Object>>(MAX_PENDING_JOBS);

    let consumer = std::thread::Builder::new()
        .name("consumer".to_string())
        .spawn(move || {
            println!("Worker starting");
            loop {
                match job_rx.recv() {
                    Ok(object) => {
                        // Do something with the buffer data
                        let mean = object.data.iter().sum::<f32>() / (object.data.len() as f32);
                        println!("Received job, mean value of buffer is: {mean}");
                    }
                    Err(err) => {
                        let msg = err.to_string();
                        println!("Worker could not receive job: {msg}");
                        break;
                    }
                }
            }
            println!("Worker exited");
        }).unwrap();

    let producer = std::thread::Builder::new()
        .name("producer".to_string())
        .spawn(move || {
            if let Some(mut object) = pool.try_get() {
                // Fill the buffer with data.
                object.data.fill(13.0);
                println!("Sending job");
                job_tx.try_send(object).unwrap_or_else(|err| {
                    let msg = err.to_string();
                    println!("Could not send job: {msg}");
                });
            }
            drop(job_tx);
        }).unwrap();

    for thread in [consumer, producer] {
        thread.join().unwrap_or_else(|err| {
            if let Some(msg) = err.downcast_ref::<&str>() {
                eprintln!("Thread panicked1: {msg}");
            } else {
                eprintln!("Thread panicked with a non-string payload");
            }
        });
    }
}
