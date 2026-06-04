use std::sync::Arc;
use crossbeam_channel::{Receiver, Sender};


struct RcPool<T> {
    sender: Sender<T>,
    receiver: Receiver<T>,
}

struct RcHandle<T> {
    object: Option<T>,
    pool: Arc<RcPool<T>>
}