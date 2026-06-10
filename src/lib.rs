//! Collection of lock-free buffer pools.
mod unique_pool;
mod refcount_pool;

pub use unique_pool::{Pool, Handle};
pub use refcount_pool::{RcPool, RcHandle};