//! Collection of threadsafe, lock-free buffer pools.
//! 
//! The following implementations are available:
//! * [`UniquePool`] for multithreaded exclusive access to pooled objects (i.e., unique, read/write access)
//! * [`RcPool`] for multithreaded shared access to pooled objects (i.e., shared, read-only access)
//! 
//! # Use cases
//!
//! | Use Case | Recommended Implementation |
//! |----------|---------------------------|
//! | TBC | TBC |
//!
mod refcount_pool;
mod unique_pool;

pub use refcount_pool::{RcHandle, RcPool};
pub use unique_pool::{UniqueHandle, UniquePool};
