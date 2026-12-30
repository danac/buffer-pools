//! Collection of threadsafe, lock-free buffer pools.
//!
//! The following implementations are available:
//! * [`UniquePool`] for multithreaded exclusive access to pooled objects (i.e., unique, read/write access)
//! * [`RcPool`] for multithreaded shared access to pooled objects (i.e., shared, read-only access)
//!
//! Both pools offer non-blocking [`UniquePool::try_get`] / [`RcPool::try_get`] for live callbacks,
//! and blocking [`UniquePool::get`] / [`RcPool::get`] plus [`UniquePool::get_timeout`] /
//! [`RcPool::get_timeout`] when the caller can wait for backpressure.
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
