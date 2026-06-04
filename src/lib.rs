//! Collection of lock-free buffer pools.
pub mod unique_pool;
pub use unique_pool::{Pool, Handle};