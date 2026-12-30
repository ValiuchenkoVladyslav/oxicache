//! The internals of the `oxicache-server` application, split out of the
//! binary so the workspace's tests (`oxicache-client`, `oxicache-cli`) can run
//! servers in-process. Not a public API: it is not published, and nothing
//! here is kept stable for outside users. To embed the cache in an
//! application, depend on `oxicache-core`.
//!
//! Linux only: connections are served on io_uring event loops, one thread
//! per CPU. Only the invalidation log ([`log`]) has an async runtime, on a thread
//! of its own.

pub mod error;
mod h1;
pub mod hot;
pub mod http;
pub mod log;
pub mod metrics;
pub mod size;
pub mod tcp;
pub mod tls;
mod uring;
mod worker;

pub use error::{Error, Result};
pub use metrics::Metrics;
pub use oxicache_core::{Cache, Stats};
pub use tcp::{ConnLimit, DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_CONNECTIONS, Options, Running, Server};
#[cfg(feature = "bench")]
#[doc(hidden)]
pub use worker::fed::Fed;
