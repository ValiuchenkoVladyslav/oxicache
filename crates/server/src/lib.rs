//! The internals of the `oxicache-server` application, split out of the
//! binary so the workspace's tests (`oxicache-client`, `oxicache-cli`) can run
//! servers in-process. Not a public API: it is not published, and nothing
//! here is kept stable for outside users. To embed the cache in an
//! application, depend on `oxicache-core`.

pub mod error;
mod h1;
pub mod http;
pub mod metrics;
pub mod tcp;
pub mod tls;

pub use error::{Error, Result};
pub use http::HttpServer;
pub use metrics::Metrics;
pub use oxicache_core::{Cache, Stats};
pub use tcp::{ConnLimit, DEFAULT_IDLE_TIMEOUT, DEFAULT_MAX_CONNECTIONS, Options, Server, Workers};
