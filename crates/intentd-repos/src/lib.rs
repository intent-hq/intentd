//! Central repository service (`intentd-repos`) for cloud tenants (A3d-R6).
//!
//! Serves an internal HTTP/2 mTLS API to `intentd-server` pods only (client
//! certificates must carry URI SAN `urn:intent:peer:server`; this service
//! presents `urn:intent:peer:repos`), plus a pod-local plain HTTP listener for
//! `/health`, `/ready`, and `/metrics`.
//!
//! Server-only: the desktop `intentd` binary never links this crate.

pub mod api;
pub mod backend;
pub mod config;
pub mod error;
pub mod health;
pub mod jobs;
pub mod limits;
pub mod metrics;
pub mod tls;
