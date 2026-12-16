//! Generated gRPC code (from `proto/`, by `build.rs`).

#![allow(clippy::all, clippy::pedantic, missing_docs)]

/// Client API (public listener) and operator API (private listener).
pub mod driply {
    tonic::include_proto!("driply.v1");
}

/// Node-to-node Raft transport (cluster listener).
pub mod cluster {
    tonic::include_proto!("driply.cluster.v1");
}
