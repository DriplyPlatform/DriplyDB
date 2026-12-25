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

/// The client API's protobuf descriptor set (`proto/driply.proto` alone, without source
/// comments), for clients that build their message types at run time. The Python client
/// carries a copy (`sdk/python/src/driply/server_api.binpb`); a test checks it is current.
pub const CLIENT_DESCRIPTOR: &[u8] = include_bytes!(concat!(env!("OUT_DIR"), "/driply_client.binpb"));
