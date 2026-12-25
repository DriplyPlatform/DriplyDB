//! Compiles `proto/*.proto` into Rust with protox (a protobuf compiler written in Rust),
//! so building needs no `protoc` on the machine. Also writes the client API's descriptor
//! set (`driply.proto` alone), which the Python client carries (see `proto::CLIENT_DESCRIPTOR`).

use prost::Message as _;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let files = ["proto/driply.proto", "proto/raft.proto"];
    for f in files {
        println!("cargo:rerun-if-changed={f}");
    }
    let fds = protox::compile(files, ["proto"])?;
    tonic_prost_build::configure().build_client(true).build_server(true).compile_fds(fds)?;
    let mut client = protox::compile(["proto/driply.proto"], ["proto"])?;
    for file in &mut client.file {
        file.source_code_info = None; // comments and positions: not needed to encode messages
    }
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("driply_client.binpb");
    std::fs::write(out, client.encode_to_vec())?;
    Ok(())
}
