//! The Python client (sdk/python/src/driply/server.py) builds its message types at run
//! time from a copy of the client API's descriptor set. This keeps that copy current.

use std::path::Path;

#[test]
fn the_python_client_carries_the_current_client_api() {
    let copy = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../sdk/python/src/driply/server_api.binpb");
    if std::env::var_os("DRIPLY_BLESS").is_some() {
        std::fs::write(&copy, driply_server::proto::CLIENT_DESCRIPTOR).unwrap();
    }
    let current = std::fs::read(&copy).unwrap_or_default();
    assert!(
        current == driply_server::proto::CLIENT_DESCRIPTOR,
        "proto/driply.proto changed: refresh the Python client's copy with DRIPLY_BLESS=1 cargo test -p driply-server --test client_api"
    );
}
