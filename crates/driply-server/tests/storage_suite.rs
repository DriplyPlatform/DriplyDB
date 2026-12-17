//! OpenRaft's own storage conformance suite, run against the redb log store and the
//! driply-core state machine. It checks the storage contracts OpenRaft relies on
//! (vote, append, truncate, purge, applied state, snapshot build and install); it does
//! not test Driply commands or crashes.

use driply_server::{GroupStateMachine, RedbLogStore, TypeConfig};
use openraft::testing::log::{StoreBuilder, Suite};
use openraft::type_config::TypeConfigExt;
use openraft::StorageError;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};

struct TempDir(PathBuf);

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct Builder {
    root: PathBuf,
    next: AtomicU64,
}

fn storage_error(e: std::io::Error) -> StorageError<TypeConfig> {
    StorageError::read(TypeConfig::err_from_error(&e))
}

impl StoreBuilder<TypeConfig, RedbLogStore, GroupStateMachine, TempDir> for Builder {
    async fn build(&self) -> Result<(TempDir, RedbLogStore, GroupStateMachine), StorageError<TypeConfig>> {
        let dir = self.root.join(format!("store-{}", self.next.fetch_add(1, Ordering::Relaxed)));
        std::fs::create_dir_all(&dir).map_err(storage_error)?;
        let keys = driply_server::at_rest::AtRest::from_master(&driply_server::inproc::TEST_MASTER_KEY);
        let log = RedbLogStore::open(dir.join("raft.redb"), &keys).map_err(storage_error)?;
        let state = GroupStateMachine::open(&dir, keys).map_err(storage_error)?;
        Ok((TempDir(dir), log, state))
    }
}

#[test]
fn the_redb_log_store_and_driply_state_machine_pass_openrafts_storage_suite() {
    let root = std::env::temp_dir().join(format!("driply-server-{}-suite", std::process::id()));
    let _ = std::fs::remove_dir_all(&root);
    let runtime = tokio::runtime::Builder::new_multi_thread().enable_all().build().unwrap();
    let result = runtime.block_on(Suite::test_all(Builder { root: root.clone(), next: AtomicU64::new(0) }));
    let _ = std::fs::remove_dir_all(&root);
    result.unwrap();
}
