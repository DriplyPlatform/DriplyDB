//! An in-process "network" and node harness for the spike's tests.
//!
//! Nodes live in one process and call each other's Raft handle directly. A node that is
//! stopped or isolated is reported to OpenRaft as unreachable, as a dead TCP peer would
//! be. A snapshot is sent by copying its file into the receiver's own directory, so no
//! node ever opens another node's files.
//!
//! This does not test a real transport: no serialization of RPCs, no TLS, no timeouts,
//! no partial delivery.

use crate::at_rest::AtRest;
use crate::{DriplyRaft, GroupStateMachine, RedbLogStore, SnapshotFile, TypeConfig};

/// The server key the in-process harness derives its file keys from. Tests only.
pub const TEST_MASTER_KEY: [u8; 32] = [0x5a; 32];
use openraft::alias::{SnapshotOf, VoteOf};
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse};
use openraft::{Config, OptionalSend};
use std::collections::{BTreeSet, HashMap};
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

struct Peer {
    raft: DriplyRaft,
    incoming: PathBuf,
}

#[derive(Default)]
struct RouterInner {
    peers: HashMap<u64, Peer>,
    isolated: BTreeSet<u64>,
}

/// Who can talk to whom.
#[derive(Clone, Default)]
pub struct Router {
    inner: Arc<Mutex<RouterInner>>,
    transfers: Arc<AtomicU64>,
}

impl Router {
    pub fn new() -> Router {
        Router::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RouterInner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Cut a node off from every other node, in both directions.
    pub fn isolate(&self, id: u64) {
        self.lock().isolated.insert(id);
    }

    pub fn heal(&self, id: u64) {
        self.lock().isolated.remove(&id);
    }

    fn reach(&self, from: u64, to: u64) -> Result<(DriplyRaft, PathBuf), Unreachable<TypeConfig>> {
        let inner = self.lock();
        if inner.isolated.contains(&from) || inner.isolated.contains(&to) {
            return Err(Unreachable::from_string(format!("node {to} is partitioned from node {from}")));
        }
        match inner.peers.get(&to) {
            Some(peer) => Ok((peer.raft.clone(), peer.incoming.clone())),
            None => Err(Unreachable::from_string(format!("node {to} is not running"))),
        }
    }
}

/// One node's view of the router: it knows who is sending.
#[derive(Clone)]
pub struct NodeNetwork {
    router: Router,
    from: u64,
}

pub struct Connection {
    router: Router,
    from: u64,
    to: u64,
}

impl RaftNetworkFactory<TypeConfig> for NodeNetwork {
    type Network = Connection;

    async fn new_client(&mut self, target: u64, _node: &openraft::BasicNode) -> Connection {
        Connection { router: self.router.clone(), from: self.from, to: target }
    }
}

impl RaftNetworkV2<TypeConfig> for Connection {
    type SnapshotData = SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, _) = self.router.reach(self.from, self.to)?;
        raft.append_entries(rpc).await.map_err(|e| RPCError::Unreachable(Unreachable::from_string(e)))
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, _) = self.router.reach(self.from, self.to)?;
        raft.vote(rpc).await.map_err(|e| RPCError::Unreachable(Unreachable::from_string(e)))
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        _option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        let (raft, _) = self.router.reach(self.from, self.to)?;
        raft.pre_vote(rpc).await.map_err(|e| RPCError::Unreachable(Unreachable::from_string(e)))
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, SnapshotFile>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let (raft, incoming) = self.router.reach(self.from, self.to)?;
        // "Send" the file: the receiver gets its own copy under its own directory.
        let n = self.router.transfers.fetch_add(1, Ordering::Relaxed);
        let received = incoming.join(format!("incoming-{}-{n}.part", self.from));
        std::fs::copy(&snapshot.snapshot.path, &received)
            .and_then(|_| std::fs::OpenOptions::new().write(true).open(&received)?.sync_all())
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e)))?;
        let snapshot =
            SnapshotOf::<TypeConfig, SnapshotFile> { meta: snapshot.meta, snapshot: SnapshotFile { path: received } };
        raft.install_full_snapshot(vote, snapshot)
            .await
            .map_err(|e| StreamingError::Unreachable(Unreachable::from_string(e)))
    }
}

/// A running node: its Raft handle and a handle to its state machine for local reads.
pub struct Node {
    pub id: u64,
    pub raft: DriplyRaft,
    pub state: GroupStateMachine,
    pub log: RedbLogStore,
    router: Router,
}

impl Node {
    /// Start (or restart) node `id` on the files under `dir` and register it with the router.
    /// Files are encrypted with keys derived from [`TEST_MASTER_KEY`].
    pub async fn start(id: u64, dir: &Path, router: &Router, config: Arc<Config>) -> io::Result<Node> {
        Node::start_with(id, dir, router, config, AtRest::from_master(&TEST_MASTER_KEY)).await
    }

    /// Like [`Node::start`], with the given keys.
    pub async fn start_with(
        id: u64,
        dir: &Path,
        router: &Router,
        config: Arc<Config>,
        at_rest: AtRest,
    ) -> io::Result<Node> {
        std::fs::create_dir_all(dir)?;
        let log = RedbLogStore::open(dir.join("raft.redb"), &at_rest)?;
        let state = GroupStateMachine::open(dir, at_rest)?;
        let network = NodeNetwork { router: router.clone(), from: id };
        let raft = DriplyRaft::new(id, config, network, log.clone(), state.clone()).await.map_err(crate::io_err)?;
        // Received snapshots land beside the node's own, so the final rename stays on one volume.
        let peer = Peer { raft: raft.clone(), incoming: dir.join("snapshot") };
        router.lock().peers.insert(id, peer);
        Ok(Node { id, raft, state, log, router: router.clone() })
    }

    /// Stop the node and release its files. A stopped node is unreachable until restarted.
    pub async fn stop(self) -> io::Result<()> {
        self.router.lock().peers.remove(&self.id);
        self.raft.shutdown().await.map_err(crate::io_err)
    }
}
