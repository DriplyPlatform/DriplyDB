//! Starting and stopping one server node.
//!
//! A node has three listeners (design, section 10):
//!
//! | Listener | Serves | Protection |
//! |---|---|---|
//! | public  | `driply.v1.Driply` (client API) only | TLS 1.3 + API token |
//! | cluster | `driply.cluster.v1.Raft` (node to node) only | mutual TLS under the cluster CA |
//! | private | `driply.v1.Admin` (operator calls, metrics) only | TLS 1.3 + operator token |
//!
//! Each listener serves only its own service, so an operator call or a metrics request on
//! the public listener gets "unimplemented", as if the call did not exist.
//!
//! Before it binds anything, [`check_listener_split`] refuses a private address that is
//! a wildcard (`0.0.0.0`, `::`) or the public address. The server cannot know whether an
//! address is really private on the operator's network; it refuses what is certainly wrong.
//!
//! Startup also refuses a server key file that anyone but its owner can read, and a data
//! directory without the pilot acknowledgement (decision N5): every S1 build is an
//! unsupported pilot, writes a marker into its data directory, and says so at start and
//! in `Info`.

use crate::audit::NodeAudit;
use crate::auth::ServerKey;
use crate::proto::cluster::raft_server::RaftServer;
use crate::proto::driply::admin_server::AdminServer;
use crate::proto::driply::driply_server::DriplyServer;
use crate::service::{AdminService, ClientService, Limits, NodeCore, BUILD};
use crate::tls::{self, TlsMaterial};
use crate::transport::{serve_tls, GrpcNetwork, RaftService, MAX_MESSAGE_BYTES};
use crate::vfs::{OsFs, Vfs};
use crate::{DriplyRaft, GroupStateMachine, RedbLogStore, Role};
use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio::sync::watch;
use tokio::task::JoinHandle;
use tonic::transport::Server;

/// Name of the pilot marker file in a data directory.
pub const PILOT_MARKER: &str = "PILOT-BUILD-UNSUPPORTED";

/// Everything one node needs to start.
pub struct NodeConfig {
    /// This node's ID in the cluster (1, 2, 3, ...).
    pub id: u64,
    /// Where this node keeps its log, its state and its audit chain.
    pub data_dir: PathBuf,
    /// The cluster's server key (32 bytes, owner-only). Token hashes are derived from it.
    pub key_file: PathBuf,
    /// Cluster listener address of every member, this node included.
    pub members: BTreeMap<u64, SocketAddr>,
    /// This node's cluster certificate (naming `node-<id>.driply-cluster`), its key, and
    /// the cluster CA.
    pub cluster_tls: TlsMaterial,
    /// The certificate the public and private listeners present to clients.
    pub api_tls: TlsMaterial,
    /// OpenRaft timing and snapshot settings.
    pub raft: openraft::Config,
    pub limits: Limits,
    /// How often this node hands the head of its audit chain to the replicated chain.
    pub anchor_every: Duration,
    /// Where `Admin.Backup` writes backup files. `None`: backups are refused. The
    /// operator call names only a file name inside this directory, never a path.
    pub backup_dir: Option<PathBuf>,
    /// Must be true: the operator acknowledges that a pilot build's data may not be
    /// readable by any later version (decision N5).
    pub accept_pilot_data_loss: bool,
}

/// How often a node catches its warm search indexes up.
const SEARCH_WARM_EVERY: Duration = Duration::from_secs(1);

/// The three listeners, bound by the caller (so tests can bind port 0 and learn the port).
pub struct Listeners {
    pub public: TcpListener,
    pub cluster: TcpListener,
    pub private: TcpListener,
}

/// Refuse a private listener address that is certainly not private.
pub fn check_listener_split(public: SocketAddr, private: SocketAddr) -> Result<(), String> {
    if private.ip().is_unspecified() {
        return Err(format!(
            "the private listener must not bind a wildcard address ({private}); give the private interface's own address"
        ));
    }
    if private.ip() == public.ip() && !private.ip().is_loopback() {
        return Err(format!("the private listener must not share the public listener's address ({})", public.ip()));
    }
    if private == public {
        return Err(format!("the private and public listeners are the same address ({public})"));
    }
    if public.ip().is_unspecified() && !is_loopback(private.ip()) {
        // A public wildcard covers every interface, the private one included.
        return Err(format!(
            "the public listener binds every interface ({public}), so the private listener can only be on loopback"
        ));
    }
    Ok(())
}

fn is_loopback(ip: IpAddr) -> bool {
    ip.is_loopback()
}

/// Write the pilot marker, or refuse to start.
fn mark_pilot(vfs: &dyn Vfs, dir: &Path, accepted: bool) -> io::Result<()> {
    if !accepted {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "this is an unsupported pilot build: its data may not be readable by later versions. \
             Set accept_pilot_data_loss to start it.",
        ));
    }
    vfs.create_dir_all(dir)?;
    let marker = dir.join(PILOT_MARKER);
    if !vfs.exists(&marker) {
        let mut w = vfs.create(&marker)?;
        io::Write::write_all(&mut w, BUILD.as_bytes())?;
        w.sync_all()?;
        vfs.sync_dir(dir)?;
    }
    Ok(())
}

/// A running node.
pub struct Node {
    pub core: Arc<NodeCore>,
    pub public_addr: SocketAddr,
    pub cluster_addr: SocketAddr,
    pub private_addr: SocketAddr,
    stop: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl Node {
    /// Open storage, start Raft and serve the three listeners.
    pub async fn start(config: NodeConfig, listeners: Listeners) -> io::Result<Node> {
        let public_addr = listeners.public.local_addr()?;
        let cluster_addr = listeners.cluster.local_addr()?;
        let private_addr = listeners.private.local_addr()?;
        check_listener_split(public_addr, private_addr).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
        if !config.members.contains_key(&config.id) {
            return Err(io::Error::new(io::ErrorKind::InvalidInput, "this node is not in the member list"));
        }
        let key = ServerKey::load(&config.key_file)?;
        let vfs: Arc<dyn Vfs> = Arc::new(OsFs);
        mark_pilot(vfs.as_ref(), &config.data_dir, config.accept_pilot_data_loss)?;
        eprintln!("node {}: {BUILD}", config.id);

        // Every file of the node is encrypted with keys derived from the server key file.
        let at_rest = key.at_rest();
        let log = RedbLogStore::open_on(vfs.as_ref(), &config.data_dir.join("raft.redb"), &at_rest)?;
        let sm = GroupStateMachine::open_on(vfs.clone(), &config.data_dir.join("state"), at_rest)?;
        let audit = NodeAudit::open(vfs.as_ref(), config.id, &config.data_dir.join("audit").join("node.drip"))?;
        if let Some(dir) = &config.backup_dir {
            vfs.create_dir_all(dir)?;
        }

        let peer_client = tls::client_config(&config.cluster_tls, true)?;
        let network = GrpcNetwork::new(config.id, config.members.clone(), peer_client);
        let raft_config = Arc::new(config.raft.validate().map_err(crate::io_err)?);
        let raft =
            DriplyRaft::new(config.id, raft_config, network.clone(), log, sm.clone()).await.map_err(crate::io_err)?;

        let mut core = NodeCore::new(config.id, raft.clone(), sm.clone(), key, audit, config.limits, network);
        core.backup_dir = config.backup_dir.clone();
        let core = Arc::new(core);
        let (stop, stopped) = watch::channel(false);
        let shutdown = |mut rx: watch::Receiver<bool>| async move {
            let _ = rx.wait_for(|s| *s).await;
        };
        let mut tasks = Vec::new();

        // Public: the client API only.
        let public = Server::builder().add_service(
            DriplyServer::new(ClientService(core.clone()))
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
        );
        let public_tls = tls::server_config(&config.api_tls)?;
        let rx = stopped.clone();
        tasks.push(tokio::spawn(async move {
            let _ = serve_tls(listeners.public, public_tls, public, shutdown(rx)).await;
        }));

        // Cluster: Raft only, mutual TLS.
        let raft_service = RaftService::new(config.id, raft.clone(), sm, config.members.clone(), core.clone());
        let cluster = Server::builder().add_service(
            RaftServer::new(raft_service)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
        );
        let cluster_tls = tls::server_config_mutual(&config.cluster_tls)?;
        let rx = stopped.clone();
        tasks.push(tokio::spawn(async move {
            let _ = serve_tls(listeners.cluster, cluster_tls, cluster, shutdown(rx)).await;
        }));

        // Private: operator calls and metrics only.
        let private = Server::builder().add_service(AdminServer::new(AdminService(core.clone())));
        let private_tls = tls::server_config(&config.api_tls)?;
        let rx = stopped.clone();
        tasks.push(tokio::spawn(async move {
            let _ = serve_tls(listeners.private, private_tls, private, shutdown(rx)).await;
        }));

        // Anchor the node audit chain into the replicated chain now and then. Failures are
        // retried at the next tick; the per-node chain is complete either way.
        let anchor_core = core.clone();
        let mut rx = stopped.clone();
        let every = config.anchor_every;
        tasks.push(tokio::spawn(async move {
            let mut last = None;
            loop {
                tokio::select! {
                    _ = rx.wait_for(|s| *s) => break,
                    _ = tokio::time::sleep(every) => {}
                }
                let head = anchor_core.audit.head().ok().flatten();
                if head.is_some() && head != last && anchor_core.anchor_now().await.is_ok() {
                    last = head;
                }
            }
        }));

        // Keep the search indexes of every recorded kind built and caught up, on every
        // node, so a node that becomes leader answers its first search without building
        // an index from every record (crate::search). Runs at start, then every second.
        let warm_core = core.clone();
        let mut rx = stopped.clone();
        tasks.push(tokio::spawn(async move {
            loop {
                let c = warm_core.clone();
                let warming = tokio::task::spawn_blocking(move || c.warm_search());
                tokio::select! {
                    // A stop does not wait for a build in progress; it finishes on its own.
                    _ = rx.wait_for(|s| *s) => break,
                    _ = warming => {}
                }
                tokio::select! {
                    _ = rx.wait_for(|s| *s) => break,
                    _ = tokio::time::sleep(SEARCH_WARM_EVERY) => {}
                }
            }
        }));

        Ok(Node { core, public_addr, cluster_addr, private_addr, stop, tasks })
    }

    /// Form a new cluster from `members`. Call on one node, once, at first start. Each
    /// member's cluster address is recorded in the membership, so nodes added later
    /// learn where the others are.
    pub async fn initialize(&self, members: BTreeSet<u64>) -> io::Result<()> {
        let mut nodes = BTreeMap::new();
        for id in members {
            let addr = self.core.network.address(id).ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, format!("node {id} has no configured address"))
            })?;
            nodes.insert(id, openraft::BasicNode { addr: addr.to_string() });
        }
        self.core.raft.initialize(nodes).await.map_err(crate::io_err)
    }

    /// Issue the first operator token. Only the server process can do this (there is no
    /// call for it on any listener); the caller prints it once and never stores it.
    pub async fn bootstrap_operator_token(&self, expires_at_ms: u64) -> io::Result<String> {
        let t = self
            .core
            .issue_token_internal("bootstrap", crate::SYSTEM_WORKSPACE, Role::Operator, Vec::new(), expires_at_ms)
            .await
            .map_err(|s| io::Error::other(s.message().to_string()))?;
        Ok(t.token)
    }

    /// Stop serving and shut Raft down.
    pub async fn stop(self) -> io::Result<()> {
        let _ = self.stop.send(true);
        for t in self.tasks {
            let _ = t.await;
        }
        self.core.raft.shutdown().await.map_err(crate::io_err)
    }
}

#[cfg(test)]
mod tests {
    use super::check_listener_split;

    fn a(s: &str) -> std::net::SocketAddr {
        s.parse().unwrap()
    }

    #[test]
    fn the_private_listener_refuses_addresses_that_are_certainly_not_private() {
        assert!(check_listener_split(a("0.0.0.0:7000"), a("0.0.0.0:7002")).is_err());
        assert!(check_listener_split(a("10.0.0.5:7000"), a("[::]:7002")).is_err());
        assert!(check_listener_split(a("10.0.0.5:7000"), a("10.0.0.5:7002")).is_err());
        assert!(check_listener_split(a("0.0.0.0:7000"), a("10.0.0.6:7002")).is_err());
        assert!(check_listener_split(a("127.0.0.1:7000"), a("127.0.0.1:7000")).is_err());
        // Allowed: a separate interface, or loopback.
        assert!(check_listener_split(a("10.0.0.5:7000"), a("192.168.1.5:7002")).is_ok());
        assert!(check_listener_split(a("0.0.0.0:7000"), a("127.0.0.1:7002")).is_ok());
        assert!(check_listener_split(a("127.0.0.1:7000"), a("127.0.0.1:7002")).is_ok());
    }
}
