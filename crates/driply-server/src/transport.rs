//! gRPC plumbing: TLS listeners and dialers, and OpenRaft's network over gRPC.
//!
//! TLS is done here with tokio-rustls, not by tonic, so that this crate decides the
//! protocol versions (TLS 1.3 only) and the client-certificate rules (`crate::tls`);
//! tonic only sees already-encrypted streams.
//!
//! Node to node: each Raft RPC is one gRPC call on the cluster listener, carrying
//! OpenRaft's own message in the log's binary format ([`crate::codec`], `proto/raft.proto`). A snapshot is streamed in
//! 1 MiB chunks, written to the receiver's disk, synced, checked against the hash at the
//! end of the file, and only then installed. The receiver refuses any request whose
//! claimed sender does not match the sender's client certificate, and any append or
//! vote whose leader or candidate is not that sender.

use crate::proto::cluster::raft_client::RaftClient;
use crate::proto::cluster::raft_server::Raft as RaftRpc;
use crate::proto::cluster::{RaftMessage, SnapshotChunk};
use crate::{tls, DriplyRaft, GroupStateMachine, SnapshotFile, TypeConfig};
use hyper_util::rt::TokioIo;
use openraft::alias::{SnapshotOf, VoteOf};
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{AppendEntriesRequest, AppendError, AppendResult, SnapshotResponse, VoteRequest, VoteResponse};
use openraft::OptionalSend;
use rustls::pki_types::ServerName;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::io::{self, Read as _, Write as _};
use std::net::{IpAddr, Ipv6Addr, SocketAddr};
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::{TcpListener, TcpStream};
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::StreamExt as _;
use tonic::transport::server::{Connected, Router, TcpConnectInfo, TlsConnectInfo};
use tonic::transport::{Channel, Endpoint};
use tonic::{Request, Response, Status, Streaming};

/// Largest gRPC message accepted or sent on any listener.
pub const MAX_MESSAGE_BYTES: usize = 8 * 1024 * 1024;
/// Largest log entry, encoded: a command bigger than this is refused when it is proposed,
/// so that every entry fits in one AppendEntries message with room to spare.
pub const MAX_ENTRY_BYTES: usize = 6 * 1024 * 1024;
/// What one AppendEntries may carry (its entries, encoded). Below MAX_MESSAGE_BYTES for
/// the request's own fields and the message framing.
const APPEND_BUDGET: usize = MAX_MESSAGE_BYTES - 512 * 1024;
/// Snapshot stream chunk size.
const CHUNK: usize = 1024 * 1024;
/// Largest snapshot a node accepts from a peer. PILOT VALUE; S2 sets it from measured data.
pub const MAX_SNAPSHOT_BYTES: u64 = 16 * 1024 * 1024 * 1024;
/// A TLS handshake that takes longer than this is dropped.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);
/// Connections (handshakes included) one listener keeps open from one source: an IPv4
/// address, or an IPv6 /64. Past this a new one is closed at once. PILOT VALUE.
pub const MAX_CONNECTIONS_PER_SOURCE: usize = 64;
/// Connections one listener keeps open in all. PILOT VALUE.
pub const MAX_CONNECTIONS: usize = 4096;

/// The source a connection is counted under: IPv6 addresses per /64, since one host
/// commonly holds a whole /64.
fn source_of(ip: IpAddr) -> IpAddr {
    match ip.to_canonical() {
        IpAddr::V6(v6) => {
            let s = v6.segments();
            IpAddr::V6(Ipv6Addr::new(s[0], s[1], s[2], s[3], 0, 0, 0, 0))
        }
        v4 => v4,
    }
}

/// Open connections of one listener, per source and in all.
#[derive(Default)]
struct Connections {
    open: Mutex<HashMap<IpAddr, usize>>,
}

/// One open connection: its slot is given back when it is dropped.
struct Slot {
    connections: Arc<Connections>,
    source: IpAddr,
}

impl Connections {
    fn take(self: &Arc<Self>, ip: IpAddr) -> Option<Slot> {
        let source = source_of(ip);
        let mut open = self.open.lock().unwrap_or_else(|p| p.into_inner());
        let total: usize = open.values().sum();
        let mine = open.get(&source).copied().unwrap_or(0);
        if total >= MAX_CONNECTIONS || mine >= MAX_CONNECTIONS_PER_SOURCE {
            return None;
        }
        open.insert(source, mine + 1);
        Some(Slot { connections: self.clone(), source })
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        let mut open = self.connections.open.lock().unwrap_or_else(|p| p.into_inner());
        if let Some(n) = open.get_mut(&self.source) {
            *n -= 1;
            if *n == 0 {
                open.remove(&self.source);
            }
        }
    }
}

/// A TLS stream that holds its connection's slot while it is open.
struct Counted {
    stream: tokio_rustls::server::TlsStream<TcpStream>,
    _slot: Slot,
}

impl Connected for Counted {
    type ConnectInfo = <tokio_rustls::server::TlsStream<TcpStream> as Connected>::ConnectInfo;
    fn connect_info(&self) -> Self::ConnectInfo {
        self.stream.connect_info()
    }
}

impl AsyncRead for Counted {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for Counted {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8]) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write(cx, buf)
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.get_mut().stream).poll_shutdown(cx)
    }
    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.get_mut().stream).poll_write_vectored(cx, bufs)
    }
    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }
}

/// Serve `router` on `listener`, TLS only, until `shutdown` completes.
pub async fn serve_tls(
    listener: TcpListener,
    tls: Arc<rustls::ServerConfig>,
    router: Router,
    shutdown: impl Future<Output = ()> + Send,
) -> Result<(), tonic::transport::Error> {
    let acceptor = tokio_rustls::TlsAcceptor::from(tls);
    let (tx, rx) = tokio::sync::mpsc::channel::<io::Result<Counted>>(64);
    let connections = Arc::new(Connections::default());
    let accept = tokio::spawn(async move {
        loop {
            let Ok((tcp, from)) = listener.accept().await else {
                // Out of file descriptors, say: wait a little rather than spin.
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            };
            // Over the source's or the listener's limit: closed before the handshake.
            let Some(slot) = connections.take(from.ip()) else { continue };
            let (acceptor, tx) = (acceptor.clone(), tx.clone());
            tokio::spawn(async move {
                // A failed or slow handshake (no certificate, wrong CA, TLS 1.2) is dropped here.
                if let Ok(Ok(stream)) = tokio::time::timeout(HANDSHAKE_TIMEOUT, acceptor.accept(tcp)).await {
                    let _ = tx.send(Ok(Counted { stream, _slot: slot })).await;
                }
            });
        }
    });
    let result = router.serve_with_incoming_shutdown(ReceiverStream::new(rx), shutdown).await;
    accept.abort();
    result
}

/// A lazily connected TLS channel to `addr`, which must present a certificate for `server_name`.
pub fn tls_channel(addr: SocketAddr, server_name: String, tls: Arc<rustls::ClientConfig>) -> Channel {
    let connector = tokio_rustls::TlsConnector::from(tls);
    Endpoint::from_shared(format!("http://{addr}"))
        .expect("a socket address is a valid URI")
        .connect_timeout(Duration::from_secs(5))
        .tcp_nodelay(true)
        .connect_with_connector_lazy(tower::service_fn(move |_uri: tonic::transport::Uri| {
            let (connector, name) = (connector.clone(), server_name.clone());
            async move {
                let tcp = TcpStream::connect(addr).await?;
                tcp.set_nodelay(true)?;
                let name = ServerName::try_from(name).map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
                let stream = connector.connect(name, tcp).await?;
                Ok::<_, io::Error>(TokioIo::new(stream))
            }
        }))
}

/// Peer certificates of the connection a request came in on.
pub fn peer_certs<T>(request: &Request<T>) -> Option<Arc<Vec<rustls::pki_types::CertificateDer<'static>>>> {
    request.extensions().get::<TlsConnectInfo<TcpConnectInfo>>().and_then(|i| i.peer_certs())
}

/// Remote address of the connection a request came in on.
pub fn peer_addr<T>(request: &Request<T>) -> Option<SocketAddr> {
    request.extensions().get::<TlsConnectInfo<TcpConnectInfo>>().and_then(|i| i.get_ref().remote_addr())
}

// ---------------------------------------------------------------------------
// OpenRaft's network over gRPC (the dialing side)
// ---------------------------------------------------------------------------

/// Where each node's cluster listener is, and how to reach it. Starts from the
/// configured members; a node added later is reached at the address its membership
/// entry carries (`BasicNode::addr`), which OpenRaft hands to [`RaftNetworkFactory::new_client`].
#[derive(Clone)]
pub struct GrpcNetwork {
    me: u64,
    peers: Arc<std::sync::RwLock<BTreeMap<u64, SocketAddr>>>,
    tls: Arc<rustls::ClientConfig>,
}

impl GrpcNetwork {
    /// `tls` must present this node's certificate (mutual TLS).
    pub fn new(me: u64, peers: BTreeMap<u64, SocketAddr>, tls: Arc<rustls::ClientConfig>) -> GrpcNetwork {
        GrpcNetwork { me, peers: Arc::new(std::sync::RwLock::new(peers)), tls }
    }

    /// Remember where node `id` listens (from a membership entry or an operator call).
    pub fn learn(&self, id: u64, addr: SocketAddr) {
        self.peers.write().unwrap_or_else(|p| p.into_inner()).insert(id, addr);
    }

    /// Where node `id` listens, if known.
    pub fn address(&self, id: u64) -> Option<SocketAddr> {
        self.peers.read().unwrap_or_else(|p| p.into_inner()).get(&id).copied()
    }

    /// A client for node `id`'s cluster listener.
    pub fn client(&self, id: u64) -> Option<RaftClient<Channel>> {
        let addr = self.address(id)?;
        let channel = tls_channel(addr, tls::node_name(id), self.tls.clone());
        Some(
            RaftClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
        )
    }
}

pub struct GrpcConnection {
    me: u64,
    target: u64,
    client: Option<RaftClient<Channel>>,
}

/// The longest prefix of `rpc`'s entries whose encoding fits [`APPEND_BUDGET`], at least
/// one entry. The leader's commit index sent with it is capped at the last entry sent.
pub(crate) fn fit_append(mut rpc: AppendEntriesRequest<TypeConfig>) -> AppendEntriesRequest<TypeConfig> {
    let mut used = 0usize;
    let mut keep = 0usize;
    for entry in &rpc.entries {
        // An upper bound, not the encoding: encoding every entry twice would hold up
        // this task (and the heartbeats beside it) on large batches.
        let size = match &entry.payload {
            openraft::EntryPayload::Normal(cmd) => cmd.logged_bytes_bound().saturating_add(256),
            _ => 64 * 1024,
        };
        if keep > 0 && used.saturating_add(size) > APPEND_BUDGET {
            break;
        }
        used = used.saturating_add(size);
        keep += 1;
    }
    if keep < rpc.entries.len() {
        rpc.entries.truncate(keep);
        let last = rpc.entries.last().map(|e| e.log_id);
        if rpc.leader_commit > last {
            rpc.leader_commit = last;
        }
    }
    rpc
}

/// The wire form of OpenRaft's `AppendResult`, which deliberately has no serde: the
/// transport owns its encoding. The conflict hint is not carried (OpenRaft then probes
/// back one entry at a time, as its docs describe for transports without hints).
#[derive(serde::Serialize, serde::Deserialize)]
enum WireAppend {
    Ok(Option<crate::LogId>),
    Conflict(crate::LogId),
    HigherVote(VoteOf<TypeConfig>),
}

impl From<AppendResult<TypeConfig>> for WireAppend {
    fn from(r: AppendResult<TypeConfig>) -> WireAppend {
        match r {
            Ok(id) => WireAppend::Ok(id),
            Err(AppendError::Conflict { log_id, hint: _ }) => WireAppend::Conflict(log_id),
            Err(AppendError::HigherVote(v)) => WireAppend::HigherVote(v),
        }
    }
}

impl From<WireAppend> for AppendResult<TypeConfig> {
    fn from(w: WireAppend) -> AppendResult<TypeConfig> {
        match w {
            WireAppend::Ok(id) => Ok(id),
            WireAppend::Conflict(log_id) => Err(AppendError::Conflict { log_id, hint: None }),
            WireAppend::HigherVote(v) => Err(AppendError::HigherVote(v)),
        }
    }
}

fn unreachable(e: impl std::fmt::Display) -> Unreachable<TypeConfig> {
    Unreachable::from_string(e.to_string())
}

impl RaftNetworkFactory<TypeConfig> for GrpcNetwork {
    type Network = GrpcConnection;

    async fn new_client(&mut self, target: u64, node: &openraft::BasicNode) -> GrpcConnection {
        // The certificate check (it must name `node-<target>`) is what authenticates the
        // peer; the address only says where to dial.
        if let Ok(addr) = node.addr.parse() {
            self.learn(target, addr);
        }
        GrpcConnection { me: self.me, target, client: self.client(target) }
    }
}

impl GrpcConnection {
    fn client(&self) -> Result<RaftClient<Channel>, Unreachable<TypeConfig>> {
        self.client.clone().ok_or_else(|| unreachable(format!("node {} has no known address", self.target)))
    }

    async fn call<Req: serde::Serialize, Resp: serde::de::DeserializeOwned, F, Fut>(
        &self,
        req: &Req,
        option: &RPCOption,
        f: F,
    ) -> Result<Resp, RPCError<TypeConfig>>
    where
        F: FnOnce(RaftClient<Channel>, Request<RaftMessage>) -> Fut,
        Fut: Future<Output = Result<Response<RaftMessage>, Status>>,
    {
        let json = crate::codec::encode(req).map_err(|e| RPCError::Unreachable(unreachable(e)))?;
        self.call_json(json, option, f).await
    }

    /// [`GrpcConnection::call`] with the request already encoded.
    async fn call_json<Resp, F, Fut>(
        &self,
        json: Vec<u8>,
        option: &RPCOption,
        f: F,
    ) -> Result<Resp, RPCError<TypeConfig>>
    where
        Resp: serde::de::DeserializeOwned,
        F: FnOnce(RaftClient<Channel>, Request<RaftMessage>) -> Fut,
        Fut: Future<Output = Result<Response<RaftMessage>, Status>>,
    {
        let mut request = Request::new(RaftMessage { from: self.me, json });
        request.set_timeout(option.hard_ttl());
        let response = tokio::time::timeout(option.hard_ttl(), f(self.client()?, request))
            .await
            .map_err(|_| RPCError::Unreachable(unreachable("timed out")))?
            .map_err(|s| RPCError::Unreachable(unreachable(format!("{}: {}", s.code(), s.message()))))?;
        crate::codec::decode(&response.into_inner().json).map_err(|e| RPCError::Unreachable(unreachable(e)))
    }
}

impl RaftNetworkV2<TypeConfig> for GrpcConnection {
    type SnapshotData = SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<AppendResult<TypeConfig>, RPCError<TypeConfig>> {
        // A lagging follower is sent many entries at once. Send only as many as fit in
        // one message: the follower then answers with the last entry it took, and
        // OpenRaft sends the rest next (a partial acknowledgement).
        let rpc = fit_append(rpc);
        // Encoding megabytes of entries takes a while: off the async threads, so this
        // node's heartbeats to its other followers are not held up behind it.
        let json = if rpc.entries.is_empty() {
            crate::codec::encode(&rpc)
        } else {
            tokio::task::spawn_blocking(move || crate::codec::encode(&rpc))
                .await
                .map_err(|e| RPCError::Unreachable(unreachable(e)))?
        }
        .map_err(|e| RPCError::Unreachable(unreachable(e)))?;
        let wire: WireAppend =
            self.call_json(json, &option, |mut c, r| async move { c.append_entries(r).await }).await?;
        Ok(wire.into())
    }

    async fn vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(&rpc, &option, |mut c, r| async move { c.vote(r).await }).await
    }

    async fn pre_vote(
        &mut self,
        rpc: VoteRequest<TypeConfig>,
        option: RPCOption,
    ) -> Result<VoteResponse<TypeConfig>, RPCError<TypeConfig>> {
        self.call(&rpc, &option, |mut c, r| async move { c.pre_vote(r).await }).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<TypeConfig>,
        snapshot: SnapshotOf<TypeConfig, SnapshotFile>,
        cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<TypeConfig>, StreamingError<TypeConfig>> {
        let mut client = self.client()?;
        let head = crate::codec::encode(&(vote, snapshot.meta.clone()))
            .map_err(|e| StreamingError::Unreachable(unreachable(e)))?;
        let (tx, rx) = tokio::sync::mpsc::channel::<SnapshotChunk>(4);
        let path = snapshot.snapshot.path.clone();
        let me = self.me;
        // Read the file on a blocking thread and feed the stream, one chunk at a time.
        let reader = tokio::task::spawn_blocking(move || -> io::Result<()> {
            let mut file = std::fs::File::open(&path)?;
            let mut first = Some(head);
            loop {
                let mut buf = vec![0u8; CHUNK];
                let n = file.read(&mut buf)?;
                buf.truncate(n);
                let chunk = SnapshotChunk { from: me, head: first.take().unwrap_or_default(), data: buf };
                if tx.blocking_send(chunk).is_err() {
                    return Ok(());
                }
                if n == 0 {
                    return Ok(());
                }
            }
        });
        let call = client.install_snapshot(ReceiverStream::new(rx));
        let response = tokio::select! {
            r = call => r,
            closed = cancel => {
                reader.abort();
                return Err(StreamingError::Closed(closed));
            }
        };
        let _ = reader.await;
        let response =
            response.map_err(|s| StreamingError::Unreachable(unreachable(format!("{}: {}", s.code(), s.message()))))?;
        crate::codec::decode(&response.into_inner().json).map_err(|e| StreamingError::Unreachable(unreachable(e)))
    }
}

// ---------------------------------------------------------------------------
// The receiving side
// ---------------------------------------------------------------------------

/// Something that can put an audit anchor from another node into the replicated chain.
pub trait AnchorSink: Send + Sync + 'static {
    fn propose_anchor(
        &self,
        node: u64,
        seq: u64,
        hash: String,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<(), Status>> + Send + '_>>;
}

/// The cluster listener's service.
pub struct RaftService {
    me: u64,
    raft: DriplyRaft,
    sm: GroupStateMachine,
    members: Arc<BTreeMap<u64, SocketAddr>>,
    anchors: Arc<dyn AnchorSink>,
    transfers: std::sync::atomic::AtomicU64,
}

impl RaftService {
    pub fn new(
        me: u64,
        raft: DriplyRaft,
        sm: GroupStateMachine,
        members: BTreeMap<u64, SocketAddr>,
        anchors: Arc<dyn AnchorSink>,
    ) -> RaftService {
        RaftService { me, raft, sm, members: Arc::new(members), anchors, transfers: Default::default() }
    }

    /// Whether `id` may talk to this node: a voter or learner of the current membership.
    /// Before this node has any membership (a node being added, before the leader's
    /// first append reaches it), the configured members.
    fn is_member(&self, id: u64) -> bool {
        use openraft::async_runtime::watch::WatchReceiver as _;
        let metrics = self.raft.metrics().borrow_watched().clone();
        let membership = metrics.membership_config.membership();
        let mut nodes = membership.nodes().map(|(nid, _)| *nid).peekable();
        if nodes.peek().is_none() {
            return self.members.contains_key(&id);
        }
        nodes.any(|nid| nid == id)
    }

    /// The request must come from a cluster member other than this node, over a
    /// connection whose client certificate names that member.
    fn check_sender<T>(&self, request: &Request<T>, from: u64) -> Result<(), Status> {
        self.check_certs(peer_certs(request), from)
    }

    fn check_certs(
        &self,
        certs: Option<Arc<Vec<rustls::pki_types::CertificateDer<'static>>>>,
        from: u64,
    ) -> Result<(), Status> {
        if from == self.me || !self.is_member(from) {
            return Err(Status::permission_denied("unauthorized: not a peer of this node"));
        }
        let certs = certs.ok_or_else(|| Status::permission_denied("unauthorized: no client certificate"))?;
        match certs.first() {
            Some(cert) if tls::cert_names_node(cert, from) => Ok(()),
            _ => Err(Status::permission_denied("unauthorized: the client certificate does not name the sending node")),
        }
    }
}

fn decode<T: serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, Status> {
    crate::codec::decode(bytes).map_err(|_| Status::invalid_argument("invalid_input: undecodable Raft message"))
}

fn encode<T: serde::Serialize>(me: u64, value: &T) -> Result<Response<RaftMessage>, Status> {
    let json = crate::codec::encode(value).map_err(|_| Status::internal("io: cannot encode"))?;
    Ok(Response::new(RaftMessage { from: me, json }))
}

fn fatal(e: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("unavailable: {e}"))
}

#[tonic::async_trait]
impl RaftRpc for RaftService {
    async fn append_entries(&self, request: Request<RaftMessage>) -> Result<Response<RaftMessage>, Status> {
        let from = request.get_ref().from;
        self.check_sender(&request, from)?;
        let json = request.into_inner().json;
        // Like encoding on the sender: a large batch is decoded off the async threads.
        let rpc: AppendEntriesRequest<TypeConfig> = if json.len() > 64 * 1024 {
            tokio::task::spawn_blocking(move || decode(&json)).await.map_err(fatal)??
        } else {
            decode(&json)?
        };
        if rpc.vote.leader_id.node_id != from {
            return Err(Status::permission_denied("unauthorized: append from a node that is not its leader"));
        }
        let result = self.raft.append_entries(rpc).await.map_err(fatal)?;
        encode(self.me, &WireAppend::from(result))
    }

    async fn vote(&self, request: Request<RaftMessage>) -> Result<Response<RaftMessage>, Status> {
        let from = request.get_ref().from;
        self.check_sender(&request, from)?;
        let rpc: VoteRequest<TypeConfig> = decode(&request.get_ref().json)?;
        if rpc.vote.leader_id.node_id != from {
            return Err(Status::permission_denied("unauthorized: vote request for another candidate"));
        }
        let result = self.raft.vote(rpc).await.map_err(fatal)?;
        encode(self.me, &result)
    }

    async fn pre_vote(&self, request: Request<RaftMessage>) -> Result<Response<RaftMessage>, Status> {
        let from = request.get_ref().from;
        self.check_sender(&request, from)?;
        let rpc: VoteRequest<TypeConfig> = decode(&request.get_ref().json)?;
        if rpc.vote.leader_id.node_id != from {
            return Err(Status::permission_denied("unauthorized: vote request for another candidate"));
        }
        let result = self.raft.pre_vote(rpc).await.map_err(fatal)?;
        encode(self.me, &result)
    }

    async fn install_snapshot(
        &self,
        request: Request<Streaming<SnapshotChunk>>,
    ) -> Result<Response<RaftMessage>, Status> {
        // Read the first chunk to learn the claimed sender, and check it against the
        // connection's certificate before writing anything.
        let certs = peer_certs(&request);
        let mut stream = request.into_inner();
        let first =
            stream.next().await.ok_or_else(|| Status::invalid_argument("invalid_input: empty snapshot stream"))??;
        let from = first.from;
        self.check_certs(certs, from)?;
        let (vote, meta): (VoteOf<TypeConfig>, openraft::alias::SnapshotMetaOf<TypeConfig>) = decode(&first.head)?;
        if vote.leader_id.node_id != from {
            return Err(Status::permission_denied("unauthorized: snapshot from a node that is not its leader"));
        }
        let n = self.transfers.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let path = self.sm.incoming_snapshot_path(&format!("{from}-{n}"));
        let vfs = self.sm.vfs();
        let mut out = vfs.create(&path).map_err(fatal)?;
        let mut written = 0u64;
        let mut chunk = Some(first);
        let result: Result<(), Status> = async {
            loop {
                let c = match chunk.take() {
                    Some(c) => c,
                    None => match stream.next().await {
                        Some(c) => c?,
                        None => break,
                    },
                };
                if c.from != from {
                    return Err(Status::permission_denied("unauthorized: sender changed inside a snapshot"));
                }
                if c.data.is_empty() {
                    break;
                }
                written += c.data.len() as u64;
                if written > MAX_SNAPSHOT_BYTES {
                    return Err(Status::resource_exhausted("quota_exhausted: snapshot is too large"));
                }
                out.write_all(&c.data).map_err(fatal)?;
            }
            // The bytes must be durable before the install makes this file the node's state.
            out.sync_all().map_err(fatal)
        }
        .await;
        drop(out);
        if let Err(e) = result {
            let _ = vfs.remove_file(&path);
            return Err(e);
        }
        let snapshot = SnapshotOf::<TypeConfig, SnapshotFile> { meta, snapshot: SnapshotFile { path: path.clone() } };
        match self.raft.install_full_snapshot(vote, snapshot).await {
            Ok(resp) => encode(self.me, &resp),
            Err(e) => {
                let _ = vfs.remove_file(&path);
                Err(fatal(e))
            }
        }
    }

    async fn propose_anchor(&self, request: Request<RaftMessage>) -> Result<Response<RaftMessage>, Status> {
        let from = request.get_ref().from;
        self.check_sender(&request, from)?;
        let (node, seq, hash): (u64, u64, String) = decode(&request.get_ref().json)?;
        if node != from {
            return Err(Status::permission_denied("unauthorized: a node may only anchor its own chain"));
        }
        self.anchors.propose_anchor(node, seq, hash).await?;
        encode(self.me, &true)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Command, Op};
    use openraft::EntryPayload;

    #[test]
    fn connections_are_limited_per_source_and_in_all() {
        let c = Arc::new(Connections::default());
        let one: IpAddr = "10.0.0.1".parse().unwrap();
        let mut held: Vec<Slot> = (0..MAX_CONNECTIONS_PER_SOURCE).map(|_| c.take(one).unwrap()).collect();
        assert!(c.take(one).is_none(), "one source is capped");
        assert!(c.take("10.0.0.2".parse().unwrap()).is_some(), "another source is not");
        held.pop();
        assert!(c.take(one).is_some(), "a closed connection gives its slot back");
        drop(held);
        // An IPv6 /64 is one source; an IPv4-mapped address is its IPv4 address.
        let v6 = |i: u16| IpAddr::V6(Ipv6Addr::new(0x2001, 0xdb8, 0, 1, 0, 0, 0, i));
        let held: Vec<Slot> = (0..MAX_CONNECTIONS_PER_SOURCE as u16).map(|i| c.take(v6(i)).unwrap()).collect();
        assert!(c.take(v6(999)).is_none());
        assert_eq!(source_of("::ffff:10.0.0.1".parse().unwrap()), one);
        drop(held);
        // The listener's cap counts every source.
        let held: Vec<Slot> = (0..MAX_CONNECTIONS)
            .map(|i| c.take(IpAddr::V4(std::net::Ipv4Addr::from(0x0a01_0000 + i as u32))).unwrap())
            .collect();
        assert!(c.take("192.168.1.1".parse().unwrap()).is_none());
        drop(held);
        assert!(c.open.lock().unwrap().is_empty());
    }

    fn log_id(index: u64) -> crate::LogId {
        serde_json::from_str(&format!(r#"{{"leader_id":{{"term":1,"node_id":1}},"index":{index}}}"#)).unwrap()
    }

    /// An entry whose command holds `bytes` bytes of value.
    fn entry(index: u64, bytes: usize) -> openraft::alias::EntryOf<TypeConfig> {
        let op = Op::Put { collection: "c".into(), id: format!("{index}"), value: vec![7; bytes] };
        openraft::impls::Entry {
            log_id: log_id(index),
            payload: EntryPayload::Normal(Command::batch(1, format!("cmd-{index}"), 1, vec![op])),
        }
    }

    fn request(entries: Vec<openraft::alias::EntryOf<TypeConfig>>, commit: u64) -> AppendEntriesRequest<TypeConfig> {
        AppendEntriesRequest {
            vote: openraft::impls::Vote::new_committed(1, 1),
            prev_log_id: Some(log_id(0)),
            entries,
            leader_commit: Some(log_id(commit)),
        }
    }

    #[test]
    fn a_batch_too_big_for_one_message_is_cut_to_what_fits() {
        // 30 entries of 1 MB of value: about 30 MB as logged, far over one message.
        let rpc = fit_append(request((1..=30).map(|i| entry(i, 1024 * 1024)).collect(), 30));
        let kept = rpc.entries.len();
        assert!((1..30).contains(&kept), "kept {kept}");
        let bound: usize = rpc
            .entries
            .iter()
            .map(|e| match &e.payload {
                EntryPayload::Normal(c) => c.logged_bytes_bound(),
                _ => 0,
            })
            .sum();
        assert!(bound <= APPEND_BUDGET, "{bound}");
        // Every entry sent is encoded within the bound, and the whole fits a message.
        assert!(crate::codec::encode(&rpc).unwrap().len() < MAX_MESSAGE_BYTES);
        // The follower is not told to commit beyond what it was sent.
        assert_eq!(rpc.leader_commit, Some(log_id(kept as u64)));

        // A batch that fits is sent whole, its commit index unchanged.
        let small = fit_append(request((1..=30).map(|i| entry(i, 1024)).collect(), 25));
        assert_eq!((small.entries.len(), small.leader_commit), (30, Some(log_id(25))));
        // One entry is always sent, even alone over the budget (propose refuses such).
        let one = fit_append(request(vec![entry(1, 9 * 1024 * 1024)], 1));
        assert_eq!(one.entries.len(), 1);
    }

    #[test]
    fn the_size_bound_is_never_below_the_encoding() {
        let cmd = Command::batch(
            1,
            "c-1",
            1,
            vec![
                Op::Put { collection: "docs".into(), id: "é\"x".into(), value: vec![255; 5000] },
                Op::Remember {
                    memory_id: "m".into(),
                    owner: "a".into(),
                    scope: "s".into(),
                    kind: "semantic".into(),
                    content: "line\nbreak \u{1}".into(),
                    model: "m".into(),
                    embedding: vec![-1.234_567_9e-12; 64],
                    source_refs: vec!["r".into()],
                    confidence: 0.5,
                    expires_at_ms: u64::MAX,
                },
            ],
        );
        assert!(cmd.logged_bytes_bound() >= crate::codec::encode(&cmd).unwrap().len());
    }
}
