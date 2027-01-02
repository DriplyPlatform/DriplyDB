//! A real three-node cluster over localhost: gRPC, TLS 1.3, mutual TLS between nodes,
//! API tokens, roles, the listener split and both audit chains.
//!
//! Each test generates a throwaway certificate authority, node certificates and a server
//! key in a temporary folder. Nothing here is a real key or certificate.
//!
//! What these tests do not show: behaviour under a real network failure (see
//! tests/simulation.rs for a simulated one), TLS 1.2 refusal (the rustls build has no
//! TLS 1.2 code at all, so a TLS 1.2 client cannot even be built here), or load.

use driply_core::Value;
use driply_server::auth::ServerKey;
use driply_server::node::{Listeners, Node, NodeConfig, PILOT_MARKER};
use driply_server::proto::cluster::raft_client::RaftClient;
use driply_server::proto::cluster::RaftMessage;
use driply_server::proto::driply as pb;
use driply_server::proto::driply::admin_client::AdminClient;
use driply_server::proto::driply::driply_client::DriplyClient;
use driply_server::service::Limits;
use driply_server::system::{verify_chain, AuditEntry};
use driply_server::tls::{self, TlsMaterial};
use driply_server::transport::tls_channel;
use openraft::async_runtime::watch::WatchReceiver as _;
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;
use tonic::transport::Channel;
use tonic::{Code, Request, Status};

const API_NAME: &str = "api.driply.test";
const WAIT: Duration = Duration::from_secs(20);

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

fn day_from_now() -> u64 {
    now_ms() + 24 * 60 * 60 * 1000
}

// ---------------------------------------------------------------------------
// Throwaway certificates
// ---------------------------------------------------------------------------

struct Ca {
    pem: String,
    issuer: Issuer<'static, KeyPair>,
}

impl Ca {
    fn new() -> Ca {
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params.distinguished_name.push(rcgen::DnType::CommonName, "driply test CA");
        let key = KeyPair::generate().unwrap();
        let pem = params.self_signed(&key).unwrap().pem();
        Ca { pem, issuer: Issuer::new(params, key) }
    }

    /// A certificate for `name`, usable as server and as client.
    fn issue(&self, name: &str) -> TlsMaterial {
        let mut params = CertificateParams::new(vec![name.to_string()]).unwrap();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
        let key = KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        TlsMaterial::from_pem(&self.pem, &cert.pem(), &key.serialize_pem()).unwrap()
    }

    fn certs(&self) -> TlsMaterial {
        // Only `ca` is used by callers of this.
        self.issue("unused.driply.test")
    }
}

// ---------------------------------------------------------------------------
// The cluster
// ---------------------------------------------------------------------------

struct Cluster {
    dir: PathBuf,
    ca: Ca,
    key_file: PathBuf,
    /// Cluster addresses of every node started so far.
    members: BTreeMap<u64, SocketAddr>,
    nodes: BTreeMap<u64, Node>,
    operator: String,
    limits: Limits,
}

fn raft_config() -> openraft::Config {
    openraft::Config {
        heartbeat_interval: 100,
        election_timeout_min: 500,
        election_timeout_max: 1000,
        ..Default::default()
    }
}

async fn bind() -> TcpListener {
    TcpListener::bind("127.0.0.1:0").await.unwrap()
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        Cluster::start_with(name, Limits::default()).await
    }

    async fn start_with(name: &str, limits: Limits) -> Cluster {
        let dir = std::env::temp_dir().join(format!("driply-net-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let key_file = dir.join("server.key");
        ServerKey::generate(&key_file).unwrap();
        let ca = Ca::new();

        let mut listeners = BTreeMap::new();
        let mut members = BTreeMap::new();
        for id in 1..=3u64 {
            let l = Listeners { public: bind().await, cluster: bind().await, private: bind().await };
            members.insert(id, l.cluster.local_addr().unwrap());
            listeners.insert(id, l);
        }
        let mut cluster =
            Cluster { dir, ca, key_file, members, nodes: BTreeMap::new(), operator: String::new(), limits };
        for (id, l) in listeners {
            let node = Node::start(cluster.config(id), l).await.unwrap();
            cluster.nodes.insert(id, node);
        }
        cluster.nodes[&1].initialize(BTreeSet::from([1, 2, 3])).await.unwrap();
        // Right after the first election leadership may still move; retry at the new leader.
        let deadline = tokio::time::Instant::now() + WAIT;
        cluster.operator = loop {
            let leader = cluster.leader().await;
            match cluster.nodes[&leader].bootstrap_operator_token(day_from_now()).await {
                Ok(t) => break t,
                Err(e) => assert!(tokio::time::Instant::now() < deadline, "bootstrap failed: {e}"),
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        };
        cluster
    }

    fn config(&self, id: u64) -> NodeConfig {
        NodeConfig {
            id,
            data_dir: self.dir.join(format!("node-{id}")),
            key_file: self.key_file.clone(),
            members: self.members.clone(),
            cluster_tls: self.ca.issue(&tls::node_name(id)),
            api_tls: self.ca.issue(API_NAME),
            raft: raft_config(),
            limits: self.limits.clone(),
            anchor_every: Duration::from_millis(300),
            backup_dir: Some(self.dir.join(format!("backups-{id}"))),
            accept_pilot_data_loss: true,
        }
    }

    /// Start one more node, not yet a member of the group.
    async fn start_spare(&mut self, id: u64) -> SocketAddr {
        let l = Listeners { public: bind().await, cluster: bind().await, private: bind().await };
        let addr = l.cluster.local_addr().unwrap();
        self.members.insert(id, addr);
        let node = Node::start(self.config(id), l).await.unwrap();
        self.nodes.insert(id, node);
        addr
    }

    async fn leader(&self) -> u64 {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            for node in self.nodes.values() {
                let m = node.core.raft.metrics().borrow_watched().clone();
                if m.current_leader == Some(node.core.id) {
                    return node.core.id;
                }
            }
            assert!(tokio::time::Instant::now() < deadline, "no leader elected");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn follower(&self) -> u64 {
        let leader = self.leader().await;
        *self.nodes.keys().find(|id| **id != leader).unwrap()
    }

    fn api_channel(&self, addr: SocketAddr) -> Channel {
        let cfg = tls::client_config_ca_only(&self.ca.certs().ca).unwrap();
        tls_channel(addr, API_NAME.to_string(), cfg)
    }

    fn client(&self, node: u64) -> DriplyClient<Channel> {
        DriplyClient::new(self.api_channel(self.nodes[&node].public_addr))
    }

    fn admin(&self, node: u64) -> AdminClient<Channel> {
        AdminClient::new(self.api_channel(self.nodes[&node].private_addr))
    }

    async fn issue(&self, workspace: u64, role: pb::Role, agents: &[&str], expires_at_ms: u64) -> String {
        let req = pb::IssueTokenRequest {
            workspace,
            role: role as i32,
            agent_ids: agents.iter().map(|a| a.to_string()).collect(),
            expires_at_ms,
        };
        for _ in 0..50 {
            let leader = self.leader().await;
            match self.admin(leader).issue_token(authed(&self.operator, req.clone())).await {
                Ok(r) => return r.into_inner().token,
                Err(e) if code_of(&e) == "not_leader" => tokio::time::sleep(Duration::from_millis(100)).await,
                Err(e) => panic!("issue failed: {e:?}"),
            }
        }
        panic!("no stable leader to issue a token")
    }

    async fn stop(self) {
        for (_, node) in self.nodes {
            node.stop().await.unwrap();
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

fn authed<T>(token: &str, body: T) -> Request<T> {
    let mut r = Request::new(body);
    r.metadata_mut().insert("authorization", format!("Bearer {token}").parse().unwrap());
    r
}

fn put(collection: &str, id: &str, n: i64) -> pb::Op {
    pb::Op {
        op: Some(pb::op::Op::Put(pb::Put {
            collection: collection.into(),
            id: id.into(),
            value: Value::Int(n).encode().unwrap(),
        })),
    }
}

fn checkpoint(agent: &str) -> pb::Op {
    pb::Op {
        op: Some(pb::op::Op::Checkpoint(pb::CheckpointPut {
            agent: agent.into(),
            expected_version: 0,
            payload: Value::Int(1).encode().unwrap(),
        })),
    }
}

fn execute(id: &str, ops: Vec<pb::Op>) -> pb::ExecuteRequest {
    pb::ExecuteRequest { command_id: format!("{id:-<16}"), first_attempt_ms: now_ms(), ops }
}

fn get(txn: &[u8], collection: &str, id: &str) -> pb::GetRequest {
    pb::GetRequest { txn: txn.to_vec(), collection: collection.into(), id: id.into() }
}

fn code_of(s: &Status) -> &str {
    s.message().split(':').next().unwrap_or("")
}

fn to_entries(v: Vec<pb::AuditEntry>) -> Vec<AuditEntry> {
    v.into_iter()
        .map(|e| AuditEntry {
            seq: e.seq,
            time_ms: e.time_ms,
            node: e.node,
            principal: e.principal,
            action: e.action,
            target: e.target,
            outcome: e.outcome,
            prev_hash: e.prev_hash,
            hash: e.hash,
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn clients_write_read_and_run_transactions_over_tls() {
    let c = Cluster::start("data").await;
    let writer = c.issue(7, pb::Role::Writer, &[], day_from_now()).await;
    let leader = c.leader().await;
    let mut client = c.client(leader);

    // A plain write, then a linearizable read.
    let req = execute("first-write", vec![put("notes", "a", 1), put("notes", "b", 2)]);
    let first = client.execute(authed(&writer, req.clone())).await.unwrap().into_inner();
    assert_eq!(first.results.len(), 2);

    // A retry with the same command ID returns the first result and applies nothing new.
    let again = client.execute(authed(&writer, req)).await.unwrap().into_inner();
    assert_eq!(first, again);
    let a = client.get(authed(&writer, get(&[], "notes", "a"))).await.unwrap().into_inner();
    assert!(a.found);
    assert_eq!(a.record.unwrap().version, 1);

    // A follower does not serve writes; it names the leader.
    let follower = c.follower().await;
    let err = c
        .client(follower)
        .execute(authed(&writer, execute("at-follower", vec![put("notes", "c", 3)])))
        .await
        .unwrap_err();
    assert_eq!(code_of(&err), "not_leader");
    assert_eq!(err.metadata().get("driply-leader").unwrap().to_str().unwrap(), leader.to_string());

    // A transaction: read a, write b from it, commit.
    let txn = client.begin(authed(&writer, pb::BeginRequest { read_only: false })).await.unwrap().into_inner().txn;
    let read = client.get(authed(&writer, get(&txn, "notes", "a"))).await.unwrap().into_inner();
    assert!(read.found);
    let commit = pb::CommitRequest {
        txn,
        command_id: "txn-one---------".into(),
        first_attempt_ms: now_ms(),
        ops: vec![put("notes", "b", 20)],
    };
    client.commit(authed(&writer, commit)).await.unwrap();

    // Two transactions read the same record; the first to commit wins, the second gets
    // `conflict` and changes nothing.
    let t1 = client.begin(authed(&writer, pb::BeginRequest { read_only: false })).await.unwrap().into_inner().txn;
    let t2 = client.begin(authed(&writer, pb::BeginRequest { read_only: false })).await.unwrap().into_inner().txn;
    client.get(authed(&writer, get(&t1, "notes", "a"))).await.unwrap();
    client.get(authed(&writer, get(&t2, "notes", "a"))).await.unwrap();
    let c1 = pb::CommitRequest {
        txn: t1,
        command_id: "txn-conflict-1--".into(),
        first_attempt_ms: now_ms(),
        ops: vec![put("notes", "a", 100)],
    };
    let c2 = pb::CommitRequest {
        txn: t2,
        command_id: "txn-conflict-2--".into(),
        first_attempt_ms: now_ms(),
        ops: vec![put("notes", "a", 200)],
    };
    client.commit(authed(&writer, c1)).await.unwrap();
    let err = client.commit(authed(&writer, c2)).await.unwrap_err();
    assert_eq!(code_of(&err), "conflict");
    assert_eq!(err.code(), Code::Aborted);
    let a = client.get(authed(&writer, get(&[], "notes", "a"))).await.unwrap().into_inner().record.unwrap();
    assert_eq!(Value::decode(&a.value).unwrap(), Value::Int(100));

    // A read-only transaction whose read changed is refused at commit.
    let ro = client.begin(authed(&writer, pb::BeginRequest { read_only: true })).await.unwrap().into_inner().txn;
    client.get(authed(&writer, get(&ro, "notes", "b"))).await.unwrap();
    client.execute(authed(&writer, execute("change-b", vec![put("notes", "b", 21)]))).await.unwrap();
    let commit =
        pb::CommitRequest { txn: ro, command_id: "txn-readonly----".into(), first_attempt_ms: now_ms(), ops: vec![] };
    assert_eq!(code_of(&client.commit(authed(&writer, commit)).await.unwrap_err()), "conflict");

    // Scan and Info.
    let scan = pb::ScanRequest { txn: vec![], collection: "notes".into(), after: String::new(), limit: 10 };
    let rows = client.scan(authed(&writer, scan)).await.unwrap().into_inner().records;
    assert_eq!(rows.iter().map(|r| r.id.as_str()).collect::<Vec<_>>(), ["a", "b"]);
    let info = client.info(authed(&writer, pb::InfoRequest {})).await.unwrap().into_inner();
    assert_eq!(info.workspace, 7);
    assert!(info.build.contains("unsupported pilot build"));

    // Every data directory carries the pilot marker.
    for id in 1..=3 {
        assert!(c.dir.join(format!("node-{id}")).join(PILOT_MARKER).exists());
    }
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_call_checks_the_token_its_role_and_its_scope() {
    let c = Cluster::start("auth").await;
    let leader = c.leader().await;
    let mut client = c.client(leader);
    let mut admin = c.admin(leader);
    let writer = c.issue(5, pb::Role::Writer, &[], day_from_now()).await;
    let reader = c.issue(5, pb::Role::Reader, &[], day_from_now()).await;
    let other_ws = c.issue(6, pb::Role::Writer, &[], day_from_now()).await;
    let agent = c.issue(5, pb::Role::Writer, &["agent-a"], day_from_now()).await;
    client.execute(authed(&writer, execute("seed", vec![put("notes", "x", 1)]))).await.unwrap();

    let unauthenticated = |r: Result<tonic::Response<pb::GetResponse>, Status>| {
        let e = r.unwrap_err();
        assert_eq!(e.code(), Code::Unauthenticated, "{e:?}");
    };
    // No token, a malformed token, a token with the wrong secret.
    unauthenticated(client.get(Request::new(get(&[], "notes", "x"))).await);
    unauthenticated(client.get(authed("nonsense", get(&[], "notes", "x"))).await);
    let mut wrong = writer.clone();
    let last = wrong.pop().unwrap();
    wrong.push(if last == 'A' { 'B' } else { 'A' });
    unauthenticated(client.get(authed(&wrong, get(&[], "notes", "x"))).await);

    // A reader cannot write.
    let e = client.execute(authed(&reader, execute("reader-write", vec![put("notes", "y", 1)]))).await.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied);
    assert!(client.get(authed(&reader, get(&[], "notes", "x"))).await.unwrap().into_inner().found);

    // A token sees only its own workspace.
    assert!(!client.get(authed(&other_ws, get(&[], "notes", "x"))).await.unwrap().into_inner().found);

    // An agent-scoped token writes only its own agents' checkpoints and reads nothing else.
    client.execute(authed(&agent, execute("agent-own", vec![checkpoint("agent-a")]))).await.unwrap();
    let denied = [
        client.execute(authed(&agent, execute("agent-other", vec![checkpoint("agent-b")]))).await.unwrap_err(),
        client.execute(authed(&agent, execute("agent-put", vec![put("notes", "z", 1)]))).await.unwrap_err(),
        client.get(authed(&agent, get(&[], "notes", "x"))).await.unwrap_err(),
        client.begin(authed(&agent, pb::BeginRequest { read_only: true })).await.unwrap_err(),
    ];
    for e in &denied {
        assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    }
    let cp = client.checkpoint_get(authed(&agent, pb::CheckpointGetRequest { agent: "agent-a".into() })).await.unwrap();
    assert!(cp.into_inner().found);

    // The operator token is for the private listener only; client tokens are not operators.
    let e = client.get(authed(&c.operator, get(&[], "notes", "x"))).await.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied);
    let e = admin.list_tokens(authed(&writer, pb::Empty {})).await.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied);

    // A revoked token stops working at once.
    let tokens = admin.list_tokens(authed(&c.operator, pb::Empty {})).await.unwrap().into_inner().tokens;
    let reader_id = reader.split('_').nth(1).unwrap().to_string();
    assert!(tokens.iter().any(|t| t.token_id == reader_id && !t.revoked));
    admin.revoke_token(authed(&c.operator, pb::TokenRef { token_id: reader_id })).await.unwrap();
    unauthenticated(client.get(authed(&reader, get(&[], "notes", "x"))).await);

    // An expired token stops working.
    let short = c.issue(5, pb::Role::Reader, &[], now_ms() + 1_500).await;
    assert!(client.get(authed(&short, get(&[], "notes", "x"))).await.is_ok());
    tokio::time::sleep(Duration::from_millis(1_800)).await;
    unauthenticated(client.get(authed(&short, get(&[], "notes", "x"))).await);

    // Token listings never contain secrets.
    let listed = format!("{:?}", admin.list_tokens(authed(&c.operator, pb::Empty {})).await.unwrap().into_inner());
    assert!(!listed.contains(writer.rsplit('_').next().unwrap()));
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_listener_serves_only_its_own_service() {
    let c = Cluster::start("split").await;
    let leader = c.leader().await;
    let node = &c.nodes[&leader];
    let unimplemented = |e: Status| assert_eq!(e.code(), Code::Unimplemented, "{e:?}");

    // Operator calls and metrics do not exist on the public listener.
    let mut admin_on_public = AdminClient::new(c.api_channel(node.public_addr));
    unimplemented(admin_on_public.metrics(authed(&c.operator, pb::Empty {})).await.unwrap_err());
    unimplemented(admin_on_public.list_tokens(authed(&c.operator, pb::Empty {})).await.unwrap_err());
    // Client calls do not exist on the private listener.
    let mut client_on_private = DriplyClient::new(c.api_channel(node.private_addr));
    unimplemented(client_on_private.info(authed(&c.operator, pb::InfoRequest {})).await.unwrap_err());

    // Metrics on the private listener, for the operator.
    let text = c.admin(leader).metrics(authed(&c.operator, pb::Empty {})).await.unwrap().into_inner().text;
    assert!(text.contains("driply_raft_is_leader 1"), "{text}");

    // A wildcard private address is refused before anything starts.
    let err =
        driply_server::node::check_listener_split("127.0.0.1:7000".parse().unwrap(), "0.0.0.0:7002".parse().unwrap());
    assert!(err.is_err());
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_cluster_listener_talks_only_to_the_nodes_its_certificates_name() {
    let c = Cluster::start("mtls").await;
    let target = c.nodes[&1].cluster_addr;
    let vote = |from: u64| RaftMessage { from, json: b"{}".to_vec() };
    let connect =
        |cfg: Arc<rustls::ClientConfig>, name: &str| RaftClient::new(tls_channel(target, name.to_string(), cfg));

    // Node 2's real certificate, but claiming to be node 3: refused.
    let node2 = c.ca.issue(&tls::node_name(2));
    let mut as_node2 = connect(tls::client_config(&node2, true).unwrap(), &tls::node_name(1));
    let e = as_node2.vote(vote(3)).await.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied, "{e:?}");
    // Claiming to be node 1 itself: refused.
    assert_eq!(as_node2.vote(vote(1)).await.unwrap_err().code(), Code::PermissionDenied);
    // Claiming a node that is not a member: refused.
    assert_eq!(as_node2.vote(vote(9)).await.unwrap_err().code(), Code::PermissionDenied);

    // A certificate from another CA: the TLS handshake fails, nothing is served.
    let stranger = Ca::new().issue(&tls::node_name(2));
    let mut other_ca = RaftClient::new(tls_channel(
        target,
        tls::node_name(1),
        tls::client_config(
            &TlsMaterial { ca: c.ca.certs().ca, chain: stranger.chain.clone(), key: stranger.key.clone_key() },
            true,
        )
        .unwrap(),
    ));
    assert!(other_ca.vote(vote(2)).await.is_err());

    // No client certificate at all: the handshake fails.
    let mut anonymous = connect(tls::client_config_ca_only(&c.ca.certs().ca).unwrap(), &tls::node_name(1));
    assert!(anonymous.vote(vote(2)).await.is_err());

    // A client certificate that is valid for the API but names no node: refused.
    let api = c.ca.issue(API_NAME);
    let mut api_cert = connect(tls::client_config(&api, true).unwrap(), &tls::node_name(1));
    assert_eq!(api_cert.vote(vote(2)).await.unwrap_err().code(), Code::PermissionDenied);

    // Dialing node 1's address while expecting node 2: the dialer refuses (wrong server).
    let mut wrong_server = connect(tls::client_config(&node2, true).unwrap(), &tls::node_name(2));
    assert!(wrong_server.vote(vote(2)).await.is_err());

    // The Raft service is not on the public listener.
    let mut raft_on_public = RaftClient::new(c.api_channel(c.nodes[&1].public_addr));
    assert_eq!(raft_on_public.vote(vote(2)).await.unwrap_err().code(), Code::Unimplemented);
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_audit_chains_record_and_verify() {
    let c = Cluster::start("audit").await;
    let leader = c.leader().await;
    let follower = c.follower().await;
    c.issue(3, pb::Role::Reader, &[], day_from_now()).await;

    // Failed logins on a follower go to that follower's own chain.
    let mut client = c.client(follower);
    for _ in 0..3 {
        let _ = client.info(authed(&format!("drp_badbadbadbad_{}", "a".repeat(43)), pb::InfoRequest {})).await;
    }
    let mut admin = c.admin(follower);
    let export = |node| pb::ExportAuditRequest { node, after_seq: 0, limit: 1000 };
    let local =
        to_entries(admin.export_audit(authed(&c.operator, export(follower))).await.unwrap().into_inner().entries);
    assert!(local.len() >= 3, "{local:?}");
    assert!(local.iter().all(|e| e.node == follower));
    assert!(local.iter().any(|e| e.principal == "badbadbadbad" && e.outcome.starts_with("denied")));
    verify_chain(&local).unwrap();

    // The replicated chain has the token issues and, after a moment, the follower's anchor.
    let deadline = tokio::time::Instant::now() + WAIT;
    let replicated = loop {
        let mut admin = c.admin(leader);
        let r = to_entries(admin.export_audit(authed(&c.operator, export(0))).await.unwrap().into_inner().entries);
        if r.iter().any(|e| e.action == "audit.anchor" && e.target.starts_with(&format!("node {follower} "))) {
            break r;
        }
        assert!(tokio::time::Instant::now() < deadline, "no anchor from node {follower}: {r:?}");
        tokio::time::sleep(Duration::from_millis(200)).await;
    };
    assert!(replicated.iter().filter(|e| e.action == "token.issue").count() >= 2);
    verify_chain(&replicated).unwrap();

    // Editing any entry breaks the chain.
    let mut edited = replicated.clone();
    edited[0].principal = "someone-else".into();
    assert!(verify_chain(&edited).is_err());
    c.stop().await;
}

/// The operator calls for membership and backups, over TLS on the private listener:
/// a fourth node joins (learner, then voter) and catches up, a backup is written while
/// the group runs, the node is removed again, and each action is in the audit chain.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_operator_adds_and_removes_a_node_and_takes_a_backup() {
    let mut c = Cluster::start("members").await;
    let writer = c.issue(5, pb::Role::Writer, &[], day_from_now()).await;
    let leader = c.leader().await;
    c.client(leader).execute(authed(&writer, execute("before-join", vec![put("k", "a", 1)]))).await.unwrap();

    // Only operator tokens may change the membership or take a backup.
    let refused = c.admin(leader).backup(authed(&writer, pb::BackupRequest { name: "b".into() })).await.unwrap_err();
    assert_ne!(refused.code(), Code::Ok);
    // ... and not on the public listener at all.
    let mut admin_on_public = AdminClient::new(c.api_channel(c.nodes[&leader].public_addr));
    let e = admin_on_public.remove_node(authed(&c.operator, pb::RemoveNodeRequest { node: 2 })).await.unwrap_err();
    assert_eq!(e.code(), Code::Unimplemented);

    // Node 4 joins.
    let addr = c.start_spare(4).await;
    let add = pb::AddNodeRequest { node: 4, cluster_addr: addr.to_string() };
    let status = c.admin(leader).add_node(authed(&c.operator, add)).await.unwrap().into_inner();
    assert_eq!(status.voters, vec![1, 2, 3, 4], "{status:?}");
    c.client(leader).execute(authed(&writer, execute("after-join", vec![put("k", "b", 2)]))).await.unwrap();
    let written = c.nodes[&leader].core.raft.metrics().borrow_watched().last_applied.unwrap().index;
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let m = c.nodes[&4].core.raft.metrics().borrow_watched().clone();
        if m.last_applied.is_some_and(|l| l.index >= written) {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "node 4 did not catch up: {m:?}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // A backup of the running group, on the leader, into its backup directory.
    let b = c.admin(leader).backup(authed(&c.operator, pb::BackupRequest { name: "first.bak".into() })).await;
    let b = b.unwrap().into_inner();
    assert!(b.log_index >= written && b.bytes > 0, "{b:?}");
    let file = c.dir.join(format!("backups-{leader}")).join("first.bak");
    assert_eq!(std::fs::metadata(&file).unwrap().len(), b.bytes);
    let again = c.admin(leader).backup(authed(&c.operator, pb::BackupRequest { name: "first.bak".into() })).await;
    assert_eq!(code_of(&again.unwrap_err()), "conflict");
    for bad in ["", "../escape", ".hidden", "x.partial", "a/b"] {
        let e = c.admin(leader).backup(authed(&c.operator, pb::BackupRequest { name: bad.into() })).await;
        assert_eq!(code_of(&e.unwrap_err()), "invalid_input", "{bad:?}");
    }
    let key = ServerKey::load(&c.key_file).unwrap();
    let meta = driply_server::state_machine::read_backup(&driply_server::vfs::OsFs, &key.at_rest(), &file).unwrap();
    assert_eq!(meta.last_log_id.unwrap().index, b.log_index);

    // Node 4 leaves again.
    let leader = c.leader().await;
    let status =
        c.admin(leader).remove_node(authed(&c.operator, pb::RemoveNodeRequest { node: 4 })).await.unwrap().into_inner();
    assert_eq!(status.voters, vec![1, 2, 3], "{status:?}");
    c.client(c.leader().await).execute(authed(&writer, execute("after-leave", vec![put("k", "c", 3)]))).await.unwrap();

    let export = pb::ExportAuditRequest { node: 0, after_seq: 0, limit: 1000 };
    let leader = c.leader().await;
    let chain =
        to_entries(c.admin(leader).export_audit(authed(&c.operator, export)).await.unwrap().into_inner().entries);
    for action in ["membership.add", "membership.remove", "backup"] {
        assert!(chain.iter().any(|e| e.action == action), "no {action} in {chain:?}");
    }
    verify_chain(&chain).unwrap();
    c.stop().await;
}

#[tokio::test]
async fn a_node_refuses_to_start_without_pilot_acknowledgement_or_with_an_open_key_file() {
    let dir = std::env::temp_dir().join(format!("driply-net-{}-refuse", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let ca = Ca::new();
    let good_key = dir.join("good.key");
    ServerKey::generate(&good_key).unwrap();
    // A key file made the ordinary way inherits the folder's permissions (Windows) or
    // gets the umask's (Unix); either way others may read it.
    let open_key = dir.join("open.key");
    std::fs::write(&open_key, [7u8; 32]).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&open_key, std::fs::Permissions::from_mode(0o644)).unwrap();
    }

    let start = |key_file: PathBuf, accept: bool| {
        let ca = &ca;
        let dir = &dir;
        async move {
            let l = Listeners { public: bind().await, cluster: bind().await, private: bind().await };
            let config = NodeConfig {
                id: 1,
                data_dir: dir.join("node"),
                key_file,
                members: BTreeMap::from([(1, l.cluster.local_addr().unwrap())]),
                cluster_tls: ca.issue(&tls::node_name(1)),
                api_tls: ca.issue(API_NAME),
                raft: raft_config(),
                limits: Limits::default(),
                anchor_every: Duration::from_secs(60),
                backup_dir: None,
                accept_pilot_data_loss: accept,
            };
            Node::start(config, l).await
        }
    };
    let e = start(open_key, true).await.err().expect("an open key file must be refused");
    assert_eq!(e.kind(), std::io::ErrorKind::PermissionDenied, "{e}");
    let e = start(good_key.clone(), false).await.err().expect("a missing pilot acknowledgement must be refused");
    assert!(e.to_string().contains("pilot"), "{e}");
    assert!(!dir.join("node").join(PILOT_MARKER).exists());
    let node = start(good_key, true).await.unwrap();
    node.stop().await.unwrap();
    let _ = std::fs::remove_dir_all(&dir);
}

fn op(o: pb::op::Op) -> pb::Op {
    pb::Op { op: Some(o) }
}

fn document(id: &str, text: &str, acl: &[&str], embedder: &driply_search::HashEmbedder) -> pb::Op {
    let mut d = driply_search::Document::new(id, text).with_acl(acl.iter().copied());
    d.chunk_and_embed(embedder, 1000, 0).unwrap();
    op(pb::op::Op::Put(pb::Put { collection: "docs".into(), id: id.into(), value: d.to_value().encode().unwrap() }))
}

fn search(text: &str, vector: Vec<f32>, model: &str, principals: &[&str], memories: bool) -> pb::SearchRequest {
    pb::SearchRequest {
        collections: vec!["docs".into()],
        text: text.into(),
        vector,
        model: model.into(),
        limit: 10,
        principals: principals.iter().map(|p| p.to_string()).collect(),
        memories,
        offset: 0,
    }
}

fn remember(id: &str, owner: &str, scope: &str, content: &str, embedder: &driply_search::HashEmbedder) -> pb::Op {
    op(pb::op::Op::Remember(pb::Remember {
        memory_id: id.into(),
        owner: owner.into(),
        scope: scope.into(),
        kind: "semantic".into(),
        content: content.into(),
        model: driply_search::Embedder::model_id(embedder).into(),
        embedding: embedder.embed_one(content),
        source_refs: vec![],
        confidence: 0.9,
        expires_at_ms: 0,
    }))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn agents_search_lease_finish_and_remember_through_the_server() {
    let c = Cluster::start("agents").await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let reader = c.issue(9, pb::Role::Reader, &[], day_from_now()).await;
    let agent = c.issue(9, pb::Role::Writer, &["agent-a"], day_from_now()).await;
    let leader = c.leader().await;
    let mut client = c.client(leader);
    let embedder = driply_search::HashEmbedder::new(16);
    let model = driply_search::Embedder::model_id(&embedder).to_string();
    let ids = |r: pb::SearchResponse| r.hits.into_iter().map(|h| h.id).collect::<Vec<_>>();

    // Documents are records in the document shape, written with Put.
    let docs = vec![
        document("debt", "household debt in Thailand rose again this year", &["team"], &embedder),
        document("tariff", "the electricity tariff for households", &["*"], &embedder),
    ];
    client.execute(authed(&writer, execute("docs-1", docs))).await.unwrap();

    // By words, filtered by the end user's principals; a reader token may search.
    let found = client.search(authed(&reader, search("household debt", vec![], "", &["team"], false))).await.unwrap();
    let found = found.into_inner();
    assert_eq!(found.hits[0].id, "debt");
    assert!(found.hits[0].keyword_rank == 1 && found.hits[0].has_chunk);
    assert_eq!(found.hits[0].record.as_ref().unwrap().version, 1);
    let outsider = client.search(authed(&reader, search("debt", vec![], "", &["guest"], false))).await.unwrap();
    assert!(ids(outsider.into_inner()).is_empty(), "a team document for a guest");
    // By vector, and both fused.
    let v = embedder.embed_one("household debt in Thailand");
    let by_vector = client.search(authed(&reader, search("", v.clone(), &model, &[], false))).await.unwrap();
    assert_eq!(ids(by_vector.into_inner())[0], "debt");
    let hybrid = client.search(authed(&reader, search("tariff", v, &model, &[], false))).await.unwrap().into_inner();
    assert_eq!(hybrid.hits.len(), 2);

    // A search sees every write acknowledged before it, and nothing deleted.
    let more = vec![document("budget", "the household budget survey", &["*"], &embedder)];
    client.execute(authed(&writer, execute("docs-2", more))).await.unwrap();
    let delete = op(pb::op::Op::Delete(pb::Delete { collection: "docs".into(), id: "debt".into() }));
    client.execute(authed(&writer, execute("docs-3", vec![delete]))).await.unwrap();
    let now = client.search(authed(&reader, search("household tariff", vec![], "", &[], false))).await.unwrap();
    let mut now = ids(now.into_inner());
    now.sort();
    assert_eq!(now, ["budget", "tariff"]);

    // Refused: an agent-scoped token searching, reserved collections, an empty query.
    let e = client.search(authed(&agent, search("debt", vec![], "", &[], false))).await.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied);
    let mut reserved = search("debt", vec![], "", &[], false);
    reserved.collections = vec!["_memory".into()];
    assert_eq!(code_of(&client.search(authed(&reader, reserved)).await.unwrap_err()), "invalid_input");
    assert_eq!(
        code_of(&client.search(authed(&reader, search(" ", vec![], "", &[], false))).await.unwrap_err()),
        "invalid_input"
    );

    // Tasks: created by the app, leased and finished by the agent as itself.
    let create = op(pb::op::Op::TaskCreate(pb::TaskCreate { id: "t1".into(), payload: Value::Null.encode().unwrap() }));
    client.execute(authed(&writer, execute("task-create", vec![create]))).await.unwrap();
    let lease = |worker: &str| {
        op(pb::op::Op::TaskLease(pb::TaskLease {
            id: "t1".into(),
            worker: worker.into(),
            ttl_ms: 60_000,
            intent: Value::from("summarise").encode().unwrap(),
        }))
    };
    let e = client.execute(authed(&agent, execute("lease-as-b", vec![lease("agent-b")]))).await.unwrap_err();
    assert_eq!(e.code(), Code::PermissionDenied);
    let leased = client.execute(authed(&agent, execute("lease-as-a", vec![lease("agent-a")]))).await.unwrap();
    let Some(pb::op_result::Result::Task(t)) = leased.into_inner().results[0].result else { panic!() };
    let state = client.task_get(authed(&reader, pb::TaskGetRequest { id: "t1".into() })).await.unwrap().into_inner();
    assert_eq!(
        (state.status.as_str(), state.owner.as_str(), state.fencing_token),
        ("leased", "agent-a", t.fencing_token)
    );
    let finish = |worker: &str, token: u64| {
        op(pb::op::Op::TaskFinish(pb::TaskFinish {
            id: "t1".into(),
            worker: worker.into(),
            fencing_token: token,
            status: "completed".into(),
            outcome: Value::from("done").encode().unwrap(),
        }))
    };
    // Someone else, even with the right token number, cannot finish agent-a's lease.
    let e = client.execute(authed(&writer, execute("finish-as-b", vec![finish("agent-b", t.fencing_token)]))).await;
    assert_eq!(code_of(&e.unwrap_err()), "conflict");
    let e = client.execute(authed(&agent, execute("finish-stale", vec![finish("agent-a", t.fencing_token - 1)]))).await;
    assert_eq!(code_of(&e.unwrap_err()), "conflict");
    client.execute(authed(&agent, execute("finish-a", vec![finish("agent-a", t.fencing_token)]))).await.unwrap();
    let state = client.task_get(authed(&reader, pb::TaskGetRequest { id: "t1".into() })).await.unwrap().into_inner();
    assert_eq!(state.status, "completed");
    assert_eq!(Value::decode(&state.outcome).unwrap(), Value::from("done"));
    let missing = client.task_get(authed(&reader, pb::TaskGetRequest { id: "nope".into() })).await.unwrap();
    assert!(!missing.into_inner().found);

    // Memories: remembered by the agent as itself, recalled by scope.
    let m = vec![
        remember("m1", "agent-a", "user-7", "the user prefers short answers in Thai", &embedder),
        remember("m2", "agent-a", "user-8", "another user's preference for long answers", &embedder),
    ];
    client.execute(authed(&agent, execute("remember-a", m))).await.unwrap();
    let as_b = vec![remember("m3", "agent-b", "user-7", "not mine", &embedder)];
    assert_eq!(
        client.execute(authed(&agent, execute("remember-b", as_b))).await.unwrap_err().code(),
        Code::PermissionDenied
    );
    let recall = |scope: &str| search("", embedder.embed_one("short answers in Thai"), &model, &[scope], true);
    let r = client.search(authed(&reader, recall("user-7"))).await.unwrap().into_inner();
    assert_eq!(ids(r.clone()), ["m1"]);
    assert_eq!(r.hits[0].collection, "_memory");
    let forget = op(pb::op::Op::Forget(pb::Forget { memory_id: "m1".into() }));
    client.execute(authed(&writer, execute("forget-m1", vec![forget]))).await.unwrap();
    assert!(ids(client.search(authed(&reader, recall("user-7"))).await.unwrap().into_inner()).is_empty());

    // Searching wrote nothing: every replica holds the same data, with no index records.
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        let dumps: Vec<Vec<String>> = c.nodes.values().map(|n| n.core.sm.dump(9).unwrap()).collect();
        if dumps.windows(2).all(|w| w[0] == w[1]) {
            // (The server's own record of which kinds to keep warm has its command ID.)
            let index_rows = dumps[0].iter().filter(|l| l.replace("_search-kind-", "").contains("_search"));
            assert_eq!(index_rows.count(), 0, "an index wrote to the database");
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "the replicas differ");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!c.nodes[&leader].core.search.is_empty());
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn search_pages_fit_together() {
    let c = Cluster::start("pages").await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let reader = c.issue(9, pb::Role::Reader, &[], day_from_now()).await;
    let mut client = c.client(c.leader().await);
    let embedder = driply_search::HashEmbedder::new(16);
    // 25 documents with the word "report", repeated a different number of times so the
    // ranking has no ties.
    let docs = (0..25)
        .map(|i| document(&format!("d{i:02}"), &format!("{} filler words", "report ".repeat(i + 1)), &["*"], &embedder))
        .collect();
    client.execute(authed(&writer, execute("pages", docs))).await.unwrap();

    let page = |offset: u32, limit: u32| {
        let mut r = search("report", vec![], "", &[], false);
        r.offset = offset;
        r.limit = limit;
        r
    };
    let all = client.search(authed(&reader, page(0, 25))).await.unwrap().into_inner();
    assert_eq!(all.hits.len(), 25);
    assert!(!all.more);
    let all: Vec<String> = all.hits.into_iter().map(|h| h.id).collect();

    let mut paged = Vec::new();
    let mut offset = 0;
    let mut pages = Vec::new();
    loop {
        let r = client.search(authed(&reader, page(offset, 10))).await.unwrap().into_inner();
        pages.push((r.hits.len(), r.more));
        paged.extend(r.hits.into_iter().map(|h| h.id));
        if !pages.last().unwrap().1 {
            break;
        }
        offset += 10;
    }
    assert_eq!(pages, [(10, true), (10, true), (5, false)]);
    assert_eq!(paged, all, "pages put together give the one long answer");

    // Past the end: nothing; past the depth limit: refused.
    let past = client.search(authed(&reader, page(30, 10))).await.unwrap().into_inner();
    assert!(past.hits.is_empty() && !past.more);
    let deep = client.search(authed(&reader, page(1000, 10))).await.unwrap_err();
    assert_eq!(code_of(&deep), "invalid_input");
    c.stop().await;
}

/// Wait until `cond` holds, or fail after [`WAIT`].
async fn eventually(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + WAIT;
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "timed out waiting: {what}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn every_node_keeps_the_search_indexes_warm_so_a_new_leader_is_ready() {
    let mut c = Cluster::start("warm").await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let reader = c.issue(9, pb::Role::Reader, &[], day_from_now()).await;
    let embedder = driply_search::HashEmbedder::new(16);
    let model = driply_search::Embedder::model_id(&embedder).to_string();
    let leader = c.leader().await;
    let docs = (0..50).map(|i| document(&format!("d{i:02}"), &format!("tariff report number {i}"), &["*"], &embedder));
    c.client(leader).execute(authed(&writer, execute("warm-1", docs.collect()))).await.unwrap();

    // No search yet: no node holds an index.
    assert!(c.nodes.values().all(|n| n.core.search.is_empty()));
    // The first hybrid search builds one on the leader, which records its kind; every
    // node then builds it too.
    let v = embedder.embed_one("tariff report");
    let r = c.client(leader).search(authed(&reader, search("tariff", v.clone(), &model, &[], false))).await.unwrap();
    assert_eq!(r.into_inner().hits.len(), 10);
    for node in c.nodes.values() {
        let core = node.core.clone();
        eventually("every node warms the recorded kind", || core.search.len() == 1).await;
    }
    // Words alone and the vector alone are answered by the same index.
    let words = c.client(leader).search(authed(&reader, search("tariff", vec![], "", &[], false))).await.unwrap();
    let vector = c.client(leader).search(authed(&reader, search("", v.clone(), &model, &[], false))).await.unwrap();
    assert_eq!((words.into_inner().hits.len(), vector.into_inner().hits.len()), (10, 10));
    assert_eq!(c.nodes[&leader].core.search.len(), 1, "a hybrid index answers both");

    // The leader stops. The new leader has its index already, caught up on writes it
    // received as a follower, and searching builds nothing.
    c.nodes.remove(&leader).unwrap().stop().await.unwrap();
    let next = c.leader().await;
    assert_ne!(next, leader);
    let more = vec![document("late", "tariff tariff tariff late report", &["*"], &embedder)];
    c.client(next).execute(authed(&writer, execute("warm-2", more))).await.unwrap();
    assert_eq!(c.nodes[&next].core.search.len(), 1);
    let r = c.client(next).search(authed(&reader, search("tariff", v, &model, &[], false))).await.unwrap();
    let ids: Vec<String> = r.into_inner().hits.into_iter().map(|h| h.id).collect();
    assert!(ids.contains(&"late".to_string()), "{ids:?}");
    assert_eq!(c.nodes[&next].core.search.len(), 1, "the new leader built no index");

    // The kind is a replicated record: the remaining replicas hold the same one.
    let kinds: Vec<_> = c
        .nodes
        .values()
        .map(|n| driply_server::search::recorded_kinds(&n.core.sm.workspace_db(9).unwrap()).unwrap())
        .collect();
    assert_eq!(kinds[0].len(), 1);
    assert!(kinds.iter().all(|k| *k == kinds[0]));
    c.stop().await;
}

fn prepare(collections: &[&str], words: bool, model: &str, dims: u32) -> pb::PrepareSearchRequest {
    pb::PrepareSearchRequest {
        collections: collections.iter().map(|c| c.to_string()).collect(),
        words,
        model: model.into(),
        dims,
        memories: false,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_prepared_search_kind_is_built_before_the_first_search() {
    let c = Cluster::start("prepare").await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let reader = c.issue(9, pb::Role::Reader, &[], day_from_now()).await;
    let agent = c.issue(9, pb::Role::Writer, &["a1"], day_from_now()).await;
    let embedder = driply_search::HashEmbedder::new(16);
    let model = driply_search::Embedder::model_id(&embedder).to_string();
    let leader = c.leader().await;

    // Readers and agent-scoped tokens may not; a kind is checked as a search would be.
    for token in [&reader, &agent] {
        let e = c.client(leader).prepare_search(authed(token, prepare(&["docs"], true, "", 0))).await.unwrap_err();
        assert_eq!(code_of(&e), "unauthorized");
    }
    for bad in [
        prepare(&["docs"], false, "", 0),
        prepare(&["docs"], true, &model, 0),
        prepare(&["docs"], true, "", 16),
        prepare(&["_search_kinds"], true, "", 0),
        prepare(&[], true, "", 0),
        prepare(&["docs"], true, &model, 9000),
    ] {
        let e = c.client(leader).prepare_search(authed(&writer, bad)).await.unwrap_err();
        assert_eq!(code_of(&e), "invalid_input", "{e}");
    }

    // Prepared before any record: every node builds it and keeps it up as records arrive.
    let r = c.client(leader).prepare_search(authed(&writer, prepare(&["docs"], true, &model, 16))).await.unwrap();
    assert!(r.into_inner().recorded);
    for node in c.nodes.values() {
        let core = node.core.clone();
        eventually("every node builds the prepared kind", || core.search.len() == 1).await;
    }
    let docs = (0..50).map(|i| document(&format!("d{i:02}"), &format!("tariff report number {i}"), &["*"], &embedder));
    c.client(leader).execute(authed(&writer, execute("prep-1", docs.collect()))).await.unwrap();
    // The same kind again, or one it covers, records nothing.
    for again in
        [prepare(&["docs"], true, &model, 16), prepare(&["docs"], true, "", 0), prepare(&["docs"], false, &model, 16)]
    {
        assert!(!c.client(leader).prepare_search(authed(&writer, again)).await.unwrap().into_inner().recorded);
    }
    // Searches of each part are answered by the prepared index: none builds another.
    let v = embedder.embed_one("tariff report");
    for q in [
        search("tariff", v.clone(), &model, &[], false),
        search("tariff", vec![], "", &[], false),
        search("", v, &model, &[], false),
    ] {
        assert_eq!(c.client(leader).search(authed(&reader, q)).await.unwrap().into_inner().hits.len(), 10);
    }
    assert!(c.nodes.values().all(|n| n.core.search.len() == 1), "no search built an index");
    let db = c.nodes[&leader].core.sm.workspace_db(9).unwrap();
    assert_eq!(driply_server::search::recorded_kinds(&db).unwrap().len(), 1);

    // A workspace records at most MAX_KINDS kinds.
    for i in 1..driply_server::search::MAX_KINDS {
        let name = format!("c{i}");
        c.client(leader).prepare_search(authed(&writer, prepare(&[&name], true, "", 0))).await.unwrap();
    }
    let e =
        c.client(leader).prepare_search(authed(&writer, prepare(&["one-too-many"], true, "", 0))).await.unwrap_err();
    assert_eq!(code_of(&e), "quota_exhausted");

    // Dropping a kind frees its place; only the exact kind is dropped.
    let e = c.client(leader).drop_search(authed(&reader, prepare(&["c1"], true, "", 0))).await.unwrap_err();
    assert_eq!(code_of(&e), "unauthorized");
    let dropped = c.client(leader).drop_search(authed(&writer, prepare(&["c1"], true, "", 0))).await.unwrap();
    assert!(dropped.into_inner().dropped);
    assert!(
        !c.client(leader)
            .drop_search(authed(&writer, prepare(&["c1"], true, "", 0)))
            .await
            .unwrap()
            .into_inner()
            .dropped
    );
    assert!(
        !c.client(leader)
            .drop_search(authed(&writer, prepare(&["docs"], true, "", 0)))
            .await
            .unwrap()
            .into_inner()
            .dropped
    );
    assert_eq!(driply_server::search::recorded_kinds(&db).unwrap().len(), driply_server::search::MAX_KINDS - 1);
    // Recorded again later, it is recorded (not taken for a retry of the first record).
    let again = c.client(leader).prepare_search(authed(&writer, prepare(&["c1"], true, "", 0))).await.unwrap();
    assert!(again.into_inner().recorded);
    assert_eq!(driply_server::search::recorded_kinds(&db).unwrap().len(), driply_server::search::MAX_KINDS);
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn one_source_may_hold_only_so_many_connections() {
    use tokio::io::AsyncReadExt as _;
    let c = Cluster::start("conns").await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let leader = c.leader().await;
    let addr = c.nodes[&leader].public_addr;
    // Connections that never finish their handshake hold their places (up to the
    // handshake timeout); the first client channel of the test holds none yet.
    let mut held = Vec::new();
    for _ in 0..driply_server::transport::MAX_CONNECTIONS_PER_SOURCE {
        held.push(tokio::net::TcpStream::connect(addr).await.unwrap());
    }
    // Let the listener take them all before the next one.
    tokio::time::sleep(Duration::from_millis(300)).await;
    let mut extra = tokio::net::TcpStream::connect(addr).await.unwrap();
    let mut buf = [0u8; 1];
    let read = tokio::time::timeout(Duration::from_secs(5), extra.read(&mut buf)).await;
    assert!(matches!(read, Ok(Ok(0)) | Ok(Err(_))), "the connection past the limit is closed: {read:?}");
    // Once they close, clients connect again.
    drop(held);
    let mut ok = false;
    for _ in 0..50 {
        if c.client(leader).info(authed(&writer, pb::InfoRequest {})).await.is_ok() {
            ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ok, "a client connects once the held connections are closed");
    c.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[cfg_attr(
    debug_assertions,
    ignore = "release only: a debug build seals, hashes and stores 12 MB too slowly (about 0.8 s per 300 KB \
              write); transport's unit tests check the splitting in every build"
)]
async fn a_node_catches_up_through_entries_too_big_to_send_together() {
    // Each command below logs as about 300 KB, so the 40 entries a new node needs come
    // to about 12 MB: more than one replication message may carry. They are sent a few
    // at a time.
    let mut c = Cluster::start("big-entries").await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let big = |i: u8| pb::Op {
        op: Some(pb::op::Op::Put(pb::Put {
            collection: "blobs".into(),
            id: format!("b{i}"),
            value: Value::Bytes(vec![i; 300 * 1024]).encode().unwrap(),
        })),
    };
    // Leadership may move during the load: every call goes to whichever node leads.
    for i in 0..40u8 {
        let req = execute(&format!("big-{i:02}-padding"), vec![big(i)]);
        at_leader(&c, |l| {
            let mut client = c.client(l);
            let req = authed(&writer, req.clone());
            async move { client.execute(req).await.map(|_| ()) }
        })
        .await;
    }
    // One entry too big to replicate at all is refused when proposed.
    let huge = pb::Op {
        op: Some(pb::op::Op::Put(pb::Put {
            collection: "blobs".into(),
            id: "huge".into(),
            value: Value::Bytes(vec![255; 6 * 1024 * 1024 + 512 * 1024]).encode().unwrap(),
        })),
    };
    let e =
        c.client(c.leader().await).execute(authed(&writer, execute("huge-command-1", vec![huge]))).await.unwrap_err();
    assert_eq!(code_of(&e), "quota_exhausted", "{e:?}");

    let addr = c.start_spare(4).await;
    let add = pb::AddNodeRequest { node: 4, cluster_addr: addr.to_string() };
    at_leader(&c, |l| {
        let mut admin = c.admin(l);
        let req = authed(&c.operator, add.clone());
        async move { admin.add_node(req).await.map(|_| ()) }
    })
    .await;
    let leader = c.leader().await;
    let written = c.nodes[&leader].core.raft.metrics().borrow_watched().last_applied.unwrap().index;
    let four = c.nodes[&4].core.clone();
    eventually("node 4 catches up", || {
        four.raft.metrics().borrow_watched().last_applied.is_some_and(|l| l.index >= written)
    })
    .await;
    let got = four.sm.view(9, |tx| driply_core::Read::get(tx, "blobs", "b39")).unwrap().flatten().unwrap();
    assert_eq!(got.value, Value::Bytes(vec![39; 300 * 1024]));
    c.stop().await;
}

/// Run `call` on the leader, again on the next leader while the answer is "not the
/// leader" (or the node is unavailable, or still settling in), for up to [`WAIT`].
async fn at_leader<F, Fut>(c: &Cluster, mut call: F)
where
    F: FnMut(u64) -> Fut,
    Fut: std::future::Future<Output = Result<(), tonic::Status>>,
{
    let deadline = tokio::time::Instant::now() + WAIT;
    loop {
        match call(c.leader().await).await {
            Ok(()) => return,
            // A new leader refuses a membership change until it has committed its first
            // entry.
            Err(e)
                if code_of(&e) == "not_leader"
                    || code_of(&e) == "unavailable"
                    || e.message().contains("membership change is blocked") =>
            {
                assert!(tokio::time::Instant::now() < deadline, "no stable leader: {e:?}");
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            Err(e) => panic!("{e:?}"),
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_server_refuses_what_could_break_it_or_reach_another_tokens_data() {
    let limits = Limits { response_bytes: 2048, read_set_rows: 50, ..Limits::default() };
    let c = Cluster::start_with("refusals", limits).await;
    let writer = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let other = c.issue(9, pb::Role::Writer, &[], day_from_now()).await;
    let reader = c.issue(9, pb::Role::Reader, &[], day_from_now()).await;
    let agent_a = c.issue(9, pb::Role::Writer, &["agent-a"], day_from_now()).await;
    let agent_b = c.issue(9, pb::Role::Writer, &["agent-b"], day_from_now()).await;
    let mut client = c.client(c.leader().await);
    let embedder = driply_search::HashEmbedder::new(16);
    let code = |r: Result<tonic::Response<pb::ExecuteResponse>, Status>| code_of(&r.unwrap_err()).to_string();

    // Numbers JSON cannot hold never reach the log (they could not be read back).
    for (embedding, confidence) in
        [(vec![f32::NAN; 16], 0.5), (vec![f32::INFINITY; 16], 0.5), (vec![0.1; 16], f64::NAN), (vec![0.1; 16], 2.0)]
    {
        let mut op = remember("m-bad", "agent-a", "s", "x", &embedder);
        if let Some(pb::op::Op::Remember(r)) = op.op.as_mut() {
            r.embedding = embedding;
            r.confidence = confidence;
        }
        assert_eq!(code(client.execute(authed(&agent_a, execute("bad-number", vec![op]))).await), "invalid_input");
    }

    // A memory is its owner's: another agent cannot replace it.
    let mine = remember("m-1", "agent-a", "s", "agent a's note", &embedder);
    client.execute(authed(&agent_a, execute("mem-a-1", vec![mine]))).await.unwrap();
    let theirs = remember("m-1", "agent-b", "s", "overwritten", &embedder);
    assert_eq!(code(client.execute(authed(&agent_b, execute("mem-b-1", vec![theirs]))).await), "conflict");
    // Its owner still can.
    let again = remember("m-1", "agent-a", "s", "agent a's newer note", &embedder);
    client.execute(authed(&agent_a, execute("mem-a-2", vec![again]))).await.unwrap();

    // Command IDs starting with '_' are the server's own.
    assert_eq!(
        code(client.execute(authed(&writer, execute("_search-kind-0123456789abcdef", vec![put("c", "a", 1)]))).await),
        "invalid_input"
    );

    // A command ID's result is only its own token's, whether retried or asked for by Commit.
    client.execute(authed(&writer, execute("writers-command", vec![put("c", "a", 1)]))).await.unwrap();
    assert_eq!(
        code(client.execute(authed(&other, execute("writers-command", vec![put("c", "b", 1)]))).await),
        "conflict"
    );
    let ask = |token: &str| {
        authed(
            token,
            pb::CommitRequest {
                txn: vec![1; 16],
                command_id: format!("{:-<16}", "writers-command"),
                first_attempt_ms: now_ms(),
                ops: vec![],
            },
        )
    };
    assert!(client.commit(ask(&writer)).await.is_ok());
    assert_eq!(code_of(&client.commit(ask(&other)).await.unwrap_err()), "unavailable");

    // Reserved collections are not for clients to read.
    let e = client.get(authed(&reader, get(&[], "_memory", "m-1"))).await.unwrap_err();
    assert_eq!(code_of(&e), "invalid_input");
    let scan = |token: &str, txn: Vec<u8>, collection: &str, after: &str, limit: u32| {
        authed(token, pb::ScanRequest { txn, collection: collection.into(), after: after.into(), limit })
    };
    assert_eq!(code_of(&client.scan(scan(&reader, vec![], "_cmd", "", 10)).await.unwrap_err()), "invalid_input");

    // A Scan response holds about `response_bytes` of records; the rest come in pages.
    let blobs: Vec<pb::Op> = (0..10)
        .map(|i| {
            op(pb::op::Op::Put(pb::Put {
                collection: "blobs".into(),
                id: format!("b{i}"),
                value: Value::Bytes(vec![7; 900]).encode().unwrap(),
            }))
        })
        .collect();
    client.execute(authed(&writer, execute("blobs-load", blobs))).await.unwrap();
    let mut seen = Vec::new();
    let mut after = String::new();
    loop {
        let page = client.scan(scan(&reader, vec![], "blobs", &after, 100)).await.unwrap().into_inner();
        assert!((1..=3).contains(&page.records.len()), "{}", page.records.len());
        seen.extend(page.records.iter().map(|r| r.id.clone()));
        if !page.more {
            break;
        }
        after = page.records.last().unwrap().id.clone();
    }
    assert_eq!(seen, (0..10).map(|i| format!("b{i}")).collect::<Vec<_>>());

    // The scans of one transaction may cover `read_set_rows` rows in all (the rows they
    // read: commit reads them all again).
    let rows: Vec<pb::Op> = (0..40).map(|i| put("many", &format!("r{i:02}"), i)).collect();
    client.execute(authed(&writer, execute("many-load", rows))).await.unwrap();
    let txn = client.begin(authed(&writer, pb::BeginRequest { read_only: false })).await.unwrap().into_inner().txn;
    client.scan(scan(&writer, txn.clone(), "many", "", 30)).await.unwrap();
    let e = client.scan(scan(&writer, txn.clone(), "many", "", 30)).await.unwrap_err();
    assert_eq!(code_of(&e), "quota_exhausted");

    // A reader can commit a read-only transaction, and only that.
    let txn = client.begin(authed(&reader, pb::BeginRequest { read_only: true })).await.unwrap().into_inner().txn;
    client.get(authed(&reader, get(&txn, "c", "a"))).await.unwrap();
    let commit = pb::CommitRequest {
        txn,
        command_id: format!("{:-<16}", "reader-commit"),
        first_attempt_ms: now_ms(),
        ops: vec![],
    };
    client.commit(authed(&reader, commit)).await.unwrap();
}
