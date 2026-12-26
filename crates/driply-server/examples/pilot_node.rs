//! A local driply-server for trying clients against: one to three nodes on 127.0.0.1,
//! with throwaway certificates and keys made in the data folder. NOT for real data: the
//! server is a pilot (milestone S1) and this example keeps its keys in plain files.
//!
//!     cargo run -p driply-server --example pilot_node -- <empty data folder> [nodes] [workspace]
//!
//! When the group is up it prints one JSON line on stdout: the leader's public address,
//! every node's, the certificate authority file, the name in the server certificates,
//! and a writer and a reader token for the workspace (default 1). It stops when its
//! standard input closes.
//!
//! Lines on standard input, each answered with one JSON line on stdout:
//! `stop <node>` stops a node (as a crash would, from the group's side), `start <node>`
//! starts it again on the same addresses and data, and `leader` names the leader.

use driply_server::auth::ServerKey;
use driply_server::command::Role;
use driply_server::node::{Listeners, Node, NodeConfig};
use driply_server::service::Limits;
use driply_server::tls::{self, TlsMaterial};
use openraft::async_runtime::watch::WatchReceiver as _;
use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair};
use std::collections::{BTreeMap, BTreeSet};
use std::io::BufRead as _;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::net::TcpListener;

const API_NAME: &str = "api.driply.test";

fn now_ms() -> u64 {
    SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_millis() as u64
}

#[tokio::main(flavor = "multi_thread", worker_threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let dir = PathBuf::from(args.next().ok_or("give an empty data folder")?);
    let count: u64 = args.next().map_or(Ok(1), |a| a.parse())?;
    let workspace: u64 = args.next().map_or(Ok(1), |a| a.parse())?;
    if !(1..=3).contains(&count) || workspace == 0 {
        return Err("1 to 3 nodes, and a workspace other than 0".into());
    }
    if dir.exists() && std::fs::read_dir(&dir)?.next().is_some() {
        return Err("the data folder must be empty or absent".into());
    }
    std::fs::create_dir_all(&dir)?;

    // Throwaway certificate authority, node certificates and server key.
    let mut params = CertificateParams::new(Vec::<String>::new())?;
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(rcgen::DnType::CommonName, "driply pilot CA (throwaway)");
    let ca_key = KeyPair::generate()?;
    let ca_pem = params.self_signed(&ca_key)?.pem();
    let issuer = Issuer::new(params, ca_key);
    let issue = |name: &str| -> Result<TlsMaterial, Box<dyn std::error::Error>> {
        let mut params = CertificateParams::new(vec![name.to_string()])?;
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth, ExtendedKeyUsagePurpose::ClientAuth];
        let key = KeyPair::generate()?;
        let cert = params.signed_by(&key, &issuer)?;
        Ok(TlsMaterial::from_pem(&ca_pem, &cert.pem(), &key.serialize_pem())?)
    };
    let ca_file = dir.join("ca.pem");
    std::fs::write(&ca_file, &ca_pem)?;
    let key_file = dir.join("server.key");
    ServerKey::generate(&key_file)?;

    let mut listeners = BTreeMap::new();
    let mut members = BTreeMap::new();
    let mut bound = BTreeMap::new();
    for id in 1..=count {
        let bind = || TcpListener::bind("127.0.0.1:0");
        let l = Listeners { public: bind().await?, cluster: bind().await?, private: bind().await? };
        members.insert(id, l.cluster.local_addr()?);
        bound.insert(id, [l.public.local_addr()?, l.cluster.local_addr()?, l.private.local_addr()?]);
        listeners.insert(id, l);
    }
    let config = |id: u64| -> Result<NodeConfig, Box<dyn std::error::Error>> {
        Ok(NodeConfig {
            id,
            data_dir: dir.join(format!("node-{id}")),
            key_file: key_file.clone(),
            members: members.clone(),
            cluster_tls: issue(&tls::node_name(id))?,
            api_tls: issue(API_NAME)?,
            raft: openraft::Config {
                heartbeat_interval: 100,
                election_timeout_min: 500,
                election_timeout_max: 1000,
                ..Default::default()
            },
            limits: Limits::default(),
            anchor_every: Duration::from_secs(5),
            backup_dir: None,
            accept_pilot_data_loss: true,
        })
    };
    let mut nodes = BTreeMap::new();
    for (id, l) in listeners {
        nodes.insert(id, Node::start(config(id)?, l).await?);
    }
    nodes[&1].initialize((1..=count).collect::<BTreeSet<_>>()).await?;

    // Tokens are issued on the leader; right after the election it may still move.
    let day = now_ms() + 24 * 60 * 60 * 1000;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let (leader, writer, reader) = loop {
        let leader = nodes.values().find(|n| n.core.raft.metrics().borrow_watched().current_leader == Some(n.core.id));
        if let Some(n) = leader {
            let core = &n.core;
            let tokens = async {
                let w = core.issue_token_internal("pilot_node", workspace, Role::Writer, vec![], day).await?;
                let r = core.issue_token_internal("pilot_node", workspace, Role::Reader, vec![], day).await?;
                Ok::<_, tonic::Status>((w.token, r.token))
            };
            if let Ok((w, r)) = tokens.await {
                break (n.core.id, w, r);
            }
        }
        if tokio::time::Instant::now() > deadline {
            return Err("no leader to issue tokens".into());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };

    let addresses: BTreeMap<String, String> =
        nodes.iter().map(|(id, n)| (id.to_string(), n.public_addr.to_string())).collect();
    let ready = serde_json::json!({
        "address": nodes[&leader].public_addr.to_string(),
        "leader": leader,
        "addresses": addresses,
        "ca_file": ca_file,
        "server_name": API_NAME,
        "workspace": workspace,
        "writer": writer,
        "reader": reader,
    });
    println!("{ready}");

    // Serve until standard input closes, taking commands from it.
    let (lines_tx, mut lines) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        for line in std::io::stdin().lock().lines().map_while(Result::ok) {
            if lines_tx.send(line).is_err() {
                break;
            }
        }
    });
    while let Some(line) = lines.recv().await {
        let mut words = line.split_whitespace();
        let (verb, id) = (words.next().unwrap_or(""), words.next().and_then(|w| w.parse::<u64>().ok()));
        let answer = match (verb, id) {
            ("stop", Some(id)) => match nodes.remove(&id) {
                Some(node) => match node.stop().await {
                    Ok(()) => serde_json::json!({ "stopped": id }),
                    Err(e) => serde_json::json!({ "error": e.to_string() }),
                },
                None => serde_json::json!({ "error": format!("node {id} is not running") }),
            },
            ("start", Some(id)) if bound.contains_key(&id) && !nodes.contains_key(&id) => {
                match restart(&bound[&id], config(id)?).await {
                    Ok(node) => {
                        nodes.insert(id, node);
                        serde_json::json!({ "started": id })
                    }
                    Err(e) => serde_json::json!({ "error": e.to_string() }),
                }
            }
            ("leader", _) => {
                let leader = nodes.values().find_map(|n| n.core.raft.metrics().borrow_watched().current_leader);
                serde_json::json!({ "leader": leader, "running": nodes.keys().collect::<Vec<_>>() })
            }
            _ => serde_json::json!({ "error": format!("unknown command {line:?}") }),
        };
        println!("{answer}");
    }
    for (_, node) in nodes {
        node.stop().await?;
    }
    Ok(())
}

/// Start a stopped node again on its old addresses. A port can stay taken for a moment
/// after its listener closes, so binding is retried for a while.
async fn restart(addrs: &[std::net::SocketAddr; 3], config: NodeConfig) -> Result<Node, Box<dyn std::error::Error>> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    let bind = |a: std::net::SocketAddr| async move {
        loop {
            match TcpListener::bind(a).await {
                Ok(l) => return Ok(l),
                Err(e) if tokio::time::Instant::now() < deadline => {
                    let _ = e;
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(e) => return Err(e),
            }
        }
    };
    let l = Listeners { public: bind(addrs[0]).await?, cluster: bind(addrs[1]).await?, private: bind(addrs[2]).await? };
    Ok(Node::start(config, l).await?)
}
