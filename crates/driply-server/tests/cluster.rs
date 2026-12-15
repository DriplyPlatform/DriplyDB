//! S0 fit check: a real OpenRaft cluster of three in-process nodes whose state machine
//! applies commands to driply-core databases on redb.
//!
//! Each test names the claim it checks. The network is in-process (`driply_server::inproc`):
//! these tests say nothing about a real transport, TLS, or power loss.

use driply_core::{Read as _, Value};
use driply_server::inproc::{Node, Router};
use driply_server::{Command, CommandResult, Op, OpResult, ReadCheck};
use openraft::{Config, SnapshotPolicy};
use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

const WAIT: Duration = Duration::from_secs(20);

fn enc(v: Value) -> Vec<u8> {
    v.encode().unwrap()
}

fn put(collection: &str, id: &str, n: i64) -> Op {
    Op::Put { collection: collection.into(), id: id.into(), value: enc(Value::Int(n)) }
}

struct Cluster {
    dir: PathBuf,
    router: Router,
    config: Arc<Config>,
    nodes: BTreeMap<u64, Node>,
    next_command: u64,
}

impl Cluster {
    async fn start(name: &str) -> Cluster {
        let dir = std::env::temp_dir().join(format!("driply-server-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let config = Config {
            heartbeat_interval: 100,
            election_timeout_min: 500,
            election_timeout_max: 1000,
            // Snapshots only when a test asks, and no log kept behind one, so a node
            // that lags past a snapshot can only be caught up by installing it.
            snapshot_policy: SnapshotPolicy::Never,
            max_in_snapshot_log_to_keep: 0,
            purge_batch_size: 1,
            ..Default::default()
        };
        let mut cluster = Cluster {
            dir,
            router: Router::new(),
            config: Arc::new(config.validate().unwrap()),
            nodes: BTreeMap::new(),
            next_command: 0,
        };
        for id in 1..=3 {
            cluster.start_node(id).await;
        }
        cluster.nodes[&1].raft.initialize(BTreeSet::from([1u64, 2, 3])).await.unwrap();
        cluster.leader().await;
        cluster
    }

    async fn start_node(&mut self, id: u64) {
        let node = Node::start(id, &self.dir.join(format!("node-{id}")), &self.router, self.config.clone())
            .await
            .unwrap_or_else(|e| panic!("node {id} failed to start: {e}"));
        self.nodes.insert(id, node);
    }

    async fn stop_node(&mut self, id: u64) {
        self.nodes.remove(&id).unwrap().stop().await.unwrap();
    }

    /// The node that currently leads, among running nodes that are not isolated from a quorum.
    async fn leader(&self) -> u64 {
        self.leader_among(&self.nodes.keys().copied().collect::<Vec<_>>()).await
    }

    async fn leader_among(&self, candidates: &[u64]) -> u64 {
        let deadline = tokio::time::Instant::now() + WAIT;
        loop {
            for id in candidates {
                let raft = &self.nodes[id].raft;
                // `is_leader` alone can be stale; a blank write proves a quorum follows this node.
                if raft.is_leader()
                    && tokio::time::timeout(Duration::from_secs(2), raft.write_blank()).await.is_ok_and(|r| r.is_ok())
                {
                    return *id;
                }
            }
            assert!(tokio::time::Instant::now() < deadline, "no leader among {candidates:?} within {WAIT:?}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    fn command(&mut self, workspace: u64, ops: Vec<Op>) -> Command {
        self.next_command += 1;
        Command::batch(workspace, format!("cmd-{}", self.next_command), 1_000 + self.next_command, ops)
    }

    /// Propose through `leader`; returns the log index and the result.
    async fn write_on(&self, leader: u64, command: Command) -> (u64, CommandResult) {
        let response = self.nodes[&leader].raft.client_write(command).await.unwrap();
        (response.log_id.index(), response.data)
    }

    async fn write(&mut self, workspace: u64, ops: Vec<Op>) -> (u64, CommandResult) {
        let command = self.command(workspace, ops);
        let leader = self.leader().await;
        self.write_on(leader, command).await
    }

    async fn wait_applied(&self, ids: &[u64], index: u64) {
        for id in ids {
            self.nodes[id]
                .raft
                .wait(Some(WAIT))
                .applied_index_at_least(Some(index), format!("node {id} applies index {index}"))
                .await
                .unwrap();
        }
    }

    fn running(&self) -> Vec<u64> {
        self.nodes.keys().copied().collect()
    }

    /// Every running node holds exactly the same data in `workspace`; returns it.
    fn assert_same(&self, workspace: u64) -> Vec<String> {
        let mut dumps = self.nodes.iter().map(|(id, n)| (*id, n.state.dump(workspace).unwrap()));
        let (first_id, first) = dumps.next().unwrap();
        assert!(!first.is_empty(), "node {first_id} has no data in workspace {workspace}");
        for (id, dump) in dumps {
            assert_eq!(first, dump, "node {id} differs from node {first_id} in workspace {workspace}");
        }
        first
    }

    fn get(&self, node: u64, workspace: u64, collection: &str, id: &str) -> Option<(u64, Value)> {
        self.nodes[&node]
            .state
            .view(workspace, |tx| tx.get(collection, id))
            .unwrap()
            .flatten()
            .map(|r| (r.version, r.value))
    }

    async fn finish(mut self) {
        for id in self.running() {
            self.stop_node(id).await;
        }
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_committed_through_the_leader_is_readable_on_every_node() {
    let mut c = Cluster::start("replicate").await;

    // Two workspaces in one Raft group, and every kind of operation the spike maps.
    let (_, r) = c
        .write(
            7,
            vec![
                put("people", "ada", 1),
                Op::Append { stream: "audit".into(), event_id: "e1".into(), payload: enc(Value::from("created")) },
                Op::Checkpoint { agent: "planner".into(), expected_version: 0, payload: enc(Value::Int(5)) },
                Op::TaskCreate { id: "t1".into(), payload: enc(Value::Null) },
            ],
        )
        .await;
    let CommandResult::Applied { results } = r else { panic!("batch was not applied: {r:?}") };
    assert_eq!(results[0], OpResult::Version(1));
    assert_eq!(results[1], OpResult::Appended { seq: 1, duplicate: false });

    let (_, r) = c
        .write(7, vec![Op::TaskLease { id: "t1".into(), worker: "w1".into(), ttl_ms: 500, intent: enc(Value::Null) }])
        .await;
    let CommandResult::Applied { results } = r else { panic!("lease was not applied: {r:?}") };
    let OpResult::Task { fencing_token, lease_expires_ms, .. } = results[0] else { panic!("{results:?}") };
    assert_eq!(fencing_token, 1);

    let (index, _) = c.write(9, vec![put("orders", "o-1", 42), put("orders", "o-2", 43)]).await;
    c.wait_applied(&[1, 2, 3], index).await;

    for node in [1, 2, 3] {
        assert_eq!(c.get(node, 7, "people", "ada"), Some((1, Value::Int(1))), "node {node}");
        assert_eq!(c.get(node, 9, "orders", "o-2"), Some((1, Value::Int(43))), "node {node}");
        assert_eq!(c.get(node, 9, "people", "ada"), None, "workspaces are separate files (node {node})");
        // The lease deadline came from the time in the command, not from any node's clock.
        let task = c.nodes[&node].state.task(7, "t1").unwrap().unwrap();
        assert_eq!((task.fencing_token, task.lease_expires_ms), (fencing_token, lease_expires_ms), "node {node}");
        assert_eq!(c.nodes[&node].state.workspace_ids(), vec![7, 9]);
    }
    c.assert_same(7);
    c.assert_same(9);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_node_that_restarts_catches_up_from_the_log() {
    let mut c = Cluster::start("restart").await;
    for i in 0..5 {
        c.write(7, vec![put("k", &format!("before-{i}"), i)]).await;
    }
    let leader = c.leader().await;
    let follower = [1, 2, 3].into_iter().find(|id| *id != leader).unwrap();
    c.stop_node(follower).await;

    let mut last = 0;
    for i in 0..20 {
        last = c.write(7, vec![put("k", &format!("while-down-{i}"), i)]).await.0;
    }

    c.start_node(follower).await;
    c.wait_applied(&[1, 2, 3], last).await;

    assert_eq!(c.get(follower, 7, "k", "while-down-19"), Some((1, Value::Int(19))));
    assert_eq!(c.assert_same(7).iter().filter(|l| l.starts_with("record k/")).count(), 25);
    let counters = c.nodes[&follower].state.counters();
    assert_eq!(counters.snapshots_installed.load(std::sync::atomic::Ordering::Relaxed), 0, "caught up by log only");
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn losing_the_leader_elects_a_new_one_and_no_committed_write_is_lost() {
    let mut c = Cluster::start("failover").await;
    for i in 0..10 {
        let (_, r) = c.write(7, vec![put("k", &format!("acked-{i}"), i)]).await;
        assert!(matches!(r, CommandResult::Applied { .. }));
    }
    let old = c.leader().await;
    c.stop_node(old).await;

    let survivors = c.running();
    let new = c.leader_among(&survivors).await;
    assert_ne!(new, old);

    // Every write acknowledged by the old leader is on both survivors.
    let (index, _) = c.write(7, vec![put("k", "after-failover", 99)]).await;
    c.wait_applied(&survivors, index).await;
    for node in &survivors {
        for i in 0..10 {
            assert_eq!(c.get(*node, 7, "k", &format!("acked-{i}")), Some((1, Value::Int(i))), "node {node}");
        }
    }

    // The old leader comes back as a follower and converges.
    c.start_node(old).await;
    let (index, _) = c.write(7, vec![put("k", "after-rejoin", 100)]).await;
    c.wait_applied(&[1, 2, 3], index).await;
    assert_eq!(c.assert_same(7).iter().filter(|l| l.starts_with("record k/")).count(), 12);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lagging_node_is_caught_up_by_installing_a_snapshot() {
    use std::sync::atomic::Ordering;
    let mut c = Cluster::start("snapshot").await;
    c.write(7, vec![put("k", "first", 0)]).await;
    let leader = c.leader().await;
    let lagging = [1, 2, 3].into_iter().find(|id| *id != leader).unwrap();
    c.stop_node(lagging).await;

    let mut last = 0;
    for i in 0..30 {
        let ws = if i % 2 == 0 { 7 } else { 9 };
        last = c.write(ws, vec![put("k", &format!("n-{i}"), i)]).await.0;
    }
    // Both running nodes build a snapshot and purge their log, not only the current leader. On a busy machine
    // leadership can move between this point and the restart below; a new leader that still had the whole log
    // would catch the lagging node up from the log, and this test would then not be testing snapshots.
    let running = c.running();
    c.wait_applied(&running, last).await;
    for id in &running {
        let raft = c.nodes[id].raft.clone();
        raft.trigger().snapshot().await.unwrap();
        raft.wait(Some(WAIT))
            .metrics(|m| m.snapshot.is_some_and(|s| s.index() >= last), format!("node {id} builds a snapshot"))
            .await
            .unwrap();
        raft.trigger().purge_log(last).await.unwrap();
        raft.wait(Some(WAIT))
            .metrics(|m| m.purged.is_some_and(|p| p.index() >= last), format!("node {id} purges its log"))
            .await
            .unwrap();
        assert!(c.nodes[id].log.len().unwrap() < 5, "the entries the lagging node needs are gone from node {id}");
    }

    c.start_node(lagging).await;
    c.wait_applied(&[lagging], last).await;
    assert_eq!(c.nodes[&lagging].state.counters().snapshots_installed.load(Ordering::Relaxed), 1);
    assert_eq!(
        c.nodes[&lagging].state.counters().commands_applied.load(Ordering::Relaxed),
        0,
        "the lagging node received the data as a snapshot, not as log entries"
    );
    c.assert_same(7);
    c.assert_same(9);

    // Replication carries on from the snapshot, and the installed state survives a restart.
    let (index, _) = c.write(9, vec![put("k", "after-snapshot", 1)]).await;
    c.wait_applied(&[1, 2, 3], index).await;
    c.stop_node(lagging).await;
    c.start_node(lagging).await;
    assert!(c.nodes[&lagging].state.last_applied().is_some_and(|id| id.index() >= index));
    let (index, _) = c.write(7, vec![put("k", "after-second-restart", 2)]).await;
    c.wait_applied(&[1, 2, 3], index).await;
    assert_eq!(c.assert_same(7).iter().filter(|l| l.starts_with("record k/")).count(), 17);
    assert_eq!(c.assert_same(9).iter().filter(|l| l.starts_with("record k/")).count(), 16);
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_isolated_leader_cannot_commit_and_its_unacknowledged_write_disappears() {
    let mut c = Cluster::start("partition").await;
    c.write(7, vec![put("k", "before", 1)]).await;
    let old = c.leader().await;
    c.router.isolate(old);

    // The cut-off leader accepts the proposal but can never reach a quorum.
    let doomed = c.command(7, vec![put("k", "written-to-isolated-leader", 2)]);
    let attempt = tokio::time::timeout(Duration::from_secs(3), c.nodes[&old].raft.client_write(doomed)).await;
    assert!(!matches!(attempt, Ok(Ok(_))), "an isolated leader acknowledged a write");

    let majority: Vec<u64> = c.running().into_iter().filter(|id| *id != old).collect();
    let new = c.leader_among(&majority).await;
    let good = c.command(7, vec![put("k", "written-to-majority", 3)]);
    let (index, r) = c.write_on(new, good).await;
    assert!(matches!(r, CommandResult::Applied { .. }));

    c.router.heal(old);
    let (index2, _) = {
        let cmd = c.command(7, vec![put("k", "after-heal", 4)]);
        let leader = c.leader().await;
        c.write_on(leader, cmd).await
    };
    c.wait_applied(&[1, 2, 3], index.max(index2)).await;
    let data = c.assert_same(7);
    assert!(data.iter().any(|l| l.contains("written-to-majority")));
    assert!(!data.iter().any(|l| l.contains("written-to-isolated-leader")), "an unacknowledged write survived");
    c.finish().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn rejections_and_retries_are_decided_the_same_way_on_every_node() {
    let mut c = Cluster::start("deterministic").await;
    c.write(7, vec![put("acct", "a", 100)]).await;

    // A transaction that read `acct/a` when it did not exist yet: its read set is stale.
    let mut stale = c.command(7, vec![put("acct", "a", 0), put("acct", "b", 1)]);
    stale.reads = vec![ReadCheck::Point { collection: "acct".into(), id: "a".into(), version: 0 }];
    let leader = c.leader().await;
    let (_, r) = c.write_on(leader, stale.clone()).await;
    let CommandResult::Rejected { code, .. } = &r else { panic!("stale read set was accepted: {r:?}") };
    assert_eq!(code, "conflict");

    // A transaction whose read set still holds commits.
    let mut fresh = c.command(7, vec![put("acct", "a", 90)]);
    fresh.reads = vec![ReadCheck::Point { collection: "acct".into(), id: "a".into(), version: 1 }];
    let (_, r) = c.write_on(leader, fresh.clone()).await;
    assert_eq!(r, CommandResult::Applied { results: vec![OpResult::Version(2)] });

    // Retrying that commit with the same command ID returns the first result and writes nothing.
    let (_, again) = c.write_on(leader, fresh).await;
    assert_eq!(again, r);

    // A batch that fails halfway leaves nothing behind.
    let cas = Op::PutIf { collection: "acct".into(), id: "a".into(), expected_version: 7, value: enc(Value::Int(1)) };
    let (_, r) = c.write(7, vec![put("acct", "half", 1), cas]).await;
    assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "conflict"), "{r:?}");

    // A command routed with an old ownership epoch is refused.
    let mut moved = c.command(7, vec![put("acct", "c", 1)]);
    moved.epoch = 2;
    let (_, r) = c.write_on(leader, moved).await;
    assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "moved"), "{r:?}");

    // Bytes that are not a Driply value reject the command; they do not stop the replica.
    let garbage = Op::Put { collection: "acct".into(), id: "g".into(), value: vec![0xff, 0xff, 0xff] };
    let (index, r) = c.write(7, vec![garbage]).await;
    assert!(matches!(&r, CommandResult::Rejected { code, .. } if code == "invalid_input"), "{r:?}");

    c.wait_applied(&[1, 2, 3], index).await;
    for node in [1, 2, 3] {
        assert_eq!(c.get(node, 7, "acct", "a"), Some((2, Value::Int(90))), "node {node}");
        assert_eq!(c.get(node, 7, "acct", "b"), None, "node {node}");
        assert_eq!(c.get(node, 7, "acct", "half"), None, "node {node}");
        assert_eq!(c.get(node, 7, "acct", "c"), None, "node {node}");
    }
    c.assert_same(7);
    c.finish().await;
}

/// Not a benchmark: one rough reading for the S0 report. Run with
/// `cargo test -p driply-server --test cluster -- --ignored --nocapture`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement, prints numbers"]
async fn measure_write_latency_and_snapshot_size() {
    let mut c = Cluster::start("measure").await;
    let leader = c.leader().await;
    let payload = Value::Str("x".repeat(200));
    let n = 300;
    let mut times = Vec::new();
    for i in 0..n {
        let op = Op::Put { collection: "k".into(), id: format!("id-{i:05}"), value: enc(payload.clone()) };
        let cmd = c.command(7 + (i % 3), vec![op]);
        let t = std::time::Instant::now();
        c.write_on(leader, cmd).await;
        times.push(t.elapsed());
    }
    times.sort();
    println!(
        "writes: {n}, p50 {:?}, p95 {:?}, max {:?}",
        times[n as usize / 2],
        times[n as usize * 95 / 100],
        times[n as usize - 1]
    );

    let raft = c.nodes[&leader].raft.clone();
    let t = std::time::Instant::now();
    raft.trigger().snapshot().await.unwrap();
    raft.wait(Some(WAIT)).metrics(|m| m.snapshot.is_some(), "snapshot").await.unwrap();
    let dir = c.dir.join(format!("node-{leader}"));
    let size = |p: PathBuf| -> u64 {
        std::fs::read_dir(p).unwrap().flatten().map(|e| e.metadata().map_or(0, |m| m.len())).sum()
    };
    println!("snapshot built in {:?}, {} bytes", t.elapsed(), size(dir.join("snapshot")));
    let gens: Vec<_> = std::fs::read_dir(dir.join("state")).unwrap().flatten().filter(|e| e.path().is_dir()).collect();
    println!(
        "live state files: {} bytes; raft.redb: {} bytes",
        size(gens[0].path()),
        std::fs::metadata(dir.join("raft.redb")).unwrap().len()
    );
    c.finish().await;
}
