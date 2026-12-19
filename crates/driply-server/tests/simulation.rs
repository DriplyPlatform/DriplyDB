//! Deterministic simulation of a Driply group (milestone S1, item 1; membership changes
//! from S1 part 2).
//!
//! The real log store, state machine and OpenRaft code run on OpenRaft's simulated
//! runtime (`openraft-rt-sim` 0.10.2: one thread, virtual time, seeded randomness), over a
//! simulated network and simulated disks. One `u64` seed decides everything: the
//! network's faults, which node crashes when, and what each crash leaves on disk. The
//! same seed gives the same run, which `the_same_seed_gives_the_same_run` checks.
//!
//! Faults:
//! - network: each message may be dropped (before or after delivery, so a request may
//!   take effect while its reply is lost), delayed (0 to 150 ms, so messages reorder),
//!   or delivered twice (the copy later). Partitions isolate one node, or split one
//!   node from one other.
//! - nodes: a crash cuts the node's disk power (`common/simfs.rs`: unsynced writes may
//!   be kept, dropped or torn; directory changes survive as a prefix) and stops its Raft
//!   instance without any orderly shutdown of its files; a later restart reopens the
//!   files that survived. At most two nodes are down at once.
//! - snapshots: a snapshot is taken every 20 entries and the log behind it purged, so
//!   restarted and lagging nodes are often caught up by a snapshot transfer.
//! - membership: the group starts with nodes 1-3; nodes 4 and 5 are spares. Now and then
//!   a spare is started on an empty disk and added (learner, then voter, through joint
//!   consensus), or one of four voters is removed (then stopped and its disk wiped, so
//!   it can rejoin later as a new node). Changes run while clients write and faults
//!   strike; a change that times out has an unknown outcome.
//!
//! Clients write one command at a time each, through whichever node they think leads,
//! with a timeout; a write whose outcome is unknown is retried with the SAME command ID
//! (the idempotent retry the server offers). Each command appends one event, whose
//! event ID is the command ID, to a stream of its workspace, and puts one record.
//!
//! The checker, after healing everything, restarting every crashed node and letting the group
//! settle:
//! 0. the final voter set is one the membership changes allow;
//! 1. every acknowledged command is in the state, on every replica, at exactly the
//!    stream position its acknowledgement reported (no acknowledged write lost or moved);
//! 2. every voter's workspaces are identical (they agree);
//! 3. nothing appears that no client sent, and no command took effect twice.

mod common;

use common::simfs::{SimFs, Survivors};
use common::Rng;
use driply_core::{StreamRead as _, Value};
use driply_server::{Command, CommandResult, GroupStateMachine, Op, OpResult, Types};
use openraft::alias::{SnapshotOf, VoteOf};
use openraft::async_runtime::watch::WatchReceiver as _;
use openraft::errors::{RPCError, ReplicationClosed, StreamingError, Unreachable};
use openraft::network::{RPCOption, RaftNetworkFactory, RaftNetworkV2};
use openraft::raft::{AppendEntriesRequest, AppendResult, SnapshotResponse, VoteRequest, VoteResponse};
use openraft::{AsyncRuntime, Config, OptionalSend, SnapshotPolicy};
use openraft_rt_sim::SimRuntime;
use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

type C = Types<SimRuntime>;
type SimRaft = openraft::Raft<C, GroupStateMachine>;

/// Every node that may ever run. The group starts with `INITIAL`; the others join later.
const NODES: [u64; 5] = [1, 2, 3, 4, 5];
const INITIAL: [u64; 3] = [1, 2, 3];
const WORKSPACES: [u64; 2] = [1, 2];

fn sleep(ms: u64) -> impl Future<Output = ()> {
    <SimRuntime as AsyncRuntime>::sleep(Duration::from_millis(ms))
}

fn node_dir() -> PathBuf {
    PathBuf::from("node")
}

// ---------------------------------------------------------------------------
// The world: nodes, disks, the network's rules
// ---------------------------------------------------------------------------

struct Running {
    raft: SimRaft,
    sm: GroupStateMachine,
}

#[derive(Default)]
struct World {
    running: BTreeMap<u64, Running>,
    disks: BTreeMap<u64, SimFs>,
    /// Pairs that cannot talk (both directions).
    cut: BTreeSet<(u64, u64)>,
    rng: Option<Rng>,
    /// What happened, in order: faults and acknowledgements. Compared across runs.
    trace: Vec<String>,
    stats: Stats,
    /// Voter sets the group may end with, given the membership changes so far (one, or
    /// more while a change's outcome is unknown).
    possible_voters: BTreeSet<BTreeSet<u64>>,
    /// The voter set the group settled on.
    final_voters: BTreeSet<u64>,
    /// A membership change is in flight.
    changing: bool,
}

#[derive(Default, Debug, Clone)]
struct Stats {
    messages: u64,
    dropped: u64,
    reply_lost: u64,
    duplicated: u64,
    crashes: u64,
    restarts: u64,
    partitions: u64,
    snapshots_sent: u64,
    acked: u64,
    retried: u64,
    unknown: u64,
    members_added: u64,
    members_removed: u64,
    membership_unknown: u64,
}

#[derive(Clone)]
struct Net(Arc<Mutex<World>>);

impl Net {
    fn lock(&self) -> std::sync::MutexGuard<'_, World> {
        self.0.lock().unwrap_or_else(|p| p.into_inner())
    }
    fn roll(&self, percent: u64) -> bool {
        self.lock().rng.as_mut().unwrap().chance(percent)
    }
    fn below(&self, n: u64) -> u64 {
        self.lock().rng.as_mut().unwrap().below(n)
    }
    fn note(&self, s: String) {
        self.lock().trace.push(s);
    }
    fn target(&self, from: u64, to: u64) -> Result<(SimRaft, GroupStateMachine, SimFs), Unreachable<C>> {
        let w = self.lock();
        if w.cut.contains(&(from.min(to), from.max(to))) {
            return Err(Unreachable::from_string(format!("{from} and {to} are partitioned")));
        }
        if !w.running.contains_key(&from) {
            return Err(Unreachable::from_string("sender is down"));
        }
        match w.running.get(&to) {
            Some(r) => Ok((r.raft.clone(), r.sm.clone(), w.disks[&to].clone())),
            None => Err(Unreachable::from_string(format!("node {to} is down"))),
        }
    }
}

struct NodeNet {
    net: Net,
    from: u64,
}

struct Conn {
    net: Net,
    from: u64,
    to: u64,
}

impl RaftNetworkFactory<C> for NodeNet {
    type Network = Conn;
    async fn new_client(&mut self, target: u64, _node: &openraft::BasicNode) -> Conn {
        Conn { net: self.net.clone(), from: self.from, to: target }
    }
}

fn unreachable(e: impl std::fmt::Display) -> Unreachable<C> {
    Unreachable::from_string(e.to_string())
}

impl Conn {
    /// Deliver one request with the network's faults. `call` is run once, or twice for a
    /// duplicate (the copy after a further delay, its reply discarded).
    async fn deliver<Req, Resp, F, Fut>(&self, req: Req, call: F) -> Result<Resp, RPCError<C>>
    where
        Req: Clone + OptionalSend + 'static,
        Resp: OptionalSend + 'static,
        F: Fn(SimRaft, Req) -> Fut + Clone + OptionalSend + 'static,
        Fut: Future<Output = Result<Resp, String>> + OptionalSend,
    {
        self.net.lock().stats.messages += 1;
        sleep(self.net.below(30)).await;
        if self.net.roll(5) {
            self.net.lock().stats.dropped += 1;
            sleep(50).await;
            return Err(RPCError::Unreachable(unreachable("dropped")));
        }
        if self.net.roll(10) {
            sleep(self.net.below(120)).await;
        }
        let (raft, _, _) = self.net.target(self.from, self.to)?;
        if self.net.roll(3) {
            self.net.lock().stats.duplicated += 1;
            let (copy_raft, copy_req, copy_call, delay) =
                (raft.clone(), req.clone(), call.clone(), self.net.below(150));
            let _copy = SimRuntime::spawn(async move {
                sleep(delay).await;
                let _ = copy_call(copy_raft, copy_req).await;
            });
        }
        let resp = call(raft, req).await.map_err(|e| RPCError::Unreachable(unreachable(e)))?;
        sleep(self.net.below(30)).await;
        if self.net.roll(3) {
            self.net.lock().stats.reply_lost += 1;
            return Err(RPCError::Unreachable(unreachable("reply lost")));
        }
        // The sender may have been cut off while the request was in flight.
        self.net.target(self.from, self.to)?;
        Ok(resp)
    }
}

impl RaftNetworkV2<C> for Conn {
    type SnapshotData = driply_server::SnapshotFile;

    async fn append_entries(
        &mut self,
        rpc: AppendEntriesRequest<C>,
        _option: RPCOption,
    ) -> Result<AppendResult<C>, RPCError<C>> {
        self.deliver(rpc, |raft: SimRaft, rpc| async move { raft.append_entries(rpc).await.map_err(|e| e.to_string()) })
            .await
    }

    async fn vote(&mut self, rpc: VoteRequest<C>, _option: RPCOption) -> Result<VoteResponse<C>, RPCError<C>> {
        self.deliver(rpc, |raft: SimRaft, rpc| async move { raft.vote(rpc).await.map_err(|e| e.to_string()) }).await
    }

    async fn pre_vote(&mut self, rpc: VoteRequest<C>, _option: RPCOption) -> Result<VoteResponse<C>, RPCError<C>> {
        self.deliver(rpc, |raft: SimRaft, rpc| async move { raft.pre_vote(rpc).await.map_err(|e| e.to_string()) }).await
    }

    async fn full_snapshot(
        &mut self,
        vote: VoteOf<C>,
        snapshot: SnapshotOf<C, driply_server::SnapshotFile>,
        _cancel: impl Future<Output = ReplicationClosed> + OptionalSend + 'static,
        _option: RPCOption,
    ) -> Result<SnapshotResponse<C>, StreamingError<C>> {
        use driply_server::vfs::Vfs;
        use std::io::Write;
        sleep(20 + self.net.below(100)).await;
        if self.net.roll(5) {
            return Err(StreamingError::Unreachable(unreachable("snapshot transfer broke")));
        }
        let (raft, sm, to_disk) = self.net.target(self.from, self.to)?;
        let from_disk = self.net.lock().disks[&self.from].clone();
        // The sender's file, read from its disk; written to the receiver's disk and synced,
        // as the real transport does before installing.
        let bytes = from_disk.read_file(&snapshot.snapshot.path).map_err(unreachable)?;
        let n = {
            let mut w = self.net.lock();
            w.stats.snapshots_sent += 1;
            w.stats.snapshots_sent
        };
        let received = sm.incoming_snapshot_path(&format!("{}-{n}", self.from));
        let write = || -> std::io::Result<()> {
            let mut out = to_disk.create(&received)?;
            out.write_all(&bytes)?;
            out.sync_all()
        };
        write().map_err(unreachable)?;
        let snapshot = SnapshotOf::<C, driply_server::SnapshotFile> {
            meta: snapshot.meta,
            snapshot: driply_server::SnapshotFile { path: received },
        };
        raft.install_full_snapshot(vote, snapshot).await.map_err(|e| StreamingError::Unreachable(unreachable(e)))
    }
}

fn config() -> Arc<Config> {
    let config = Config {
        heartbeat_interval: 50,
        election_timeout_min: 300,
        election_timeout_max: 600,
        snapshot_policy: SnapshotPolicy::LogsSinceLast(20),
        max_in_snapshot_log_to_keep: 5,
        purge_batch_size: 1,
        ..Default::default()
    };
    Arc::new(config.validate().unwrap())
}

async fn start(net: &Net, id: u64) -> Result<(), String> {
    if net.lock().running.contains_key(&id) {
        return Ok(());
    }
    let disk = net.lock().disks[&id].clone();
    let vfs: Arc<dyn driply_server::vfs::Vfs> = Arc::new(disk.clone());
    vfs.create_dir_all(&node_dir()).map_err(|e| e.to_string())?;
    let log = common::open_log(&disk, &node_dir().join("raft.redb")).map_err(|e| format!("log: {e}"))?;
    let sm = common::open_sm(vfs, &node_dir()).map_err(|e| format!("state: {e}"))?;
    let network = NodeNet { net: net.clone(), from: id };
    let raft = SimRaft::new(id, config(), network, log, sm.clone()).await.map_err(|e| e.to_string())?;
    net.lock().running.insert(id, Running { raft, sm });
    Ok(())
}

/// Power cut: the disk keeps what it keeps, the Raft instance is stopped.
async fn crash(net: &Net, id: u64) {
    let (running, disk, seed) = {
        let mut w = net.lock();
        let Some(running) = w.running.remove(&id) else { return };
        let seed = w.rng.as_mut().unwrap().next();
        (running, w.disks[&id].clone(), seed)
    };
    let survivors = match seed % 4 {
        0 => Survivors::None,
        1 => Survivors::All,
        _ => Survivors::Random(seed),
    };
    let after = disk.after_power_loss(survivors);
    net.lock().disks.insert(id, after);
    // The old disk is dead; whatever the stopped instance still tries to write fails.
    let _ = running.raft.shutdown().await;
    net.lock().stats.crashes += 1;
}

// ---------------------------------------------------------------------------
// Clients
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Acked {
    workspace: u64,
    command_id: String,
    seq: u64,
}

fn command(workspace: u64, command_id: &str, n: u64, first_ms: u64) -> Command {
    let mut cmd = Command::batch(
        workspace,
        command_id,
        first_ms,
        vec![
            Op::Append {
                stream: "s".into(),
                event_id: command_id.into(),
                payload: Value::Int(n as i64).encode().unwrap(),
            },
            Op::Put {
                collection: "k".into(),
                id: format!("r{}", n % 5),
                value: Value::Int(n as i64).encode().unwrap(),
            },
        ],
    );
    cmd.principal = "sim".into();
    cmd
}

/// One client: `count` commands, one at a time, retried with the same ID until answered.
async fn client(net: Net, client: u64, count: u64, acked: Arc<Mutex<Vec<Acked>>>) {
    let mut guess = 1 + client % 3;
    for n in 0..count {
        let workspace = WORKSPACES[(n % 2) as usize];
        let command_id = format!("c{client}-{n}");
        let mut attempts = 0;
        loop {
            attempts += 1;
            if attempts > 200 {
                net.lock().stats.unknown += 1;
                break;
            }
            if attempts > 1 {
                net.lock().stats.retried += 1;
                sleep(50 + net.below(100)).await;
            }
            let raft = { net.lock().running.get(&guess).map(|r| r.raft.clone()) };
            let Some(raft) = raft else {
                guess = 1 + net.below(NODES.len() as u64);
                continue;
            };
            let cmd = command(workspace, &command_id, n, 1);
            let r = <SimRuntime as AsyncRuntime>::timeout(Duration::from_millis(2000), raft.client_write(cmd)).await;
            match r {
                Ok(Ok(resp)) => match resp.data {
                    CommandResult::Applied { results } => {
                        let OpResult::Appended { seq, .. } = results[0] else {
                            panic!("unexpected result {results:?}")
                        };
                        let a = Acked { workspace, command_id: command_id.clone(), seq };
                        let mut w = net.lock();
                        w.stats.acked += 1;
                        w.trace.push(format!("ack {command_id} ws{workspace} seq{seq}"));
                        drop(w);
                        acked.lock().unwrap().push(a);
                        break;
                    }
                    other => panic!("command {command_id} was refused: {other:?}"),
                },
                Ok(Err(e)) => {
                    if let Some(f) = e.forward_to_leader() {
                        if let Some(l) = f.leader_id {
                            guess = l;
                            continue;
                        }
                    }
                    guess = 1 + net.below(NODES.len() as u64);
                }
                Err(_) => {
                    // Timed out: outcome unknown. Retry with the same ID, maybe elsewhere.
                    guess = 1 + net.below(NODES.len() as u64);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// One run
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct Outcome {
    trace: Vec<String>,
    stats: Stats,
    /// Final state of each workspace (identical on every node, or the run failed).
    state: BTreeMap<u64, Vec<String>>,
}

/// How hard a run pushes.
#[derive(Clone, Copy)]
struct Shape {
    clients: u64,
    commands_per_client: u64,
    fault_rounds: u64,
}

const SHORT: Shape = Shape { clients: 3, commands_per_client: 15, fault_rounds: 30 };
const LONG: Shape = Shape { clients: 4, commands_per_client: 40, fault_rounds: 120 };

fn run(seed: u64, shape: Shape) -> Result<Outcome, String> {
    let mut rt = SimRuntime::with_seed(seed);
    rt.block_on(run_inner(seed, shape))
}
async fn run_inner(seed: u64, shape: Shape) -> Result<Outcome, String> {
    let net = Net(Arc::new(Mutex::new(World { rng: Some(Rng::new(seed)), ..World::default() })));
    for id in NODES {
        net.lock().disks.insert(id, SimFs::new());
    }
    for id in INITIAL {
        start(&net, id).await?;
    }
    let first = net.lock().running[&1].raft.clone();
    first.initialize(nodes(INITIAL)).await.map_err(|e| e.to_string())?;
    net.lock().possible_voters = BTreeSet::from([BTreeSet::from(INITIAL)]);

    let acked = Arc::new(Mutex::new(Vec::new()));
    let mut clients = Vec::new();
    for c in 0..shape.clients {
        clients.push(SimRuntime::spawn(client(net.clone(), c, shape.commands_per_client, acked.clone())));
    }

    // Faults and membership changes, while the clients run.
    let mut down: BTreeSet<u64> = BTreeSet::new();
    let mut change = None;
    for round in 0..shape.fault_rounds {
        sleep(100 + net.below(300)).await;
        let roll = net.below(100);
        let node = 1 + net.below(NODES.len() as u64);
        let running = net.lock().running.contains_key(&node);
        if roll < 15 && running && down.len() < 2 {
            net.note(format!("round {round}: crash {node}"));
            crash(&net, node).await;
            down.insert(node);
        } else if roll < 35 && !down.is_empty() {
            let back = *down.iter().nth(net.below(down.len() as u64) as usize).unwrap();
            net.note(format!("round {round}: restart {back}"));
            start(&net, back).await.map_err(|e| format!("seed {seed}: node {back} cannot restart: {e}"))?;
            net.lock().stats.restarts += 1;
            down.remove(&back);
        } else if roll < 45 {
            let mut w = net.lock();
            w.stats.partitions += 1;
            for other in NODES {
                if other != node {
                    w.cut.insert((node.min(other), node.max(other)));
                }
            }
            w.trace.push(format!("round {round}: isolate {node}"));
        } else if roll < 52 {
            let other = 1 + (node % NODES.len() as u64);
            let mut w = net.lock();
            w.stats.partitions += 1;
            w.cut.insert((node.min(other), node.max(other)));
            w.trace.push(format!("round {round}: cut {node}-{other}"));
        } else if roll < 70 {
            let mut w = net.lock();
            w.cut.clear();
            w.trace.push(format!("round {round}: heal"));
        } else if roll < 78 && !net.lock().changing {
            if let Some(plan) = plan_change(&net, &down) {
                net.note(format!("round {round}: membership {plan:?}"));
                net.lock().changing = true;
                change = Some(SimRuntime::spawn(change_membership(net.clone(), plan)));
            }
        }
    }

    // Let a membership change in flight finish, heal everything, bring every node that
    // was crashed back, let the clients finish.
    if let Some(h) = change {
        h.await.map_err(|e| format!("membership task failed: {e}"))?;
    }
    net.lock().cut.clear();
    for id in down {
        net.note(format!("final restart {id}"));
        start(&net, id).await.map_err(|e| format!("seed {seed}: node {id} cannot restart: {e}"))?;
    }
    for c in clients {
        c.await.map_err(|e| format!("client failed: {e}"))?;
    }
    settle(&net).await.map_err(|e| format!("seed {seed}: {e}"))?;
    check(&net, &acked.lock().unwrap()).map_err(|e| format!("seed {seed}: {e}"))?;

    let state = {
        let w = net.lock();
        let member = *w.final_voters.iter().next().unwrap();
        WORKSPACES.iter().map(|ws| (*ws, w.running[&member].sm.dump(*ws).unwrap())).collect()
    };
    let rafts: Vec<SimRaft> = net.lock().running.values().map(|r| r.raft.clone()).collect();
    for raft in rafts {
        let _ = raft.shutdown().await;
    }
    let w = net.lock();
    Ok(Outcome { trace: w.trace.clone(), stats: w.stats.clone(), state })
}

// ---------------------------------------------------------------------------
// Membership changes
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Copy)]
enum Plan {
    /// Start `node` on a wiped disk, add it as a learner, then as a voter.
    Add(u64),
    /// Remove voter `node`; once that is confirmed, stop it and wipe its disk.
    Remove(u64),
}

/// A leader as seen from its own metrics: its ID, its handle and the voter sets of its
/// membership (two while joint); then every node that any running node's membership
/// still lists (learners included).
type LeaderView = (u64, SimRaft, Vec<BTreeSet<u64>>, BTreeSet<u64>);

/// The node that leads, if any, with its view of the membership.
///
/// A node's metrics can claim leadership long after it lost it: a node removed from the
/// group hears from nobody again, so it keeps the term and leader it last knew, even
/// across a restart (seed 128: a removed node 1 restarted still saying "leader 1, term 2"
/// while node 5 led in term 8). So a claim counts only from a node that is a voter in
/// its own membership, and the highest term wins.
fn current_leader(net: &Net) -> Option<LeaderView> {
    let w = net.lock();
    let mut best: Option<(u64, LeaderView)> = None;
    let mut listed = BTreeSet::new();
    for (id, r) in &w.running {
        let m = r.raft.metrics().borrow_watched().clone();
        let membership = m.membership_config.membership();
        listed.extend(membership.nodes().map(|(n, _)| *n));
        let configs = membership.get_joint_config().to_vec();
        let voter = configs.iter().any(|c| c.contains(id));
        if m.current_leader == Some(*id) && voter && best.as_ref().is_none_or(|(term, _)| m.current_term > *term) {
            best = Some((m.current_term, (*id, r.raft.clone(), configs, BTreeSet::new())));
        }
    }
    best.map(|(_, (id, raft, configs, _))| (id, raft, configs, listed))
}

/// Choose a change: with three voters add a node that no membership lists, with
/// four remove one. Nothing while a joint configuration is in place or no leader is known.
fn plan_change(net: &Net, down: &BTreeSet<u64>) -> Option<Plan> {
    let (_, _, configs, all) = current_leader(net)?;
    if configs.len() != 1 {
        return None;
    }
    let voters = &configs[0];
    if voters.len() <= 3 {
        let spares: Vec<u64> = NODES.iter().copied().filter(|n| !all.contains(n) && !down.contains(n)).collect();
        (!spares.is_empty()).then(|| Plan::Add(spares[net.below(spares.len() as u64) as usize]))
    } else {
        let v: Vec<u64> = voters.iter().copied().collect();
        Some(Plan::Remove(v[net.below(v.len() as u64) as usize]))
    }
}

/// Run one membership change through whichever node leads, with a timeout. The
/// outcome of a change that times out is unknown: both voter sets stay possible.
async fn change_membership(net: Net, plan: Plan) {
    struct Done(Net);
    impl Drop for Done {
        fn drop(&mut self) {
            self.0.lock().changing = false;
        }
    }
    let _done = Done(net.clone());
    use openraft::impls::ChangeMembers;
    let Some((_, raft, configs, _)) = current_leader(&net) else { return };
    let before = configs[0].clone();
    let timeout = Duration::from_millis(5000);
    let outcome = match plan {
        Plan::Add(node) => {
            // A node joins with an empty disk; anything left from an earlier life is gone.
            let old = net.lock().running.remove(&node);
            if let Some(old) = old {
                let _ = old.raft.shutdown().await;
            }
            net.lock().disks.insert(node, SimFs::new());
            if start(&net, node).await.is_err() {
                return;
            }
            let learner = <SimRuntime as AsyncRuntime>::timeout(
                timeout,
                raft.add_learner(node, openraft::BasicNode::default(), true),
            )
            .await;
            if !matches!(learner, Ok(Ok(_))) {
                // Not a voter whatever happened: no new voter set is possible.
                return;
            }
            let after: BTreeSet<u64> = before.iter().copied().chain([node]).collect();
            let r = <SimRuntime as AsyncRuntime>::timeout(
                timeout,
                raft.change_membership(ChangeMembers::AddVoterIds(BTreeSet::from([node])), false),
            )
            .await;
            (after, matches!(r, Ok(Ok(_))), matches!(r, Ok(Err(ref e)) if e.forward_to_leader().is_some()))
        }
        Plan::Remove(node) => {
            let after: BTreeSet<u64> = before.iter().copied().filter(|n| *n != node).collect();
            let r = <SimRuntime as AsyncRuntime>::timeout(
                timeout,
                raft.change_membership(ChangeMembers::RemoveVoters(BTreeSet::from([node])), false),
            )
            .await;
            let ok = matches!(r, Ok(Ok(_)));
            if ok {
                // Confirmed: the node is out. Stop it and wipe its disk so it can come back
                // later as a new node.
                let old = net.lock().running.remove(&node);
                if let Some(old) = old {
                    let _ = old.raft.shutdown().await;
                }
                net.lock().disks.insert(node, SimFs::new());
            }
            (after, ok, matches!(r, Ok(Err(ref e)) if e.forward_to_leader().is_some()))
        }
    };
    let (after, ok, refused) = outcome;
    let mut w = net.lock();
    if ok {
        match plan {
            Plan::Add(_) => w.stats.members_added += 1,
            Plan::Remove(_) => w.stats.members_removed += 1,
        }
        w.trace.push(format!("membership {plan:?} done: {after:?}"));
        w.possible_voters = BTreeSet::from([after]);
    } else if !refused {
        // Timed out or failed without a clear refusal: it may have happened.
        w.stats.membership_unknown += 1;
        w.trace.push(format!("membership {plan:?} unknown"));
        w.possible_voters.insert(after);
    }
}

/// Wait until a leader commits a no-op write and every voter has applied up to it.
/// Records the final voter set, and starts any voter that is not running.
async fn settle(net: &Net) -> Result<(), String> {
    for attempt in 0..200 {
        sleep(200).await;
        let Some((_, leader, configs, _)) = current_leader(net) else { continue };
        let barrier = Command::batch(1, format!("settle-{attempt}"), 1, vec![]);
        let Ok(Ok(resp)) =
            <SimRuntime as AsyncRuntime>::timeout(Duration::from_secs(2), leader.client_write(barrier)).await
        else {
            continue;
        };
        if configs.len() != 1 {
            continue;
        }
        let voters = configs[0].clone();
        let index = resp.log_id.index;
        let missing: Vec<u64> = voters.iter().copied().filter(|v| !net.lock().running.contains_key(v)).collect();
        for v in missing {
            start(net, v).await?;
        }
        for _ in 0..100 {
            let all = {
                let w = net.lock();
                voters.iter().all(|v| w.running[v].sm.last_applied().is_some_and(|l| l.index >= index))
            };
            if all {
                net.lock().final_voters = voters;
                return Ok(());
            }
            sleep(100).await;
        }
    }
    let w = net.lock();
    let nodes: Vec<String> = w
        .running
        .iter()
        .map(|(id, r)| {
            let m = r.raft.metrics().borrow_watched().clone();
            format!(
                "node {id}: term {} leader {:?} applied {:?} membership {:?}",
                m.current_term,
                m.current_leader,
                m.last_applied.map(|l| l.index),
                m.membership_config.membership()
            )
        })
        .collect();
    let recent: Vec<&String> = w.trace.iter().rev().take(15).rev().collect();
    Err(format!(
        "the group did not settle after healing: {nodes:#?}; possible voters {:?}; recent {recent:#?}",
        w.possible_voters
    ))
}

fn check(net: &Net, acked: &[Acked]) -> Result<(), String> {
    let w = net.lock();
    // 0. the membership is one the acknowledged changes allow.
    if !w.possible_voters.contains(&w.final_voters) {
        return Err(format!("final voters {:?}, expected one of {:?}", w.final_voters, w.possible_voters));
    }
    let members: Vec<u64> = w.final_voters.iter().copied().collect();
    // 2. replicas agree.
    for ws in WORKSPACES {
        let dumps: Vec<(u64, Vec<String>)> =
            members.iter().map(|id| (*id, w.running[id].sm.dump(ws).unwrap())).collect();
        for (id, d) in &dumps[1..] {
            if *d != dumps[0].1 {
                let diff: Vec<&String> = d.iter().filter(|l| !dumps[0].1.contains(l)).take(5).collect();
                return Err(format!("workspace {ws}: node {id} differs from node {}: {diff:?}", dumps[0].0));
            }
        }
    }
    let sm = &w.running[&members[0]].sm;
    // 1. every acknowledged command is at the position its acknowledgement reported.
    for a in acked {
        let event = sm
            .view(a.workspace, |tx| tx.events("s", a.seq - 1, 1))
            .map_err(|e| e.to_string())?
            .and_then(|mut v| v.pop());
        match event {
            Some(e) if e.seq == a.seq && e.event_id == a.command_id => {}
            other => return Err(format!("acknowledged {a:?} is not in the state; found {other:?}")),
        }
    }
    // 3. nothing invented, nothing twice.
    for ws in WORKSPACES {
        let events = sm.view(ws, |tx| tx.events("s", 0, 100_000)).map_err(|e| e.to_string())?.unwrap_or_default();
        let mut seen = BTreeSet::new();
        for e in &events {
            let valid = e.event_id.starts_with('c') && e.event_id[1..].split_once('-').is_some();
            if !valid {
                return Err(format!("workspace {ws}: event {} was never sent", e.event_id));
            }
            if !seen.insert(e.event_id.clone()) {
                return Err(format!("workspace {ws}: {} took effect twice", e.event_id));
            }
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

fn run_seeds(seeds: impl Iterator<Item = u64>, shape: Shape) {
    let mut failures = Vec::new();
    let mut total = Stats::default();
    let mut runs = 0;
    for seed in seeds {
        runs += 1;
        match run(seed, shape) {
            Ok(o) => {
                let s = o.stats;
                total.messages += s.messages;
                total.dropped += s.dropped;
                total.reply_lost += s.reply_lost;
                total.duplicated += s.duplicated;
                total.crashes += s.crashes;
                total.restarts += s.restarts;
                total.partitions += s.partitions;
                total.snapshots_sent += s.snapshots_sent;
                total.acked += s.acked;
                total.retried += s.retried;
                total.unknown += s.unknown;
                total.members_added += s.members_added;
                total.members_removed += s.members_removed;
                total.membership_unknown += s.membership_unknown;
            }
            Err(e) => failures.push(e),
        }
    }
    println!("{runs} seeds, {} failed. Totals: {total:?}", failures.len());
    assert!(failures.is_empty(), "{} of {runs} seeds failed:\n{failures:#?}", failures.len());
}

/// Default run: 12 seeds, short. `DRIPLY_SIM_SEEDS=a..b` picks other seeds.
#[test]
fn a_faulty_network_and_crashing_nodes_lose_no_acknowledged_write() {
    let range = std::env::var("DRIPLY_SIM_SEEDS").ok().and_then(|s| {
        let (a, b) = s.split_once("..")?;
        Some(a.parse::<u64>().ok()?..b.parse::<u64>().ok()?)
    });
    run_seeds(range.unwrap_or(0..12), SHORT);
}

/// Long run: 200 seeds, longer workloads. `cargo test -p driply-server --test simulation -- --ignored`.
#[test]
#[ignore = "long simulation run, minutes"]
fn long_simulation_run() {
    run_seeds(1000..1200, LONG);
}

#[test]
fn the_same_seed_gives_the_same_run() {
    let a = run(7, SHORT).unwrap();
    let b = run(7, SHORT).unwrap();
    assert!(a.stats.crashes + a.stats.partitions > 0, "the run had faults: {:?}", a.stats);
    assert_eq!(a.trace, b.trace, "same seed, different history");
    assert_eq!(a.state, b.state, "same seed, different final state");
    let c = run(8, SHORT).unwrap();
    assert_ne!(a.trace, c.trace, "a different seed gives a different run");
}

/// Regression, seed 128: node 1 is removed (the change times out, but commits), then
/// crashes and restarts. Nobody talks to a removed node, so its metrics still say it
/// leads in term 2 while node 5 leads in term 8. Settling once went to node 1 forever
/// and the run failed with "the group did not settle". A stale claim must not count.
#[test]
fn a_removed_node_that_still_claims_to_lead_is_not_taken_for_the_leader() {
    let o = run(128, SHORT).unwrap();
    let removed_1 = o.trace.iter().position(|t| t.contains("membership Remove(1)"));
    let restarted_1 = o.trace.iter().rposition(|t| t.ends_with("restart 1"));
    assert!(
        matches!((removed_1, restarted_1), (Some(r), Some(s)) if r < s),
        "seed 128 no longer removes node 1 and restarts it: {:#?}",
        o.trace
    );
}

/// The checker must catch a lost write. A run whose state machine silently drops a
/// workspace's file on restart must fail check 1 or 2.
#[test]
fn the_checker_notices_a_lost_acknowledged_write() {
    let mut rt = SimRuntime::with_seed(3);
    let result: Result<(), String> = rt.block_on(async {
        let net = Net(Arc::new(Mutex::new(World { rng: Some(Rng::new(3)), ..World::default() })));
        for id in INITIAL {
            net.lock().disks.insert(id, SimFs::new());
            start(&net, id).await?;
        }
        net.lock().possible_voters = BTreeSet::from([BTreeSet::from(INITIAL)]);
        let first = net.lock().running[&1].raft.clone();
        first.initialize(nodes(INITIAL)).await.map_err(|e| e.to_string())?;
        let acked = Arc::new(Mutex::new(Vec::new()));
        client(net.clone(), 0, 5, acked.clone()).await;
        settle(&net).await?;
        check(&net, &acked.lock().unwrap())?;
        // Now forge a loss: claim an acknowledgement at a position nothing occupies.
        let mut forged = acked.lock().unwrap().clone();
        forged.push(Acked { workspace: 1, command_id: "c0-99".into(), seq: 1000 });
        match check(&net, &forged) {
            Err(_) => Ok(()),
            Ok(()) => Err("the checker accepted a lost write".into()),
        }
    });
    result.unwrap();
}

fn nodes(ids: impl IntoIterator<Item = u64>) -> BTreeMap<u64, openraft::BasicNode> {
    ids.into_iter().map(|id| (id, openraft::BasicNode::default())).collect()
}
