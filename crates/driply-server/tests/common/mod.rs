//! Helpers shared by the crash tests and the simulation.

#![allow(dead_code)]

pub mod simfs;

use driply_core::Value;
use driply_server::{Command, LogId, Op};
use openraft::alias::{EntryOf, VoteOf};
use openraft::entry::RaftEntry;
use openraft::impls::leader_id_adv::LeaderId;
use openraft::vote::RaftLeaderId;

pub type Entry = EntryOf<driply_server::TypeConfig>;
pub type Vote = VoteOf<driply_server::TypeConfig>;

pub fn log_id(term: u64, node: u64, index: u64) -> LogId {
    LogId::new(LeaderId::new(term, node), index)
}

pub fn vote(term: u64, node: u64) -> Vote {
    openraft::impls::Vote::new(term, node)
}

pub fn put(collection: &str, id: &str, n: i64) -> Op {
    Op::Put { collection: collection.into(), id: id.into(), value: Value::Int(n).encode().unwrap() }
}

pub fn entry(term: u64, index: u64, cmd: Command) -> Entry {
    Entry::new_normal(log_id(term, 1, index), cmd)
}

/// A small xorshift generator: seeded, reproducible, no dependency.
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    pub fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E37_79B9_7F4A_7C15).wrapping_add(0x2545_F491_4F6C_DD1D) | 1)
    }
    pub fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    pub fn below(&mut self, n: u64) -> u64 {
        self.next() % n.max(1)
    }
    /// True with probability `percent`/100.
    pub fn chance(&mut self, percent: u64) -> bool {
        self.below(100) < percent
    }
}

/// The server key every simulated and crash-tested node derives its file keys from: these
/// tests run with encryption at rest on, as a real node does.
pub const MASTER_KEY: [u8; 32] = [0x33; 32];

pub fn keys() -> driply_server::at_rest::AtRest {
    driply_server::at_rest::AtRest::from_master(&MASTER_KEY)
}

pub fn open_sm(
    vfs: std::sync::Arc<dyn driply_server::vfs::Vfs>,
    dir: &std::path::Path,
) -> std::io::Result<driply_server::GroupStateMachine> {
    driply_server::GroupStateMachine::open_on(vfs, dir, keys())
}

pub fn open_log(
    vfs: &dyn driply_server::vfs::Vfs,
    path: &std::path::Path,
) -> std::io::Result<driply_server::RedbLogStore> {
    driply_server::RedbLogStore::open_on(vfs, path, &keys())
}
