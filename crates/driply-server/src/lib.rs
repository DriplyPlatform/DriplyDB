//! driply-server, milestone S1 (pilot): a replicated DriplyDB server.
//!
//! What is here:
//! - [`Command`]: the replicated command, and [`state_machine::apply_command`], which
//!   runs one command in one `driply_core::WriteTxn`, with command IDs kept 24 hours.
//! - [`RedbLogStore`]: OpenRaft's log, vote and purge marker in one redb file.
//! - [`GroupStateMachine`]: several workspace databases behind one Raft group, with
//!   snapshots built by `Db::backup` and installed by switching a directory. Workspace 0
//!   holds the system state: API tokens and the replicated audit chain ([`system`]).
//! - [`vfs`]: every file operation behind one trait, so tests can cut the power at any
//!   of them and the simulation can run whole clusters on simulated disks.
//! - [`Types`]: OpenRaft's type configuration, generic over the async runtime, so the
//!   same code runs on tokio and on OpenRaft's deterministic simulated runtime.
//! - [`inproc`]: an in-process network for tests.
//! - [`proto`], [`tls`], [`transport`], [`auth`], [`audit`], [`service`], [`node`]: the
//!   gRPC server and node-to-node transport over TLS 1.3, tokens, roles and audit.
//!
//! What is not here: see docs/server-design.md, section 15.
//!
//! All storage calls are synchronous and run directly inside the async trait methods.
//! The server must move them to a blocking thread per group (ADR 0005, decision 2).

#![forbid(unsafe_code)]

pub mod at_rest;
pub mod audit;
pub mod auth;
pub mod codec;
pub mod command;
pub mod inproc;
pub mod log_store;
pub mod node;
pub mod proto;
pub mod search;
pub mod service;
pub mod state_machine;
pub mod system;
pub mod tls;
pub mod transport;
pub mod types;
pub mod vfs;

pub use command::{
    Command, CommandResult, Op, OpResult, ReadCheck, Role, COMMAND_RETENTION_MS, COMMAND_VERSION, SYSTEM_WORKSPACE,
};
pub use log_store::RedbLogStore;
pub use state_machine::{GroupStateMachine, SnapshotFile};
pub use types::{TypeConfig, Types};

/// A Raft handle for a Driply group, on tokio.
pub type DriplyRaft = openraft::Raft<TypeConfig, GroupStateMachine>;
/// Log position (term, node, index) of an entry.
pub type LogId = openraft::alias::LogIdOf<TypeConfig>;

pub(crate) fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
