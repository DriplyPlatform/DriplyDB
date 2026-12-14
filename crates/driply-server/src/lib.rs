//! driply-server, milestone S0: the OpenRaft fit check.
//!
//! This is a spike, not the server. It answers one question from
//! `docs/adr/0005-server-architecture.md`: can an OpenRaft group drive a set of
//! `driply-core` workspace databases, with the Raft log kept in a redb file?
//!
//! What is here:
//! - [`Command`]: the replicated command, and [`state_machine::apply_command`], which
//!   runs one command in one `driply_core::WriteTxn`.
//! - [`RedbLogStore`]: OpenRaft's log, vote and purge marker in one redb file.
//! - [`GroupStateMachine`]: several workspace databases behind one Raft group, with
//!   snapshots built from `Db::backup` and installed by switching a directory.
//! - [`inproc`]: an in-process "network" and node harness used by the tests.
//!
//! What is not here: gRPC, TLS, tokens, roles, audit, interactive transaction sessions,
//! routing, moves, limits. See `docs/server-design.md`.
//!
//! All storage calls are synchronous and run directly inside the async trait methods.
//! That is acceptable for a spike on a multi-threaded runtime; the server must move
//! them to blocking threads (ADR 0005, decision 2).

#![forbid(unsafe_code)]

pub mod command;
pub mod inproc;
pub mod log_store;
pub mod state_machine;

pub use command::{Command, CommandResult, Op, OpResult, ReadCheck, COMMAND_VERSION};
pub use log_store::RedbLogStore;
pub use state_machine::{GroupStateMachine, SnapshotFile};

openraft::declare_raft_types!(
    /// OpenRaft type configuration for a Driply group. Everything not named here is
    /// OpenRaft's default: `u64` node IDs and terms, its own entry, vote and membership
    /// types, and the tokio runtime.
    pub TypeConfig:
        D = Command,
        R = CommandResult,
        Node = (),
);

/// A Raft handle for a Driply group.
pub type DriplyRaft = openraft::Raft<TypeConfig, GroupStateMachine>;
/// Log position (term, node, index) of an entry.
pub type LogId = openraft::alias::LogIdOf<TypeConfig>;

pub(crate) fn io_err(e: impl std::fmt::Display) -> std::io::Error {
    std::io::Error::other(e.to_string())
}
