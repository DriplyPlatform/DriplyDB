//! OpenRaft's type configuration for a Driply group, generic over the async runtime.
//!
//! The server runs on tokio ([`TypeConfig`]). The deterministic simulation runs the very
//! same log store, state machine and Raft code on OpenRaft's simulated runtime
//! (`openraft-rt-sim`) by naming `Types<SimRuntime>` instead. Every other type here is
//! OpenRaft's default from `declare_raft_types!`, written out by hand only because that
//! macro cannot declare a generic type. Log IDs, entries, votes and memberships do not
//! depend on the runtime, so the stores need no generics of their own.

use crate::{Command, CommandResult};
use openraft::impls;
use openraft::vote::RaftLeaderId;
use openraft::{AsyncRuntime, OptionalSend, RaftTypeConfig};
use std::cmp::Ordering;
use std::fmt;
use std::marker::PhantomData;

/// The type configuration of a Driply group on runtime `RT`.
pub struct Types<RT>(PhantomData<fn() -> RT>);

/// The configuration the server uses: tokio.
pub type TypeConfig = Types<openraft::TokioRuntime>;

type LeaderIdT = impls::leader_id_adv::LeaderId<u64, u64>;
type MembershipT = impls::Membership<u64, openraft::BasicNode>;

impl<RT: AsyncRuntime> RaftTypeConfig for Types<RT> {
    type D = Command;
    type R = CommandResult;
    type NodeId = u64;
    type Node = openraft::BasicNode;
    type Term = u64;
    type LeaderId = LeaderIdT;
    type Vote = impls::Vote<LeaderIdT>;
    type Membership = MembershipT;
    type MembershipEdit = impls::ChangeMembers<u64, openraft::BasicNode>;
    type Payload = impls::EntryPayload<Command, MembershipT>;
    type Entry = impls::Entry<<LeaderIdT as RaftLeaderId>::Committed, Self::Payload>;
    type AsyncRuntime = RT;
    type Responder<T>
        = impls::ProgressResponder<Self, T>
    where
        T: OptionalSend + 'static;
    type Batch<T>
        = impls::InlineBatch<T>
    where
        T: OptionalSend + 'static;
    type ErrorSource = impls::BoxedErrorSource;
}

// The traits RaftTypeConfig asks for. Derives would demand the same of `RT`, which a
// runtime does not offer; a marker type is equal to itself and nothing else.
impl<RT> fmt::Debug for Types<RT> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Types")
    }
}
impl<RT> Clone for Types<RT> {
    fn clone(&self) -> Self {
        *self
    }
}
impl<RT> Copy for Types<RT> {}
impl<RT> Default for Types<RT> {
    fn default() -> Self {
        Types(PhantomData)
    }
}
impl<RT> PartialEq for Types<RT> {
    fn eq(&self, _: &Self) -> bool {
        true
    }
}
impl<RT> Eq for Types<RT> {}
impl<RT> PartialOrd for Types<RT> {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl<RT> Ord for Types<RT> {
    fn cmp(&self, _: &Self) -> Ordering {
        Ordering::Equal
    }
}
