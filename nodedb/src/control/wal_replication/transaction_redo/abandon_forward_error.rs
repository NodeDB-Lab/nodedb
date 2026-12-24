// SPDX-License-Identifier: BUSL-1.1

//! Why no member of a group took a forwarded stream abandon.

use nodedb_cluster::ClusterError;

/// One member did not answer an offer.
#[derive(Debug, thiserror::Error)]
pub(super) enum MemberError {
    #[error("unexpected reply {reply}")]
    UnexpectedReply { reply: String },
    #[error(transparent)]
    Transport(#[from] ClusterError),
    #[error("no answer in time")]
    TimedOut,
}

/// The offer ended with no leader. The last answer names the reason.
#[derive(Debug, thiserror::Error)]
pub(super) enum OfferError {
    #[error("the routing table names no other member")]
    NoOtherMember,
    #[error("node {member}: {message}")]
    Refused { member: u64, message: String },
    #[error("node {member}: {source}")]
    Unreachable { member: u64, source: MemberError },
    #[error("the attempt ran out of time")]
    OutOfTime,
}

/// A forwarded abandon that no leader of its group took.
#[derive(Debug, thiserror::Error)]
#[error("redo stream abandon: no leader of raft group {group_id} took it: {source}")]
pub(super) struct AbandonNotTaken {
    pub group_id: u64,
    pub source: OfferError,
}

impl From<AbandonNotTaken> for crate::Error {
    fn from(error: AbandonNotTaken) -> Self {
        Self::Dispatch {
            detail: error.to_string(),
        }
    }
}
