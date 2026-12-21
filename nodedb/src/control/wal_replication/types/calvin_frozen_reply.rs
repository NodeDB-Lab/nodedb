// SPDX-License-Identifier: BUSL-1.1

//! The frozen `RETURNING` replies of one Calvin slice, as its data-group log
//! carries them. A slice that holds a `RETURNING` contract answers its
//! coordinator with the encoded [`CalvinFrozenReply`].
//!
//! The slice's leader evaluates the contract's lists before it votes, and
//! proposes the result as a `ReplicatedWrite::CalvinFrozenReply` entry. It
//! votes only once the entry applied. Every replica stores the first copy
//! of the entry, keyed by the txn, and the slice's install answers it. So
//! every replica answers the same bytes, and no replica evaluates again.

/// One sequence change a frozen evaluation made, and the value it returned.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum FrozenSequenceEffect {
    /// `nextval(name)` returned `value`. The writer's session takes it as
    /// its `currval` of `name`.
    Nextval { name: String, value: i64 },
    /// `setval(name, ..)` returned `value`.
    Setval { name: String, value: i64 },
}

impl FrozenSequenceEffect {
    /// The sequence the effect changed, and the value it left as `currval`.
    pub fn name_value(&self) -> (&str, i64) {
        match self {
            Self::Nextval { name, value } | Self::Setval { name, value } => (name, *value),
        }
    }
}

/// The lines a timeseries ingest plan rejected, which its reply reports
/// beside its rows.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct FrozenRejection {
    pub collection: String,
    pub lines: u64,
}

/// The frozen reply of one `RETURNING` plan.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct FrozenPlanReply {
    /// The plan's index in the class's plan batch.
    pub plan_index: u32,
    /// The final rows, a `RowsPayload` of typed cells.
    pub payload: Vec<u8>,
    /// The wire name of each column's type, parallel to the payload's
    /// columns. See `DdlColType::wire_name`.
    pub column_types: Vec<String>,
    /// The `nextval` and `setval` results of the evaluation, in invocation
    /// order.
    pub sequence_effects: Vec<FrozenSequenceEffect>,
    /// The lines the plan rejected, for a timeseries ingest that rejected
    /// any.
    pub rejected: Option<FrozenRejection>,
}

/// The sequence changes one frozen plan made, or its refusal, as a
/// participant sends them to a participant whose evaluation follows the
/// plan.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct PlanSequenceEffects {
    /// The plan's index in the class's plan batch.
    pub plan_index: u32,
    /// The plan's `nextval` and `setval` results, in invocation order.
    /// Empty when `refused`.
    pub effects: Vec<FrozenSequenceEffect>,
    /// Whether the participant voted abort before the plan was stored. A
    /// participant that follows the plan then votes abort at once: the txn
    /// cannot commit.
    pub refused: bool,
}

/// The frozen replies of every local `RETURNING` plan of Calvin txn
/// `(epoch, position)` on `vshard`, ascending by plan index.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct CalvinFrozenReply {
    pub epoch: u64,
    pub position: u32,
    pub vshard: u32,
    pub plans: Vec<FrozenPlanReply>,
}

impl CalvinFrozenReply {
    /// The reply as the bytes a stored row holds.
    pub fn to_bytes(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(self).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("calvin frozen reply: {e}"),
        })
    }

    /// The reply `bytes` encode.
    pub fn from_bytes(bytes: &[u8]) -> crate::Result<Self> {
        zerompk::from_msgpack(bytes).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("calvin frozen reply: {e}"),
        })
    }

    /// Whether this reply holds a plan at `plan_index`.
    pub fn holds_plan(&self, plan_index: u32) -> bool {
        self.plans.iter().any(|plan| plan.plan_index == plan_index)
    }

    /// The reply a stored row holds once `later`, another copy of this
    /// txn's reply on this vShard, applies over this one. A leader that
    /// evaluates its plans in rounds proposes each round's copy with every
    /// stored plan in it. `later` extends the row when it holds every plan
    /// the row holds, unchanged, and more. Any other copy changes nothing:
    /// `None`. Every replica applies the copies in log order, so every
    /// replica keeps the same row.
    pub fn extended_by(&self, later: &Self) -> Option<Self> {
        let same_txn =
            (self.epoch, self.position, self.vshard) == (later.epoch, later.position, later.vshard);
        let keeps_every_plan = self
            .plans
            .iter()
            .all(|held| later.plans.iter().any(|plan| plan == held));
        (same_txn && keeps_every_plan && later.plans.len() > self.plans.len())
            .then(|| later.clone())
    }

    /// The union of `replies`, the frozen replies of one txn's participants:
    /// every plan of each, in statement order. That is ascending by plan
    /// index, and ascending by vShard within one plan index, as a plan that
    /// spans vShards answers each one's rows. The union's `vshard` is its
    /// lowest participant. `None` for no reply. Replies of two txns fail.
    pub fn union(mut replies: Vec<Self>) -> crate::Result<Option<Self>> {
        replies.sort_by_key(|reply| reply.vshard);
        let mut replies = replies.into_iter();
        let Some(mut union) = replies.next() else {
            return Ok(None);
        };
        for reply in replies {
            if (reply.epoch, reply.position) != (union.epoch, union.position) {
                return Err(crate::Error::Internal {
                    detail: format!(
                        "calvin RETURNING: the frozen replies of txns ({}, {}) and ({}, {}) \
                         answer one statement",
                        union.epoch, union.position, reply.epoch, reply.position
                    ),
                });
            }
            union.plans.extend(reply.plans);
        }
        // A stable sort keeps the vShard order within one plan index.
        union.plans.sort_by_key(|plan| plan.plan_index);
        Ok(Some(union))
    }
}

#[cfg(test)]
#[path = "calvin_frozen_reply_tests.rs"]
mod tests;
