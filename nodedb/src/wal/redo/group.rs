// SPDX-License-Identifier: BUSL-1.1

//! The record group of one write.
//!
//! A write that stores rows its apply decides journals them after apply, in
//! one or more `WriteGroup` part records. Every part names the write's
//! origin: the write's forward record, which an announcing `WriteGroup`
//! record follows, or the opening `WriteGroup` record the write appended
//! before dispatch. A group is whole when every part it announced is present.
//! A point-in-time restore keeps a group only whole (see
//! [`GroupMembership`]). Boot settles every group the log shows broken before
//! any replay: it journals the parts the core stored beside the write's
//! effects, or cancels a write whose effects never became durable (see
//! `crate::bootstrap::write_group_settle`). Restart replay then applies every
//! record present.
//!
//! The Event Plane names every event of the write by the origin's LSN, on the
//! live path and in WAL catch-up alike.

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

use super::RedoSubRecord;

/// Where one `WriteGroup` record sits in its write's group.
///
/// Part `0` starts a group. With origin `0` it is the opening record, whose
/// own LSN is the origin. With any other origin and `parts` `0` it announces
/// the group of the forward record at that LSN, and carries no rows. Every
/// group starts with one of the two, so a group whose parts never arrived
/// shows in the stream. Part `0` with another origin and `parts` `n > 0` is
/// the `n`th continuation of a committed transaction record at the origin.
/// Announcements and continuations are members of the group, never parts.
///
/// A committed transaction record that journals no rows after apply is whole
/// at append: no announcement follows it and no part. Split over the WAL
/// record limit, each of its continuations names the continuation count in
/// `closed`, and the group is whole once the last continuation is present.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct WriteGroup {
    /// LSN of the group's origin record. `0` on the opening record, whose
    /// own LSN is the origin.
    pub origin: u64,
    /// `0` on the opening record, `1..=parts` on the parts.
    pub part: u32,
    /// How many parts the write appended. `0` on the opening record.
    pub parts: u32,
    /// On a continuation of a record whole at append: how many continuations
    /// the record has. `0` on every other record.
    pub closed: u32,
}

impl WriteGroup {
    /// The descriptor of a group's opening record.
    pub const OPENING: Self = Self {
        origin: 0,
        part: 0,
        parts: 0,
        closed: 0,
    };

    /// Part `part` of `parts` of the group at `origin`.
    pub fn part_of(origin: u64, part: u32, parts: u32) -> Self {
        Self {
            origin,
            part,
            parts,
            closed: 0,
        }
    }

    /// The record that announces the group of the forward record at `origin`.
    pub fn announcing(origin: u64) -> Self {
        Self::part_of(origin, 0, 0)
    }

    /// The `index`th continuation (from 1) of the committed transaction
    /// record at `origin`: more of its sub-records, in order. Parts follow
    /// the record.
    pub fn continuing(origin: u64, index: u32) -> Self {
        Self::part_of(origin, 0, index)
    }

    /// The `index`th of the `count` continuations of the committed
    /// transaction record at `origin`, a record whole at append.
    pub fn continuing_closed(origin: u64, index: u32, count: u32) -> Self {
        Self {
            closed: count,
            ..Self::continuing(origin, index)
        }
    }

    /// Whether this record is a continuation, and of a record whole at
    /// append, its index and the continuation count.
    pub fn closed_continuation(&self) -> Option<(u32, u32)> {
        (self.opens() && self.origin != 0 && self.closed > 0).then_some((self.parts, self.closed))
    }

    /// Whether this record starts its group: the opening record, or the
    /// announcement of a forward origin.
    pub fn opens(&self) -> bool {
        self.part == 0
    }

    /// The origin LSN of the group a record at `lsn` belongs to.
    pub fn origin_at(&self, lsn: u64) -> u64 {
        if self.opens() && self.origin == 0 {
            lsn
        } else {
            self.origin
        }
    }
}

/// The payload of a `WriteGroup` WAL record.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct WriteGroupRecord {
    /// Schema witnesses shared by the installed rows in this part.
    pub schemas: Vec<nodedb_physical::physical_plan::StorageMode>,
    pub group: WriteGroup,
    /// Engine-native sub-records, applied in order on replay, in the payload
    /// shape each engine's own per-op record uses.
    pub ops: Vec<RedoSubRecord>,
    /// `Some` on a continuation of a committed transaction record too large
    /// for one WAL record: the row metadata its events read (see
    /// [`super::continuation`]).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub redo: Option<super::continuation::ContinuedRedo>,
}

impl WriteGroupRecord {
    pub fn to_bytes(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(self).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("write group record encode: {e}"),
        })
    }

    pub fn from_bytes(bytes: &[u8]) -> crate::Result<Self> {
        zerompk::from_msgpack(bytes).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("write group record decode: {e}"),
        })
    }
}

/// The groups a stream of `WriteGroup` records names, and which of them are
/// whole at a cut.
#[derive(Debug, Default)]
pub struct GroupMembership {
    groups: BTreeMap<u64, GroupSeen>,
}

#[derive(Debug, Default)]
struct GroupSeen {
    /// The part count the group's parts announce.
    parts: Option<u32>,
    /// `(part number, LSN)` of every part seen.
    seen: BTreeSet<(u32, u64)>,
    /// LSNs of the group's announcements and continuations.
    members: BTreeSet<u64>,
    /// On a record whole at append: the continuation count, and the LSN of
    /// the last continuation when seen.
    closed: Option<(u32, Option<u64>)>,
}

impl GroupSeen {
    /// Whether the group is whole at or below `through`: every announced
    /// part is present, or the record is whole at append and its last
    /// continuation is present.
    fn whole_through(&self, through: u64) -> bool {
        if let Some((_, last)) = self.closed {
            return last.is_some_and(|lsn| lsn <= through);
        }
        self.parts.is_some_and(|parts| {
            (1..=parts).all(|part| {
                self.seen
                    .iter()
                    .any(|(number, lsn)| *number == part && *lsn <= through)
            })
        })
    }
}

impl GroupMembership {
    /// Record the `WriteGroup` record at `lsn` with descriptor `group`.
    pub fn observe(&mut self, lsn: u64, group: WriteGroup) {
        let origin = group.origin_at(lsn);
        let seen = self.groups.entry(origin).or_default();
        if !group.opens() {
            seen.parts = Some(seen.parts.map_or(group.parts, |n| n.max(group.parts)));
            seen.seen.insert((group.part, lsn));
        } else if lsn != origin {
            seen.members.insert(lsn);
        }
        if let Some((index, count)) = group.closed_continuation() {
            let last = seen.closed.and_then(|(_, last)| last);
            seen.closed = Some((count, if index == count { Some(lsn) } else { last }));
        }
    }

    /// The LSNs at or below `through` of every group that is not whole at or
    /// below `through`: a part announced but missing, or a part above
    /// `through`. A group the stream shows only by its opening record or its
    /// announcement, with no part, is not whole either. A record whole at
    /// append is not whole while its last continuation is above `through`.
    pub fn broken_through(&self, through: u64) -> Vec<u64> {
        let mut broken = Vec::new();
        for (&origin, group) in &self.groups {
            let whole = group.whole_through(through);
            if whole {
                continue;
            }
            if origin <= through {
                broken.push(origin);
            }
            broken.extend(
                group
                    .seen
                    .iter()
                    .map(|(_, lsn)| *lsn)
                    .chain(group.members.iter().copied())
                    .filter(|lsn| *lsn <= through),
            );
        }
        broken.sort_unstable();
        broken.dedup();
        broken
    }
}

#[cfg(test)]
#[path = "group_tests.rs"]
mod tests;
