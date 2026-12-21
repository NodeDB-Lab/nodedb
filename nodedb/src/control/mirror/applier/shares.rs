// SPDX-License-Identifier: BUSL-1.1

//! How one source entry maps onto the mirror's groups, and what a cut raises.

use std::collections::BTreeMap;

use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};

/// The odd step between two groups' share keys.
const SHARE_KEY_STEP: u64 = 0x9E37_79B9_7F4A_7C15;

/// Split an entry that names its group's vShards along the mirror's groups: a
/// tenant purge or a retention drop. The source lists its own group's vShards,
/// and each mirror group takes its share at this log position.
///
/// A vShard belongs to one source group, so each share keeps its place against
/// every other write of its vShards. Each share of a split takes its own key, and
/// a re-proposal of that share derives the same one.
pub(super) fn split_by_mirror_group(
    entry: &ReplicatedEntry,
    group_of: impl Fn(u32) -> crate::Result<u64>,
) -> crate::Result<Vec<ReplicatedEntry>> {
    let vshards = match &entry.write {
        ReplicatedWrite::TenantPurge { vshards, .. }
        | ReplicatedWrite::RetentionDrop { vshards, .. } => vshards,
        _ => return Ok(vec![entry.clone()]),
    };
    let mut shares: BTreeMap<u64, Vec<u32>> = BTreeMap::new();
    for vshard in vshards {
        shares.entry(group_of(*vshard)?).or_default().push(*vshard);
    }
    if shares.len() <= 1 {
        return Ok(vec![entry.clone()]);
    }
    Ok(shares
        .into_iter()
        .filter_map(|(group, vshards)| {
            let mut share = entry.clone();
            share.vshard_id = vshards.first().copied()?;
            share.idempotency_key = entry
                .idempotency_key
                .wrapping_add(group.wrapping_mul(SHARE_KEY_STEP))
                | 1;
            // The clone holds the rest of the entry. Only the vShards differ.
            if let ReplicatedWrite::TenantPurge {
                vshards: shared, ..
            }
            | ReplicatedWrite::RetentionDrop {
                vshards: shared, ..
            } = &mut share.write
            {
                *shared = vshards;
            }
            Some(share)
        })
        .collect())
}

/// The surrogate floor a cut needs: its mark's high-water mark, or a key the
/// cut binds above it. A bind the mark's node has not seen reaches the mirror
/// in the same cut.
pub(super) fn surrogate_floor<'e>(
    mark: u32,
    entries: impl Iterator<Item = &'e ReplicatedEntry>,
) -> u32 {
    entries
        .filter_map(|entry| match &entry.write {
            ReplicatedWrite::SurrogateBind { binds, .. } => {
                binds.iter().map(|(_, surrogate)| *surrogate).max()
            }
            _ => None,
        })
        .fold(mark, u32::max)
}

#[cfg(test)]
#[path = "shares_tests.rs"]
mod tests;
