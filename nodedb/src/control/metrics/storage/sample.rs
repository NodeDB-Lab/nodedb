// SPDX-License-Identifier: BUSL-1.1

//! One storage sample: read this node's share of stored bytes and publish it.
//!
//! The share counts the vShards this node leads, split by the Raft group of
//! each vShard. The aggregator turns every node's share into the cluster
//! total.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use crate::control::state::SharedState;

use super::led_vshards::{LedSet, led_vshards};
use super::query::{VShardTotals, query_local_storage_bytes};
use super::shares::{GroupTotals, StorageShare};

/// How long every core has to answer one sample.
const STORAGE_QUERY_DEADLINE: Duration = Duration::from_secs(10);

/// Read this node's share of stored bytes and publish it to
/// `state.storage_shares`. Returns the published share.
pub async fn sample_storage(state: &SharedState) -> crate::Result<Arc<StorageShare>> {
    let led = led_vshards(state);
    let totals = query_local_storage_bytes(
        state,
        led.vshards.clone(),
        Instant::now() + STORAGE_QUERY_DEADLINE,
    )
    .await?;
    let groups = split_by_group(&led, totals)?;
    let share = Arc::new(StorageShare {
        groups,
        led_vshards: led.vshards,
        sampled_at: Instant::now(),
    });
    state.storage_shares.publish(Arc::clone(&share));
    Ok(share)
}

/// File each vShard's bytes under its led group. Every led group appears,
/// with or without bytes. A row for a vShard outside `led` fails the sample:
/// the cores count led vShards only.
fn split_by_group(led: &LedSet, totals: VShardTotals) -> crate::Result<BTreeMap<u64, GroupTotals>> {
    let mut groups: BTreeMap<u64, GroupTotals> = led
        .groups()
        .into_iter()
        .map(|group| {
            (
                group.group_id,
                GroupTotals {
                    term: group.term,
                    totals: Default::default(),
                },
            )
        })
        .collect();
    for ((vshard, database_id, tenant_id), bytes) in totals {
        let Some(group) = led.group_of(vshard) else {
            return Err(crate::Error::Internal {
                detail: format!("a core counted stored bytes on vShard {vshard}, which is not led"),
            });
        };
        let entry = groups.entry(group.group_id).or_insert_with(|| GroupTotals {
            term: group.term,
            totals: Default::default(),
        });
        let total = entry.totals.entry((database_id, tenant_id)).or_insert(0);
        *total = total.saturating_add(bytes);
    }
    Ok(groups)
}

#[cfg(test)]
#[path = "sample_tests.rs"]
mod tests;
