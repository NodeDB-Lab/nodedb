// SPDX-License-Identifier: BUSL-1.1

//! Boot seeding of the metadata group's durable host state.
//!
//! The applier persists descriptor leases, drains, the cluster version, the
//! DDL preparation owner, and pending DDL records as it applies them. Boot
//! loads those rows into the in-memory state before any entry applies.
//! State that no row holds starts fresh:
//! - `last_applied_hlc` is the highest expiry over the seeded leases and drains.
//! - `metadata_ddl.applied_token` is 0.
//! - `topology_log`, `routing_log`, and `catalog_entries_applied` are empty.
//!
//! A read error fails boot: running with a partial view of leases or drains
//! admits lease acquires that the cluster has fenced.

use std::sync::RwLock;

use nodedb_cluster::MetadataCache;

use crate::control::security::catalog::SystemCatalog;
use crate::control::state::SharedState;

/// Replace the drains, pending DDL records, and DDL preparation owner in
/// `shared` with the persisted rows. Runs in every deployment mode: a single
/// node writes drain rows too.
pub fn seed_host_tables(shared: &SharedState) -> crate::Result<()> {
    let catalog = shared.credentials.catalog();
    let drains = catalog.load_descriptor_drains()?;
    let pending = catalog.load_pending_ddl()?;
    let owner = catalog.load_ddl_owner()?;
    shared.lease_drain.clear();
    shared.pending_ddl.clear();
    for drain in drains {
        shared.lease_drain.install_start(
            drain.descriptor_id,
            drain.owner,
            drain.up_to_version,
            drain.expires_at,
            drain.proposer_node_id,
        );
    }
    for record in pending {
        shared
            .pending_ddl
            .insert(record.token, record.objects, record.proposed_at);
    }
    *shared
        .metadata_ddl
        .owner
        .lock()
        .unwrap_or_else(|p| p.into_inner()) =
        owner.map(
            |(token, node_id)| crate::control::metadata_proposer::DdlPrepareOwner {
                token,
                node_id,
                acquired_at: std::time::Instant::now(),
            },
        );
    Ok(())
}

/// Replace the leases and cluster version in the metadata group's `cache`
/// with the persisted rows, and raise `last_applied_hlc` to the highest
/// persisted lease or drain expiry.
pub fn seed_metadata_cache(
    cache: &RwLock<MetadataCache>,
    catalog: &SystemCatalog,
) -> crate::Result<()> {
    let leases = catalog.load_descriptor_leases()?;
    let drains = catalog.load_descriptor_drains()?;
    let cluster_version = catalog.load_cluster_version()?;

    let mut cache = cache.write().unwrap_or_else(|p| p.into_inner());
    cache.leases.clear();
    let mut hlc_floor = cache.last_applied_hlc;
    for lease in leases {
        if lease.expires_at > hlc_floor {
            hlc_floor = lease.expires_at;
        }
        cache
            .leases
            .insert((lease.descriptor_id.clone(), lease.node_id), lease);
    }
    for drain in &drains {
        if drain.expires_at > hlc_floor {
            hlc_floor = drain.expires_at;
        }
    }
    cache.last_applied_hlc = hlc_floor;
    cache.cluster_version = cluster_version.unwrap_or(0);
    Ok(())
}

#[cfg(test)]
#[path = "boot_seed_tests.rs"]
mod tests;
