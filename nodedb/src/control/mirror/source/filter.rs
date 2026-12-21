// SPDX-License-Identifier: BUSL-1.1

//! What leaves this cluster for one database.
//!
//! A data group and the metadata group hold every database of every tenant. The
//! filter runs on the source, before any byte reaches the wire, and it passes
//! by allow: an entry leaves only when it names the link's database.
//!
//! Data groups pass an entry of the database, and a mirror cut's barrier, which
//! names no database and carries only positions. These stay home:
//!
//! - entries of any other database, and bytes that are not an entry;
//! - a Calvin read result or read timeout: a slice's redo carries its outcome,
//!   and the mirror's log needs neither;
//! - any other cut barrier: a backup's names another database's capture;
//! - a mirror's own stamped entries: this cluster is not their source.
//!
//! The metadata group passes only the catalog entry inside a DDL envelope, and
//! only when it names the database. The envelope's audit fields stay home.

use nodedb_cluster::{MetadataEntry, decode_entry};

use crate::control::catalog_entry::{self, CatalogEntry};
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};
use crate::types::DatabaseId;

/// Whether the data-group entry `data` leaves for `database`.
pub fn data_entry_leaves(data: &[u8], database: u64) -> bool {
    if data.is_empty() {
        return false;
    }
    let Some(entry) = ReplicatedEntry::from_bytes(data) else {
        return false;
    };
    if entry.mirror.is_some() {
        return false;
    }
    if let ReplicatedWrite::CutBarrier { mirror, .. } = &entry.write {
        return mirror.is_some();
    }
    let stays_home = matches!(
        entry.write,
        ReplicatedWrite::CalvinReadResult { .. }
            | ReplicatedWrite::CalvinReadTimeout { .. }
            | ReplicatedWrite::CalvinFrozenReply { .. }
            | ReplicatedWrite::CalvinSequenceEffects { .. }
            | ReplicatedWrite::MirrorSeal { .. }
            | ReplicatedWrite::TimeseriesAggregateImage { .. }
    );
    !stays_home && entry.database_id == database
}

/// Every catalog payload of the metadata entry `data` that names `database`, in
/// log order. A batch or a prepared DDL unwraps. Any other metadata entry
/// yields nothing.
pub fn metadata_payloads(data: &[u8], database: u64) -> Vec<Vec<u8>> {
    let Ok(entry) = decode_entry(data) else {
        return Vec::new();
    };
    let mut payloads = Vec::new();
    collect_payloads(&entry, database, &mut payloads);
    payloads
}

fn collect_payloads(entry: &MetadataEntry, database: u64, payloads: &mut Vec<Vec<u8>>) {
    if let MetadataEntry::Batch { entries } = entry {
        for inner in entries {
            collect_payloads(inner, database, payloads);
        }
    } else if let MetadataEntry::DdlPrepared { entry, .. } = entry {
        collect_payloads(entry, database, payloads);
    } else if let MetadataEntry::CatalogDdl { payload }
    | MetadataEntry::CatalogDdlAudited { payload, .. } = entry
        && payload_names(payload, database)
    {
        payloads.push(payload.clone());
    }
}

/// Whether a catalog payload changes `database`'s objects, or drops it. A
/// payload that does not decode names nothing.
fn payload_names(payload: &[u8], database: u64) -> bool {
    let Ok(entry) = catalog_entry::decode(payload) else {
        return false;
    };
    if let CatalogEntry::DeleteDatabase { db_id } = entry {
        return db_id == database;
    }
    entry
        .mirror_scope()
        .into_iter()
        .flatten()
        .any(|scope| scope == DatabaseId::new(database))
}

#[cfg(test)]
#[path = "filter_tests.rs"]
mod tests;
