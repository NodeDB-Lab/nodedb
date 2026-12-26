// SPDX-License-Identifier: BUSL-1.1

//! What the applier checks and changes on each source entry.
//!
//! The applier runs every check before the entry enters the mirror's log, so a
//! poison entry never reaches a replica.
//!
//! The rewrite touches the event source, the metadata floor and the stamp. The
//! rest stays byte for byte: the key dedupes a re-proposed copy, the ordinal and
//! the write's HLC are the source's, and each carried surrogate installs as it
//! came. The applier mints no surrogate: nothing here draws from the assigner.

use std::collections::{HashMap, HashSet};

use nodedb_cluster::calvin::types::IncarnationKind;
use nodedb_types::{
    CollectionKey, CollectionType, DatabaseId, DocumentMode, MirrorEntryStamp, MirrorFailure,
};

use crate::control::catalog_entry::incarnation::target::{delete_key, written_row};
use crate::control::catalog_entry::{self, CatalogEntry, descriptor_validate};
use crate::control::cluster::metadata_applier::describe_entry;
use crate::control::gateway::version_set::catalog_name;
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::wal_replication::decode::{DecodedTransactionRedo, decode_transaction_redo};
use crate::control::wal_replication::types::{MirrorBarrier, ReplicatedEventSource};
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};
use crate::event::EventSource;

/// What one source entry is to the applier.
#[derive(Debug, PartialEq, Eq)]
pub(super) enum WriteClass<'a> {
    /// The entry applies on the mirror.
    Applies,
    /// A mirror cut's barrier.
    Barrier(&'a MirrorBarrier),
    /// The source's filter must have dropped the entry.
    Refused(&'static str),
}

/// Sort `write`. The match is exhaustive, so a new write decides its place here.
pub(super) fn classify_write(write: &ReplicatedWrite) -> WriteClass<'_> {
    match write {
        ReplicatedWrite::CutBarrier {
            mirror: Some(barrier),
            ..
        } => WriteClass::Barrier(barrier),
        ReplicatedWrite::CutBarrier { mirror: None, .. } => WriteClass::Refused("a backup's cut"),
        ReplicatedWrite::CalvinReadResult { .. } => WriteClass::Refused("a Calvin read result"),
        ReplicatedWrite::CalvinReadTimeout { .. } => WriteClass::Refused("a Calvin read timeout"),
        ReplicatedWrite::CalvinFrozenReply { .. } => {
            WriteClass::Refused("a Calvin frozen RETURNING reply")
        }
        ReplicatedWrite::CalvinSequenceEffects { .. } => {
            WriteClass::Refused("a Calvin RETURNING sequence change")
        }
        ReplicatedWrite::MirrorSeal { .. } => WriteClass::Refused("another mirror's seal"),
        ReplicatedWrite::TimeseriesAggregateImage { .. } => {
            WriteClass::Refused("another mirror's aggregate image")
        }
        ReplicatedWrite::PointPut { .. }
        | ReplicatedWrite::PointPutIfVersion { .. }
        | ReplicatedWrite::PointInsert { .. }
        | ReplicatedWrite::PointDelete { .. }
        | ReplicatedWrite::PointUpdate { .. }
        | ReplicatedWrite::DocUpsert { .. }
        | ReplicatedWrite::DocBatchUpsert { .. }
        | ReplicatedWrite::DocBatchInsert { .. }
        | ReplicatedWrite::VectorInsert { .. }
        | ReplicatedWrite::VectorBatchInsert { .. }
        | ReplicatedWrite::VectorDelete { .. }
        | ReplicatedWrite::SetVectorParams { .. }
        | ReplicatedWrite::SparseInsert { .. }
        | ReplicatedWrite::SparseDelete { .. }
        | ReplicatedWrite::MultiVectorInsert { .. }
        | ReplicatedWrite::MultiVectorDelete { .. }
        | ReplicatedWrite::DeleteBySurrogate { .. }
        | ReplicatedWrite::DirectUpsert { .. }
        | ReplicatedWrite::CrdtApply { .. }
        | ReplicatedWrite::ColumnarIngest { .. }
        | ReplicatedWrite::TimeseriesIngest { .. }
        | ReplicatedWrite::FtsIndex { .. }
        | ReplicatedWrite::FtsDelete { .. }
        | ReplicatedWrite::SpatialInsert { .. }
        | ReplicatedWrite::SpatialDelete { .. }
        | ReplicatedWrite::EdgePut { .. }
        | ReplicatedWrite::EdgeDelete { .. }
        | ReplicatedWrite::SetNodeLabels { .. }
        | ReplicatedWrite::RemoveNodeLabels { .. }
        | ReplicatedWrite::EdgePutBatch { .. }
        | ReplicatedWrite::EdgeDeleteBatch { .. }
        | ReplicatedWrite::KvPut { .. }
        | ReplicatedWrite::KvDelete { .. }
        | ReplicatedWrite::KvInsert { .. }
        | ReplicatedWrite::KvInsertOnConflictUpdate { .. }
        | ReplicatedWrite::KvBatchPut { .. }
        | ReplicatedWrite::KvBatchPutEntryTtls { .. }
        | ReplicatedWrite::KvExpire { .. }
        | ReplicatedWrite::KvPersist { .. }
        | ReplicatedWrite::KvIncr { .. }
        | ReplicatedWrite::KvIncrFloat { .. }
        | ReplicatedWrite::KvCas { .. }
        | ReplicatedWrite::KvGetSet { .. }
        | ReplicatedWrite::KvRegisterSortedIndex { .. }
        | ReplicatedWrite::KvDropSortedIndex { .. }
        | ReplicatedWrite::KvRegisterIndex { .. }
        | ReplicatedWrite::KvDropIndex { .. }
        | ReplicatedWrite::DocIndexBuild { .. }
        | ReplicatedWrite::DocIndexRetire { .. }
        | ReplicatedWrite::KvFieldSet { .. }
        | ReplicatedWrite::KvTransfer { .. }
        | ReplicatedWrite::KvTransferItem { .. }
        | ReplicatedWrite::ArrayOp { .. }
        | ReplicatedWrite::ArraySchema { .. }
        | ReplicatedWrite::BulkDml { .. }
        | ReplicatedWrite::ColumnarBulkDml { .. }
        | ReplicatedWrite::CrdtImportCollection { .. }
        | ReplicatedWrite::CrdtListInsert { .. }
        | ReplicatedWrite::CrdtListDelete { .. }
        | ReplicatedWrite::CrdtListMove { .. }
        | ReplicatedWrite::CrdtDocUpsert { .. }
        | ReplicatedWrite::CrdtDocDelete { .. }
        | ReplicatedWrite::CrdtDocTruncate { .. }
        | ReplicatedWrite::CrdtDocDeleteMany { .. }
        | ReplicatedWrite::DocTruncate { .. }
        | ReplicatedWrite::KvTruncate { .. }
        | ReplicatedWrite::ConstraintChange { .. }
        | ReplicatedWrite::ArrayCellPut { .. }
        | ReplicatedWrite::ArrayCellDelete { .. }
        | ReplicatedWrite::CrdtApplyFenced { .. }
        | ReplicatedWrite::CrdtApplyAuthenticated { .. }
        | ReplicatedWrite::DropVectorIndex { .. }
        | ReplicatedWrite::ApplyBalanceDelta { .. }
        | ReplicatedWrite::ColumnarBulkDmlResolved { .. }
        | ReplicatedWrite::ColumnarBulkDmlResolvedChecked { .. }
        | ReplicatedWrite::ColumnarTruncate { .. }
        | ReplicatedWrite::TimeseriesTruncate { .. }
        | ReplicatedWrite::TimeseriesAggregateRefresh { .. }
        | ReplicatedWrite::KvResolvedWrite { .. }
        | ReplicatedWrite::DocumentResolvedWrite { .. }
        | ReplicatedWrite::VectorDirectDelete { .. }
        | ReplicatedWrite::VectorDirectTruncate { .. }
        | ReplicatedWrite::VectorDirectUpdate { .. }
        | ReplicatedWrite::VectorResolvedDirectWrite { .. }
        | ReplicatedWrite::MergeApply { .. }
        | ReplicatedWrite::UpdateFromJoinApply { .. }
        | ReplicatedWrite::TransactionRedo { .. }
        | ReplicatedWrite::TopicPublish { .. }
        | ReplicatedWrite::SurrogateBind { .. }
        | ReplicatedWrite::RedoChunk { .. }
        | ReplicatedWrite::RedoAbandon { .. }
        | ReplicatedWrite::TenantPurge { .. }
        | ReplicatedWrite::CollectionConvert { .. }
        | ReplicatedWrite::RetentionDrop { .. }
        | ReplicatedWrite::SyncRefuse { .. } => WriteClass::Applies,
    }
}

/// What one fetched source entry holds.
#[derive(Debug)]
pub(super) enum CheckedEntry {
    Data(Box<ReplicatedEntry>),
    Barrier {
        hlc: u64,
        barrier: Box<MirrorBarrier>,
    },
}

pub(super) fn poison(group: u64, index: u64, detail: impl Into<String>) -> MirrorFailure {
    MirrorFailure::PoisonEntry {
        source_group: group,
        source_index: index,
        detail: detail.into(),
    }
}

/// Decode and check one fetched entry of `group`. A failure here stops the link
/// with the entry outside the mirror's log.
pub(super) fn check_data_entry(
    data: &[u8],
    group: u64,
    index: u64,
    database: DatabaseId,
) -> Result<CheckedEntry, MirrorFailure> {
    let entry = ReplicatedEntry::from_bytes(data)
        .ok_or_else(|| poison(group, index, "the bytes are not a replicated entry"))?;
    match classify_write(&entry.write) {
        WriteClass::Applies => {}
        WriteClass::Barrier(_) => {
            let ReplicatedWrite::CutBarrier {
                hlc,
                mirror: Some(barrier),
                ..
            } = entry.write
            else {
                return Err(poison(group, index, "a barrier with no mark"));
            };
            return Ok(CheckedEntry::Barrier {
                hlc,
                barrier: Box::new(barrier),
            });
        }
        WriteClass::Refused(what) => {
            return Err(poison(
                group,
                index,
                format!("the source sent {what}, which its filter drops"),
            ));
        }
    }
    if entry.database_id != database.as_u64() {
        return Err(poison(
            group,
            index,
            format!(
                "the entry names database {}, not the link's {}",
                entry.database_id,
                database.as_u64()
            ),
        ));
    }
    if entry.mirror.is_some() {
        return Err(poison(group, index, "the entry already carries a stamp"));
    }
    if matches!(entry.write, ReplicatedWrite::TransactionRedo { .. }) {
        match decode_transaction_redo(&entry.write) {
            Ok(DecodedTransactionRedo::Inline(_) | DecodedTransactionRedo::Chunked(_)) => {}
            Err(error) => return Err(poison(group, index, error.to_string())),
        }
    }
    Ok(CheckedEntry::Data(Box::new(entry)))
}

/// Make `entry` the mirror's: it applies as a follower's write, once its cut is
/// ready. `metadata_floor` is the mirror's own applied metadata index. A
/// source's index names nothing in the mirror's metadata log.
pub(super) fn rewrite_entry(
    entry: &mut ReplicatedEntry,
    stamp: MirrorEntryStamp,
    metadata_floor: u64,
) {
    let follower = ReplicatedEventSource::from(EventSource::RaftFollower);
    entry.event_source = follower;
    if let ReplicatedWrite::TransactionRedo { event_source, .. } = &mut entry.write {
        *event_source = follower;
    }
    entry.metadata_floor = metadata_floor;
    entry.mirror = Some(stamp);
}

fn catalog_read_failure(group: u64, index: u64, error: &crate::Error) -> MirrorFailure {
    MirrorFailure::ApplyError {
        source_group: group,
        source_index: index,
        detail: format!("the mirror's catalog did not read: {error}"),
    }
}

/// Checks a cut's catalog entries against the mirror's catalog, in log order.
pub(super) struct CatalogCheck<'a> {
    catalog: &'a SystemCatalog,
    database: DatabaseId,
    /// Each collection's incarnation and type as this batch left them.
    seen: HashMap<(u64, String), HeldCollection>,
    /// The collections this batch purged, by tenant.
    purged: HashSet<(u64, String)>,
    /// The rule for the descriptors this batch carries.
    descriptors: DescriptorRule,
    /// Each descriptor whose version this batch already checked. A later entry
    /// of one descriptor follows the first, whose row the catalog does not hold.
    checked: HashSet<(&'static str, String)>,
}

/// How a batch's catalog entries relate to the mirror's catalog.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DescriptorRule {
    /// A tail's entries: each is the next of its descriptor's log.
    Log,
    /// A capture's rows: each starts its descriptor's history.
    Image,
}

#[derive(Clone)]
struct HeldCollection {
    incarnation: nodedb_types::Hlc,
    collection_type: CollectionType,
    /// The newest conversion of this incarnation the row names. `0` for none.
    conversion: u64,
}

impl HeldCollection {
    fn of(stored: &StoredCollection) -> Self {
        Self {
            incarnation: stored.incarnation,
            collection_type: stored.collection_type.clone(),
            conversion: stored
                .storage_conversion
                .as_ref()
                .filter(|conversion| conversion.incarnation == stored.incarnation)
                .map_or(0, |conversion| conversion.generation),
        }
    }
}

/// How a collection type stores its rows. ALTER moves a strict schema inside one
/// family. Only a conversion moves a collection between two.
fn storage_family(collection_type: &CollectionType) -> u8 {
    match collection_type {
        CollectionType::Document(DocumentMode::Schemaless) => 0,
        CollectionType::Document(DocumentMode::Strict(_)) => 1,
        CollectionType::KeyValue(_) => 2,
        CollectionType::Columnar(_) => 3,
    }
}

impl<'a> CatalogCheck<'a> {
    pub(super) fn new(
        catalog: &'a SystemCatalog,
        database: DatabaseId,
        descriptors: DescriptorRule,
    ) -> Self {
        Self {
            catalog,
            database,
            seen: HashMap::new(),
            purged: HashSet::new(),
            descriptors,
            checked: HashSet::new(),
        }
    }

    /// Refuse a source entry that names a collection the mirror's catalog does
    /// not hold, once this batch's catalog entries are counted. A collection the
    /// batch purged or a former purge removed is an entry that lost its race with
    /// the purge: it applies as no row. An array drop leaves no durable record,
    /// so an array name passes: the entry applies as no cell.
    pub(super) fn check_entry_schema(
        &self,
        entry: &ReplicatedEntry,
        group: u64,
        index: u64,
    ) -> Result<(), MirrorFailure> {
        for named in &entry.incarnations {
            match named.kind {
                IncarnationKind::Collection => {}
                IncarnationKind::Array => continue,
            }
            let bare = catalog_name(self.database, &named.collection)
                .map_or(named.collection.as_str(), |(_, bare)| bare);
            let key = (entry.tenant_id, bare.to_string());
            if self.seen.contains_key(&key) || self.purged.contains(&key) {
                continue;
            }
            let held = self
                .catalog
                .get_collection(self.database, entry.tenant_id, bare)
                .map_err(|error| catalog_read_failure(group, index, &error))?;
            if held.is_some() {
                continue;
            }
            let tombstones = self
                .catalog
                .load_wal_tombstones()
                .map_err(|error| catalog_read_failure(group, index, &error))?;
            let key = CollectionKey::from_bare(self.database, bare);
            if tombstones.purge_lsn(key, entry.tenant_id).is_none() {
                return Err(MirrorFailure::SchemaMismatch {
                    collection: bare.to_string(),
                    source_group: group,
                    source_index: index,
                });
            }
        }
        Ok(())
    }

    /// Run the check the metadata applier runs on `entry`, so a descriptor that
    /// cannot apply stops this link, with the entry outside the log.
    fn check_descriptor(&mut self, entry: &CatalogEntry, index: u64) -> Result<(), MirrorFailure> {
        // Two tenants or databases can hold the same name.
        let row = delete_key(entry).or_else(|| written_row(entry).map(|(key, _)| key));
        let name = match row {
            Some(key) => format!("{key:?}"),
            None => describe_entry(entry).0,
        };
        if !self.checked.insert((entry.kind(), name)) {
            return Ok(());
        }
        let verdict = match self.descriptors {
            DescriptorRule::Log => descriptor_validate::validate(entry, self.catalog),
            DescriptorRule::Image => descriptor_validate::validate_image_row(entry, self.catalog),
        };
        verdict
            .map(drop)
            .map_err(|error| MirrorFailure::ApplyError {
                source_group: nodedb_cluster::METADATA_GROUP_ID,
                source_index: index,
                detail: error.to_string(),
            })
    }

    /// Check one source catalog payload.
    ///
    /// A drop or a tenant move stops the link: neither reaches the mirror's
    /// rows. A row that changes storage family stops it too, unless the row
    /// names a new conversion: the conversion's data-group entry re-encodes the
    /// mirror's rows, in either order against this row.
    pub(super) fn check(&mut self, payload: &[u8], index: u64) -> Result<(), MirrorFailure> {
        let entry = catalog_entry::decode(payload)
            .map_err(|error| poison(nodedb_cluster::METADATA_GROUP_ID, index, error.to_string()))?;
        if matches!(entry, CatalogEntry::DeleteDatabase { .. }) {
            return Err(MirrorFailure::SourceDropped);
        }
        if matches!(entry, CatalogEntry::MoveTenantCutover { .. }) {
            return Err(MirrorFailure::UnsupportedSourceOp {
                detail: "MOVE TENANT names this database".to_string(),
            });
        }
        self.check_descriptor(&entry, index)?;
        if let CatalogEntry::PurgeCollection {
            tenant_id, name, ..
        } = &entry
        {
            self.purged.insert((*tenant_id, name.clone()));
        }
        if let CatalogEntry::PutCollection(stored) | CatalogEntry::PutCollectionIfAbsent(stored) =
            &entry
        {
            return self.check_type(&stored.name, stored.tenant_id, HeldCollection::of(stored));
        }
        // Every other entry names an object the mirror installs as stamped.
        Ok(())
    }

    /// One incarnation in two storage families with no new conversion has no
    /// entry a mirror can follow. A drop and a same-name create start a new
    /// incarnation, which holds any type.
    fn check_type(
        &mut self,
        name: &str,
        tenant_id: u64,
        incoming: HeldCollection,
    ) -> Result<(), MirrorFailure> {
        let key = (tenant_id, name.to_string());
        let held = match self.seen.get(&key) {
            Some(held) => Some(held.clone()),
            None => self
                .catalog
                .get_collection(self.database, tenant_id, name)
                .map_err(|error| MirrorFailure::ApplyError {
                    source_group: nodedb_cluster::METADATA_GROUP_ID,
                    source_index: 0,
                    detail: error.to_string(),
                })?
                .as_ref()
                .map(HeldCollection::of),
        };
        if let Some(held) = held
            && held.incarnation == incoming.incarnation
            && storage_family(&held.collection_type) != storage_family(&incoming.collection_type)
            && incoming.conversion <= held.conversion
        {
            return Err(MirrorFailure::UnsupportedSourceOp {
                detail: format!(
                    "collection '{name}' changed its storage type with no new conversion"
                ),
            });
        }
        self.seen.insert(key, incoming);
        Ok(())
    }
}

#[cfg(test)]
#[path = "rewrite_tests.rs"]
mod tests;
