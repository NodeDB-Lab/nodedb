// SPDX-License-Identifier: BUSL-1.1

//! Encode `PhysicalPlan::Columnar` / `Timeseries` / `Text` / `Spatial`
//! sync-engine variants into `ReplicatedWrite`.

use super::super::types::ReplicatedWrite;
use nodedb_physical::physical_plan::{ColumnarInsertIntent, UpdateValue};
use nodedb_types::Surrogate;

/// Fields the leader knows about a `ColumnarOp::Insert` that must cross the
/// wire so a follower re-derives the SAME executed plan, not a
/// re-hardcoded one. Bundled into a struct — plain positional arguments here
/// exceed clippy's arity lint.
pub(super) struct ColumnarIngestFields<'a> {
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub format: &'a str,
    pub intent: ColumnarInsertIntent,
    pub on_conflict_updates: &'a [(String, UpdateValue)],
    pub surrogates: &'a [Surrogate],
    pub schema_bytes: &'a [u8],
    pub restored_versions: &'a [nodedb_types::columnar::RestoredVersion],
    pub provenance: Option<Vec<u8>>,
    pub returning: Option<Vec<u8>>,
    pub rls_filters: &'a [u8],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

pub(super) fn columnar_ingest(fields: ColumnarIngestFields<'_>) -> ReplicatedWrite {
    ReplicatedWrite::ColumnarIngest {
        collection: fields.collection.to_owned(),
        payload: fields.payload.to_vec(),
        schema_bytes: fields.schema_bytes.to_vec(),
        surrogates: fields.surrogates.iter().map(|s| s.as_u32()).collect(),
        provenance: fields.provenance,
        format: fields.format.to_owned(),
        intent: fields.intent,
        on_conflict_updates: fields.on_conflict_updates.to_vec(),
        restored_versions: fields.restored_versions.to_vec(),
        returning: fields.returning,
        rls_filters: fields.rls_filters.to_vec(),
        rls_write_check: fields.rls_write_check.clone(),
    }
}

/// Fields of a `TimeseriesOp::Ingest` that cross the wire.
pub(super) struct TimeseriesIngestFields<'a> {
    pub collection: &'a str,
    pub payload: &'a [u8],
    pub format: &'a str,
    pub surrogates: &'a [Surrogate],
    pub default_timestamp_ms: i64,
    pub provenance: Option<Vec<u8>>,
    pub returning: Option<Vec<u8>>,
    pub rls_filters: &'a [u8],
}

pub(super) fn timeseries_ingest(fields: TimeseriesIngestFields<'_>) -> ReplicatedWrite {
    ReplicatedWrite::TimeseriesIngest {
        collection: fields.collection.to_owned(),
        payload: fields.payload.to_vec(),
        format: fields.format.to_owned(),
        surrogates: fields.surrogates.iter().map(|s| s.as_u32()).collect(),
        default_timestamp_ms: fields.default_timestamp_ms,
        provenance: fields.provenance,
        returning: fields.returning,
        rls_filters: fields.rls_filters.to_vec(),
    }
}

pub(super) fn fts_index(
    collection: &str,
    surrogate: u32,
    fields: &[(String, String)],
    provenance: Option<Vec<u8>>,
) -> ReplicatedWrite {
    ReplicatedWrite::FtsIndex {
        collection: collection.to_owned(),
        surrogate,
        fields: fields.to_vec(),
        provenance,
    }
}

pub(super) fn fts_delete(
    collection: &str,
    surrogate: Option<u32>,
    provenance: Option<Vec<u8>>,
) -> ReplicatedWrite {
    ReplicatedWrite::FtsDelete {
        collection: collection.to_owned(),
        surrogate,
        provenance,
    }
}

pub(super) fn spatial_insert(
    collection: &str,
    field: &str,
    surrogate: u32,
    geometry: &nodedb_types::geometry::SridGeometry,
    provenance: Option<Vec<u8>>,
) -> crate::Result<ReplicatedWrite> {
    // A failed encode refuses the write rather than replicate bytes that
    // fail every follower's decode.
    let geometry_bytes =
        zerompk::to_msgpack_vec(geometry).map_err(|e| crate::Error::Serialization {
            format: "msgpack".into(),
            detail: format!("geometry of '{collection}.{field}': {e}"),
        })?;
    Ok(ReplicatedWrite::SpatialInsert {
        collection: collection.to_owned(),
        field: field.to_owned(),
        surrogate,
        geometry_bytes,
        provenance,
    })
}

pub(super) fn spatial_delete(
    collection: &str,
    field: &str,
    surrogate: Option<u32>,
    provenance: Option<Vec<u8>>,
) -> ReplicatedWrite {
    ReplicatedWrite::SpatialDelete {
        collection: collection.to_owned(),
        field: field.to_owned(),
        surrogate,
        provenance,
    }
}

/// Columnar predicate DELETE / UPDATE replicates as a `ColumnarBulkDml`
/// entry: each replica re-scans local columnar state at the committed log
/// position and applies the predicate deterministically (Raft log order ⇒
/// identical prior state ⇒ identical matching set), exactly like the
/// Document `BulkDml` sibling.
pub(super) fn bulk_delete(
    collection: &str,
    filters: &[u8],
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
) -> ReplicatedWrite {
    ReplicatedWrite::ColumnarBulkDml {
        collection: collection.to_owned(),
        filters: filters.to_vec(),
        is_update: false,
        updates: Vec::new(),
        returning,
        rls_filters: rls_filters.to_vec(),
    }
}

pub(super) fn bulk_update(
    collection: &str,
    filters: &[u8],
    updates: &[(String, nodedb_physical::physical_plan::UpdateValue)],
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
) -> ReplicatedWrite {
    ReplicatedWrite::ColumnarBulkDml {
        collection: collection.to_owned(),
        filters: filters.to_vec(),
        is_update: true,
        updates: updates.to_vec(),
        returning,
        rls_filters: rls_filters.to_vec(),
    }
}

fn build_resolved_write(
    collection: &str,
    is_update: bool,
    rows: Vec<super::super::types::ColumnarResolvedRow>,
    expected_versions: &[i64],
    provenance: Option<Vec<u8>>,
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
) -> ReplicatedWrite {
    if expected_versions.is_empty() {
        ReplicatedWrite::ColumnarBulkDmlResolved {
            collection: collection.to_owned(),
            is_update,
            rows,
            provenance,
            returning,
            rls_filters: rls_filters.to_vec(),
        }
    } else {
        ReplicatedWrite::ColumnarBulkDmlResolvedChecked {
            collection: collection.to_owned(),
            is_update,
            rows,
            expected_versions: expected_versions.to_vec(),
            provenance,
            returning,
            rls_filters: rls_filters.to_vec(),
        }
    }
}

/// Columnar resolved-row-set UPDATE (governed by an RLS write policy): the
/// Control Plane already resolved the predicate to concrete rows and decided
/// the policy against their exact post-images, so every replica applies
/// exactly these rows and evaluates nothing.
pub(super) fn bulk_resolved_update(
    collection: &str,
    rows: &[(nodedb_types::Value, Vec<nodedb_types::Value>)],
    new_surrogates: &[Option<nodedb_types::Surrogate>],
    expected_versions: &[i64],
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
) -> crate::Result<ReplicatedWrite> {
    let moved = aligned_new_surrogates(collection, rows.len(), new_surrogates)?;
    let encoded_rows = rows
        .iter()
        .zip(moved)
        .map(|((pk, new_row), new_surrogate)| {
            Ok(super::super::types::ColumnarResolvedRow {
                pk_msgpack: encode_resolved_value(collection, pk)?,
                new_row_msgpack: encode_resolved_value(
                    collection,
                    &nodedb_types::Value::Array(new_row.clone()),
                )?,
                new_surrogate,
            })
        })
        .collect::<crate::Result<_>>()?;
    Ok(build_resolved_write(
        collection,
        true,
        encoded_rows,
        expected_versions,
        None,
        returning,
        rls_filters,
    ))
}

/// The new surrogate of each of `row_count` resolved rows, one entry per row.
/// An empty `new_surrogates` says that no row moves to another key. `Err`
/// when a non-empty list does not cover every row.
pub(crate) fn aligned_new_surrogates(
    collection: &str,
    row_count: usize,
    new_surrogates: &[Option<nodedb_types::Surrogate>],
) -> crate::Result<Vec<Option<u32>>> {
    if new_surrogates.is_empty() {
        return Ok(vec![None; row_count]);
    }
    if new_surrogates.len() != row_count {
        return Err(crate::Error::Internal {
            detail: format!(
                "resolved update of '{collection}' carries {} new surrogates for {row_count} \
                 rows; the write is not logged, run the statement again",
                new_surrogates.len()
            ),
        });
    }
    Ok(new_surrogates
        .iter()
        .map(|surrogate| surrogate.map(|surrogate| surrogate.as_u32()))
        .collect())
}

/// Columnar resolved-row-set DELETE: a governed SQL delete (see
/// [`bulk_resolved_update`]) or a Lite sync delete. `provenance` is the sync
/// frame's encoded provenance, `None` for a SQL delete.
pub(super) fn bulk_resolved_delete(
    collection: &str,
    pks: &[nodedb_types::Value],
    expected_versions: &[i64],
    provenance: Option<Vec<u8>>,
    returning: Option<Vec<u8>>,
    rls_filters: &[u8],
) -> crate::Result<ReplicatedWrite> {
    let encoded_rows = pks
        .iter()
        .map(|pk| {
            Ok(super::super::types::ColumnarResolvedRow {
                pk_msgpack: encode_resolved_value(collection, pk)?,
                new_row_msgpack: Vec::new(),
                new_surrogate: None,
            })
        })
        .collect::<crate::Result<_>>()?;
    Ok(build_resolved_write(
        collection,
        false,
        encoded_rows,
        expected_versions,
        provenance,
        returning,
        rls_filters,
    ))
}

/// Encode a resolved row's `Value` for the wire. A failed encode refuses the
/// write, like the geometry encode above.
fn encode_resolved_value(collection: &str, value: &nodedb_types::Value) -> crate::Result<Vec<u8>> {
    nodedb_types::value_to_msgpack(value).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("resolved row of '{collection}': {e}"),
    })
}

/// `ColumnarOp::Truncate` replicates as a plain `ColumnarTruncate` entry:
/// same idempotent-replay contract as `kv::truncate`. `provenance` is a sync
/// truncate's encoded frame provenance.
pub(super) fn truncate(
    collection: &str,
    restart_identity: bool,
    erase_history: bool,
    provenance: Option<Vec<u8>>,
) -> ReplicatedWrite {
    ReplicatedWrite::ColumnarTruncate {
        collection: collection.to_owned(),
        restart_identity,
        erase_history,
        provenance,
    }
}

/// `TimeseriesOp::Truncate` replicates as a plain `TimeseriesTruncate`
/// entry: same contract as [`truncate`].
pub(super) fn timeseries_truncate(collection: &str, restart_identity: bool) -> ReplicatedWrite {
    ReplicatedWrite::TimeseriesTruncate {
        collection: collection.to_owned(),
        restart_identity,
    }
}
