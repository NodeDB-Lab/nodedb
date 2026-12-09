// SPDX-License-Identifier: BUSL-1.1

//! Shared row selection for a columnar UPDATE/DELETE: which current rows
//! match the WHERE filters, and for an UPDATE, what each match becomes once
//! the assignments apply.
//!
//! A current row is a row the delete bitmaps do not tombstone and the
//! primary-key index binds. It lives in a flushed segment or in the
//! memtable. Flushed rows read through the shared flushed-segment reader.
//!
//! `execute_columnar_update` / `execute_columnar_delete`
//! (`columnar_mutation.rs`) apply the selection.
//! `execute_columnar_resolve_dml` (`columnar_resolve_dml.rs`) reports the
//! same selection to the Control Plane without applying it. The transaction
//! staging path (`stage_columnar_dml.rs`) reads the same current rows. One
//! selection decides what a predicate DML writes and what it reports.

use nodedb_columnar::pk_index::RowLocation;
use nodedb_columnar::predicate::ScanPredicate;
use nodedb_columnar::{MutationEngine, VersionCut};
use nodedb_physical::physical_plan::UpdateValue;
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::{Surrogate, Value};

use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_assignments::ColumnarAssignments;
use crate::data::executor::handlers::columnar_mutation_apply::{
    ColumnarEngineKey, flushed_row_surrogate,
};
use crate::data::executor::handlers::columnar_read::block_predicates::block_predicates;
use crate::data::executor::handlers::columnar_read::filter::row_matches_filters;
use crate::data::executor::handlers::columnar_read::flushed_segment::SegmentBlocks;
use crate::data::executor::handlers::columnar_row_key::ColumnarKeyColumns;
use crate::data::executor::handlers::columnar_write::replaced_row::ColumnarReplacedRowCheck;
use crate::data::executor::handlers::rls_write_gate::admit_columnar_row;

/// One current row of a columnar collection.
pub(in crate::data::executor) struct CurrentColumnarRow {
    /// The cross-engine surrogate the row carries, when one was recorded.
    pub surrogate: Option<Surrogate>,
    /// The row's cells in schema order.
    pub values: Vec<Value>,
}

/// Bundled arguments for [`CoreLoop::resolve_columnar_update_rows`].
pub(in crate::data::executor) struct ResolveUpdateRowsParams<'a> {
    pub key: &'a ColumnarEngineKey,
    pub schema: &'a ColumnarSchema,
    pub key_columns: &'a ColumnarKeyColumns,
    pub filter_predicates: &'a [ScanFilter],
    pub updates: &'a [(String, UpdateValue)],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub tid: u64,
    pub collection: &'a str,
}

/// Bundled arguments for [`CoreLoop::resolve_columnar_delete_rows`].
pub(in crate::data::executor) struct ResolveDeleteRowsParams<'a> {
    pub key: &'a ColumnarEngineKey,
    pub schema: &'a ColumnarSchema,
    pub key_columns: &'a ColumnarKeyColumns,
    pub filter_predicates: &'a [ScanFilter],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
    pub tid: u64,
    pub collection: &'a str,
}

/// Resolved `(pk, post_image)` pairs paired with each matched row's `sys_from` ordinal.
pub type VersionedResolvedUpdates = (Vec<(Value, Vec<Value>)>, Vec<i64>);

/// Inputs for [`CoreLoop::resolve_columnar_update_rows_with_versions`].
pub struct ResolveVersionedUpdateParams<'a> {
    pub database_id: nodedb_types::DatabaseId,
    pub tid: u64,
    pub collection: &'a str,
    pub schema: &'a ColumnarSchema,
    pub filter_predicates: &'a [ScanFilter],
    pub updates: &'a [(String, UpdateValue)],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

/// Inputs for [`CoreLoop::resolve_columnar_delete_rows_with_versions`].
pub struct ResolveVersionedDeleteParams<'a> {
    pub database_id: nodedb_types::DatabaseId,
    pub tid: u64,
    pub collection: &'a str,
    pub schema: &'a ColumnarSchema,
    pub filter_predicates: &'a [ScanFilter],
    pub rls_write_check: &'a nodedb_types::RlsWriteCheck,
}

/// One row's old/new PK bytes and post-image for statement-wide uniqueness checks.
pub(super) struct UpdatePkCheckRow<'a> {
    pub old_pk_bytes: &'a [u8],
    pub new_pk_bytes: &'a [u8],
    pub new_row: &'a [Value],
}

/// Build the `23505` unique-constraint error for a colliding UPDATE target PK.
pub(super) fn duplicate_pk_error(
    collection: &str,
    schema: &ColumnarSchema,
    row: &[Value],
) -> crate::Error {
    let key_desc = schema
        .columns
        .iter()
        .zip(row.iter())
        .filter(|(col, _)| col.primary_key)
        .map(|(col, v)| format!("{}={v}", col.name))
        .collect::<Vec<_>>()
        .join(", ");
    crate::Error::RejectedConstraint {
        collection: collection.to_string(),
        constraint: "unique".to_string(),
        detail: format!(
            "duplicate key value '{key_desc}' violates primary-key uniqueness on '{collection}'"
        ),
    }
}

/// Check statement-wide post-image PK uniqueness before any mutation.
pub(super) fn check_update_post_image_pk_uniqueness(
    engine: &MutationEngine,
    schema: &ColumnarSchema,
    collection: &str,
    rows: &[UpdatePkCheckRow<'_>],
) -> crate::Result<()> {
    let mut old_pks = std::collections::HashSet::with_capacity(rows.len());
    for row in rows {
        if !old_pks.insert(row.old_pk_bytes) {
            return Err(crate::Error::Internal {
                detail: format!("columnar '{collection}': duplicate source primary key in UPDATE"),
            });
        }
    }
    let mut seen_new_pks = std::collections::HashSet::with_capacity(rows.len());
    for row in rows {
        if !seen_new_pks.insert(row.new_pk_bytes)
            || (!old_pks.contains(row.new_pk_bytes) && engine.pk_index().contains(row.new_pk_bytes))
        {
            return Err(duplicate_pk_error(collection, schema, row.new_row));
        }
    }
    Ok(())
}

impl CoreLoop {
    /// Visit every current row of the collection at `key`: each flushed
    /// segment in segment order, then the memtable. A flushed block whose
    /// statistics rule out one of `predicates` is neither decoded nor
    /// visited: the caller's filter rejects every row of it.
    ///
    /// A row its segment's delete bitmap marks is not visited. A live row the
    /// primary-key index does not bind is a superseded version, which only a
    /// bitemporal collection keeps. It is not visited. In any other collection
    /// an unbound live row is an `Internal` error.
    ///
    /// `Err` when a segment or a memtable cell does not read, or when `visit`
    /// fails. The shared flushed reader files the corruption report, with
    /// `site` naming the read path.
    pub(in crate::data::executor) fn for_each_current_columnar_row(
        &self,
        key: &ColumnarEngineKey,
        predicates: &[ScanPredicate],
        site: &'static str,
        mut visit: impl FnMut(CurrentColumnarRow) -> crate::Result<()>,
    ) -> crate::Result<()> {
        let Some(engine) = self.columnar_engines.get(key) else {
            return Ok(());
        };
        let schema = engine.schema();
        let collection = key.2.as_str();

        let segments = self
            .columnar_flushed_segments
            .get(key)
            .map(Vec::as_slice)
            .unwrap_or_default();
        for (seg_idx, seg_bytes) in segments.iter().enumerate() {
            // Segment ids are 1-based. Id 0 names the memtable.
            let segment_id = seg_idx as u64 + 1;
            let segment = self.decode_flushed_segment(
                key,
                segment_id,
                seg_bytes,
                schema,
                SegmentBlocks::Visible {
                    engine,
                    cut: VersionCut::Current,
                    predicates,
                },
                site,
            )?;
            let deletes = engine.delete_bitmap(segment_id);
            for row_idx in 0..segment.row_count() {
                if !segment.holds_row(row_idx) {
                    continue;
                }
                let location = RowLocation {
                    segment_id,
                    row_index: row_index_u32(collection, segment_id, row_idx)?,
                };
                if deletes.is_some_and(|bm| bm.is_deleted(location.row_index)) {
                    continue;
                }
                let values = segment.row(schema, row_idx)?;
                if !row_is_bound(engine, &values, location, collection)? {
                    continue;
                }
                let surrogate =
                    flushed_row_surrogate(&self.columnar_flushed_surrogates, key, location);
                visit(CurrentColumnarRow { surrogate, values })?;
            }
        }

        let memtable_segment = engine.memtable_segment_id();
        let surrogates = engine.memtable_surrogates();
        for row_idx in 0..engine.memtable().row_count() {
            // `None` is a row the memtable delete bitmap marks.
            let Some(values) = engine.get_memtable_row(row_idx)? else {
                continue;
            };
            let location = RowLocation {
                segment_id: memtable_segment,
                row_index: row_index_u32(collection, memtable_segment, row_idx)?,
            };
            if !row_is_bound(engine, &values, location, collection)? {
                continue;
            }
            let surrogate = surrogates.get(row_idx).copied().flatten();
            visit(CurrentColumnarRow { surrogate, values })?;
        }
        Ok(())
    }

    /// Match current rows against `filter_predicates`, apply `updates` to
    /// build each match's post-image, and decide every post-image against
    /// `rls_write_check`. An expression assignment evaluates against the
    /// matched row's pre-image. Each post-image meets the declared column
    /// rule. The first row that fails any step is the statement's error.
    ///
    /// Mutates nothing. Returns `(old_primary_key, post_image)` pairs in match
    /// order. `old_primary_key` is the row's key before `updates` applies,
    /// shaped as [`ColumnarKeyColumns::key_of`] gives it. It identifies the
    /// row to remove when the update assigns a key column a new value.
    pub(in crate::data::executor) fn resolve_columnar_update_rows(
        &self,
        params: ResolveUpdateRowsParams<'_>,
    ) -> crate::Result<Vec<(Value, Vec<Value>)>> {
        self.resolve_columnar_update_inner(params, false)
            .map(|(rows, _)| rows)
    }

    /// Resolve matching rows for an UPDATE along with each matched row's live
    /// `sys_from` version ordinal for drift checking at apply time.
    pub fn resolve_columnar_update_rows_with_versions(
        &self,
        p: ResolveVersionedUpdateParams<'_>,
    ) -> crate::Result<VersionedResolvedUpdates> {
        let key = (
            p.database_id,
            crate::types::TenantId::new(p.tid),
            p.collection.to_string(),
        );
        let key_columns = ColumnarKeyColumns::require(p.schema, "UPDATE")?;
        let params = ResolveUpdateRowsParams {
            key: &key,
            schema: p.schema,
            key_columns: &key_columns,
            filter_predicates: p.filter_predicates,
            updates: p.updates,
            rls_write_check: p.rls_write_check,
            tid: p.tid,
            collection: p.collection,
        };
        self.resolve_columnar_update_inner(params, true)
    }

    fn resolve_columnar_update_inner(
        &self,
        params: ResolveUpdateRowsParams<'_>,
        collect_versions: bool,
    ) -> crate::Result<VersionedResolvedUpdates> {
        let ResolveUpdateRowsParams {
            key,
            schema,
            key_columns,
            filter_predicates,
            updates,
            rls_write_check,
            tid,
            collection,
        } = params;
        let assignments = ColumnarAssignments::bind(schema, updates)?;
        let crs = self.crs_context();
        let (mut items, mut versions) = (Vec::new(), Vec::new());
        let predicates = block_predicates(schema, filter_predicates, &[]);
        let replaced_check = ColumnarReplacedRowCheck {
            engine_key: key,
            schema,
            rls_write_check,
            tid,
            collection,
        };
        self.for_each_current_columnar_row(key, &predicates, "columnar_dml_resolve", |row| {
            let row = row.values;
            if !row_matches(&row, schema, filter_predicates, &crs)? {
                return Ok(());
            }
            admit_columnar_row(rls_write_check, &row, schema, tid, collection, &crs)?;
            let old_pk = key_columns.key_of(&row, collection)?;
            let old_pk_bytes = self.encode_columnar_pk(key, &row)?;
            if collect_versions {
                versions.push(self.live_row_sys_from(key, &old_pk_bytes, collection)?);
            }
            let new_row = assignments.apply(schema, row, &crs)?;
            admit_columnar_row(rls_write_check, &new_row, schema, tid, collection, &crs)?;
            let new_pk_bytes = self.encode_columnar_pk(key, &new_row)?;
            self.admit_displaced_columnar_pk(&replaced_check, &old_pk_bytes, &new_pk_bytes)?;
            self.check_columnar_constraints(key.0.as_u64(), tid, collection, schema, &new_row)
                .map_err(crate::Error::DataPlane)?;
            items.push((old_pk, new_row, old_pk_bytes, new_pk_bytes));
            Ok(())
        })?;
        if !items.is_empty() {
            let engine = self.require_resolve_engine(key, collection)?;
            let pk_checks: Vec<_> = items
                .iter()
                .map(|(_, new_row, old_b, new_b)| UpdatePkCheckRow {
                    old_pk_bytes: old_b,
                    new_pk_bytes: new_b,
                    new_row,
                })
                .collect();
            check_update_post_image_pk_uniqueness(engine, schema, collection, &pk_checks)?;
        }
        let resolved = items
            .into_iter()
            .map(|(old_pk, new_row, _, _)| (old_pk, new_row))
            .collect();
        Ok((resolved, versions))
    }

    /// Match current rows against `filter_predicates` and decide each matched
    /// row's pre-image, the image a DELETE removes, against
    /// `rls_write_check`. Mutates nothing. Returns `(primary_key, pre_image)`
    /// pairs in match order. Each key has the shape
    /// [`ColumnarKeyColumns::key_of`] gives.
    pub(in crate::data::executor) fn resolve_columnar_delete_with_images(
        &self,
        params: ResolveDeleteRowsParams<'_>,
    ) -> crate::Result<Vec<(Value, Vec<Value>)>> {
        self.resolve_columnar_delete_inner(params, false)
            .map(|(rows, _)| rows)
    }

    /// Key-only view of [`Self::resolve_columnar_delete_with_images`].
    pub(in crate::data::executor) fn resolve_columnar_delete_rows(
        &self,
        params: ResolveDeleteRowsParams<'_>,
    ) -> crate::Result<Vec<Value>> {
        self.resolve_columnar_delete_with_images(params)
            .map(|rows| rows.into_iter().map(|(pk, _)| pk).collect())
    }

    /// Resolve matching primary keys for a DELETE along with each matched row's
    /// live `sys_from` version ordinal for drift checking at apply time.
    pub fn resolve_columnar_delete_rows_with_versions(
        &self,
        p: ResolveVersionedDeleteParams<'_>,
    ) -> crate::Result<(Vec<Value>, Vec<i64>)> {
        let key = (
            p.database_id,
            crate::types::TenantId::new(p.tid),
            p.collection.to_string(),
        );
        let key_columns = ColumnarKeyColumns::require(p.schema, "DELETE")?;
        let params = ResolveDeleteRowsParams {
            key: &key,
            schema: p.schema,
            key_columns: &key_columns,
            filter_predicates: p.filter_predicates,
            rls_write_check: p.rls_write_check,
            tid: p.tid,
            collection: p.collection,
        };
        let (rows, versions) = self.resolve_columnar_delete_inner(params, true)?;
        Ok((rows.into_iter().map(|(pk, _)| pk).collect(), versions))
    }

    fn resolve_columnar_delete_inner(
        &self,
        params: ResolveDeleteRowsParams<'_>,
        collect_versions: bool,
    ) -> crate::Result<VersionedResolvedUpdates> {
        let ResolveDeleteRowsParams {
            key,
            schema,
            key_columns,
            filter_predicates,
            rls_write_check,
            tid,
            collection,
        } = params;
        let (mut matched, mut versions) = (Vec::new(), Vec::new());
        let crs = self.crs_context();
        let predicates = block_predicates(schema, filter_predicates, &[]);
        self.for_each_current_columnar_row(key, &predicates, "columnar_dml_resolve", |row| {
            let row = row.values;
            if !row_matches(&row, schema, filter_predicates, &crs)? {
                return Ok(());
            }
            admit_columnar_row(rls_write_check, &row, schema, tid, collection, &crs)?;
            let pk = key_columns.key_of(&row, collection)?;
            if collect_versions {
                let pk_bytes = self.encode_columnar_pk(key, &row)?;
                versions.push(self.live_row_sys_from(key, &pk_bytes, collection)?);
            }
            matched.push((pk, row));
            Ok(())
        })?;
        Ok((matched, versions))
    }

    fn require_resolve_engine<'a>(
        &'a self,
        key: &ColumnarEngineKey,
        collection: &str,
    ) -> crate::Result<&'a MutationEngine> {
        self.columnar_engines
            .get(key)
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("columnar '{collection}': engine missing during resolve"),
            })
    }

    fn live_row_sys_from(
        &self,
        key: &ColumnarEngineKey,
        pk_bytes: &[u8],
        collection: &str,
    ) -> crate::Result<i64> {
        self.require_resolve_engine(key, collection)?
            .row_sys_from_by_pk(pk_bytes)
            .ok_or_else(|| crate::Error::Internal {
                detail: format!("columnar '{collection}': live row has no sys_from version"),
            })
    }
}

/// Whether `row` passes every WHERE predicate. No predicate passes.
fn row_matches(
    row: &[Value],
    schema: &ColumnarSchema,
    filter_predicates: &[ScanFilter],
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<bool> {
    if filter_predicates.is_empty() {
        return Ok(true);
    }
    row_matches_filters(row, schema, filter_predicates, crs).map_err(crate::Error::from)
}

/// Whether the primary-key index binds `values` to `location`.
///
/// `Ok(false)` for a superseded bitemporal version. `Err` for an unbound live
/// row of a collection that is not bitemporal: the index lost a binding.
fn row_is_bound(
    engine: &MutationEngine,
    values: &[Value],
    location: RowLocation,
    collection: &str,
) -> crate::Result<bool> {
    let pk_bytes = engine.encode_pk_from_row(values)?;
    if engine.pk_index().get(&pk_bytes) == Some(&location) {
        return Ok(true);
    }
    if engine.schema().is_bitemporal() {
        return Ok(false);
    }
    Err(crate::Error::Internal {
        detail: format!(
            "columnar '{collection}': live row {} of segment {} is not bound by the \
             primary-key index",
            location.row_index, location.segment_id
        ),
    })
}

/// `row_idx` as the `u32` row index a `RowLocation` carries.
fn row_index_u32(collection: &str, segment_id: u64, row_idx: usize) -> crate::Result<u32> {
    u32::try_from(row_idx).map_err(|_| crate::Error::Internal {
        detail: format!(
            "columnar '{collection}': row {row_idx} of segment {segment_id} is past the \
             u32 row index range"
        ),
    })
}

#[cfg(test)]
mod tests {
    use nodedb_physical::physical_plan::{ColumnarInsertIntent, UpdateValue};
    use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
    use nodedb_types::{DatabaseId, RlsWriteCheck, TenantId};

    use super::*;
    use crate::bridge::envelope::Status;
    use crate::bridge::scan_filter::{FilterOp, ScanFilter};
    use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
    use crate::data::executor::handlers::columnar_write::ColumnarInsertParams;

    fn bob_predicate() -> RlsWriteCheck {
        RlsWriteCheck::Predicate(
            zerompk::to_msgpack_vec(&vec![ScanFilter {
                field: "owner".into(),
                op: FilterOp::Eq,
                value: Value::String("bob".into()),
                clauses: Vec::new(),
                expr: None,
            }])
            .expect("encode predicate"),
        )
    }

    #[test]
    fn update_resolve_refuses_preimage_and_displaced_pk_takeover() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let coll = "col_upd_takeover";
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::required("owner", ColumnType::String),
        ])
        .expect("schema");
        let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
        let row = |id: &str, owner: &str| {
            Value::Object(std::collections::HashMap::from([
                ("id".to_string(), Value::String(id.into())),
                ("owner".to_string(), Value::String(owner.into())),
            ]))
        };
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![
            row("r_bob", "bob"),
            row("r_alice", "alice"),
        ]))
        .expect("payload");
        let seeded = core.execute_columnar_insert(
            &task,
            ColumnarInsertParams {
                collection: coll,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(seeded.status, Status::Ok);

        let key = (DatabaseId::DEFAULT, TenantId::new(1), coll.to_string());
        let key_columns = ColumnarKeyColumns::require(&schema, "UPDATE").expect("keys");
        let check = bob_predicate();

        // Pre-image owned by alice cannot be claimed by SET owner = 'bob'.
        let preimage_err = core
            .resolve_columnar_update_rows(ResolveUpdateRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &[ScanFilter {
                    field: "id".into(),
                    op: FilterOp::Eq,
                    value: Value::String("r_alice".into()),
                    clauses: Vec::new(),
                    expr: None,
                }],
                updates: &[(
                    "owner".into(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::String("bob".into())).expect("lit"),
                    ),
                )],
                rls_write_check: &check,
                tid: 1,
                collection: coll,
            })
            .expect_err("taking over alice row via pre-image must refuse");
        assert!(matches!(preimage_err, crate::Error::RejectedAuthz { .. }));

        // Updating bob's own row's PK onto alice's existing PK must also refuse.
        let displaced_err = core
            .resolve_columnar_update_rows(ResolveUpdateRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &[ScanFilter {
                    field: "id".into(),
                    op: FilterOp::Eq,
                    value: Value::String("r_bob".into()),
                    clauses: Vec::new(),
                    expr: None,
                }],
                updates: &[(
                    "id".into(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::String("r_alice".into()))
                            .expect("lit"),
                    ),
                )],
                rls_write_check: &check,
                tid: 1,
                collection: coll,
            })
            .expect_err("displacing alice row via PK update must refuse");
        assert!(matches!(displaced_err, crate::Error::RejectedAuthz { .. }));

        // Renaming bob's own row onto an unoccupied PK succeeds.
        let moved = core
            .resolve_columnar_update_rows(ResolveUpdateRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &[ScanFilter {
                    field: "id".into(),
                    op: FilterOp::Eq,
                    value: Value::String("r_bob".into()),
                    clauses: Vec::new(),
                    expr: None,
                }],
                updates: &[(
                    "id".into(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::String("r_bob_2".into()))
                            .expect("lit"),
                    ),
                )],
                rls_write_check: &check,
                tid: 1,
                collection: coll,
            })
            .expect("moving own row to unoccupied PK must succeed");
        assert_eq!(moved.len(), 1);
    }

    #[test]
    fn resolve_rejects_duplicate_target_pks_and_unmatched_collisions_with_23505() {
        let dir = tempfile::tempdir().expect("tempdir");
        let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
        let task = make_default_task();
        let coll = "col_upd_dup_pk";
        let schema = ColumnarSchema::new(vec![
            ColumnDef::required("id", ColumnType::Int64).with_primary_key(),
            ColumnDef::required("v", ColumnType::Int64),
        ])
        .expect("schema");
        let schema_bytes = zerompk::to_msgpack_vec(&schema).expect("encode schema");
        let row = |id: i64, v: i64| {
            Value::Object(std::collections::HashMap::from([
                ("id".to_string(), Value::Integer(id)),
                ("v".to_string(), Value::Integer(v)),
            ]))
        };
        let payload = nodedb_types::value_to_msgpack(&Value::Array(vec![row(1, 10), row(2, 20)]))
            .expect("payload");
        let seeded = core.execute_columnar_insert(
            &task,
            ColumnarInsertParams {
                collection: coll,
                payload: &payload,
                format: "msgpack",
                intent: ColumnarInsertIntent::Insert,
                on_conflict_updates: &[],
                surrogates: &[],
                schema_bytes: &schema_bytes,
                provenance: None,
                system_from: None,
                restored_versions: &[],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                returning: None,
                rls_filters: &[],
                spatial_undo: None,
            },
        );
        assert_eq!(seeded.status, Status::Ok);

        let key = (DatabaseId::DEFAULT, TenantId::new(1), coll.to_string());
        let key_columns = ColumnarKeyColumns::require(&schema, "UPDATE").expect("keys");

        // Duplicate target PK across two matched rows: SET id = 99
        let dup_matched = core
            .resolve_columnar_update_rows(ResolveUpdateRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &[],
                updates: &[(
                    "id".into(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::Integer(99)).expect("lit"),
                    ),
                )],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                tid: 1,
                collection: coll,
            })
            .expect_err("duplicate target PK across matched rows must reject");
        assert!(matches!(
            dup_matched,
            crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "unique"
        ));

        // Collision with unmatched live row: SET id = 2 WHERE id = 1
        let dup_unmatched = core
            .resolve_columnar_update_rows(ResolveUpdateRowsParams {
                key: &key,
                schema: &schema,
                key_columns: &key_columns,
                filter_predicates: &[ScanFilter {
                    field: "id".into(),
                    op: FilterOp::Eq,
                    value: Value::Integer(1),
                    clauses: Vec::new(),
                    expr: None,
                }],
                updates: &[(
                    "id".into(),
                    UpdateValue::Literal(
                        nodedb_types::value_to_msgpack(&Value::Integer(2)).expect("lit"),
                    ),
                )],
                rls_write_check: &RlsWriteCheck::NoPolicyApplies,
                tid: 1,
                collection: coll,
            })
            .expect_err("collision with unmatched live row must reject");
        assert!(matches!(
            dup_unmatched,
            crate::Error::RejectedConstraint { ref constraint, .. } if constraint == "unique"
        ));
    }
}
