// SPDX-License-Identifier: BUSL-1.1

//! The SRID rule of a statement's staged geometries.
//!
//! An R-tree holds one SRID. COMMIT install refuses a geometry in another one,
//! so the statement that stages it fails here with the same error. A staged
//! geometry must be accepted by its field's committed tree, and must share one
//! SRID with the block's other staged rows of that field. NULL and EMPTY
//! geometry carry no SRID.

use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_plan::{PhysicalPlan, written_collections};
use nodedb_types::columnar::{ColumnType, ColumnarSchema, StrictSchema};
use nodedb_types::geometry::{Srid, SridGeometry};
use nodedb_types::value::Value;

use crate::bridge::envelope::{Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::columnar_write::geometry_index::cell_geometry;
use crate::data::executor::handlers::columnar_write::schema_has_geometry;
use crate::data::executor::handlers::transaction::overlay::{Staged, decode_staged_spatial_row};
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::data::executor::task::ExecutionTask;
use crate::types::{DatabaseId, TenantId, TxnId};

/// How the staged bodies of one collection read.
struct StagedShape<'a> {
    /// The layout of a columnar-family collection, `None` for a document one.
    columnar: Option<&'a ColumnarSchema>,
    /// The schema of a strict document collection.
    strict: Option<&'a StrictSchema>,
}

impl CoreLoop {
    /// Execute a `MetaOp::StageWrite` for an in-transaction point write. A
    /// statement that stages a geometry in a refused SRID stages nothing and
    /// fails with `Error::MixedSrid`.
    pub(in crate::data::executor) fn execute_stage_write(
        &mut self,
        task: &ExecutionTask,
        tid: u64,
        plan: &PhysicalPlan,
    ) -> Response {
        let Some(txn_id) = task.request.txn_id else {
            return self.route_stage_write(task, tid, plan);
        };
        let marker = self
            .txn_overlays
            .get(&txn_id)
            .map_or(0, |overlay| overlay.journal_len());
        let response = self.route_stage_write(task, tid, plan);
        if response.status != Status::Ok {
            return response;
        }
        let scope = (task.request.database_id, TenantId::new(tid));
        let Err(refusal) = self.check_staged_geometry_srids(txn_id, scope, plan, marker) else {
            return response;
        };
        match self.txn_overlay_mut(txn_id).rollback_to(marker) {
            Ok(()) => self.response_error(task, refusal),
            Err(e) => self.response_error(task, e),
        }
    }

    /// Check the geometries `plan` staged at or after journal position
    /// `marker`. Changes nothing.
    pub(in crate::data::executor) fn check_staged_geometry_srids(
        &self,
        txn_id: TxnId,
        (database_id, tenant_id): (DatabaseId, TenantId),
        plan: &PhysicalPlan,
        marker: usize,
    ) -> crate::Result<()> {
        if !matches!(
            plan,
            PhysicalPlan::Document(_) | PhysicalPlan::Columnar(_) | PhysicalPlan::Spatial(_)
        ) {
            return Ok(());
        }
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(());
        };
        let crs = self.crs_context();
        for collection in written_collections(std::slice::from_ref(plan)) {
            let coll_key = (database_id, tenant_id, collection);
            let columnar = self.columnar_txn_schema(&coll_key, Some(txn_id))?;
            // A columnar row indexes its geometry columns only.
            if matches!(plan, PhysicalPlan::Columnar(_))
                && columnar.as_ref().is_some_and(|s| !schema_has_geometry(s))
            {
                continue;
            }
            let format = self.sparse_body_format(database_id, tenant_id, &coll_key.2);
            let strict = match &format {
                SparseBodyFormat::Strict(strict) => Some(strict),
                SparseBodyFormat::Document => None,
                // A vector-primary sidecar row is not spatially indexed.
                SparseBodyFormat::VectorSidecar => continue,
            };
            let shape = StagedShape {
                columnar: columnar.as_ref(),
                strict,
            };
            let touched = overlay.slots_touched_since(marker, &coll_key)?;
            let own: HashSet<u32> = touched.iter().map(|slot| slot.surrogate).collect();
            // The SRID each field's staged rows must hold.
            let mut required: HashMap<String, Srid> = HashMap::new();
            for slot in &touched {
                let Some(Staged::Put(body)) = &slot.after else {
                    continue;
                };
                for (field, srid) in staged_geometries(body, &shape, &crs)? {
                    let expected = match required.get(&field) {
                        Some(expected) => *expected,
                        None => {
                            let committed = self
                                .spatial_indexes
                                .get(&(database_id, tenant_id, coll_key.2.clone(), field.clone()))
                                .filter(|tree| !tree.holds_nothing())
                                .map(|tree| tree.srid());
                            let expected = match committed {
                                Some(committed) => committed,
                                None => self
                                    .earlier_staged_srid(txn_id, &coll_key, &field, &shape, &own)?
                                    .unwrap_or(srid),
                            };
                            required.insert(field.clone(), expected);
                            expected
                        }
                    };
                    if srid != expected {
                        return Err(crate::Error::MixedSrid {
                            collection: coll_key.2.clone(),
                            field,
                            index_srid: expected.code(),
                            row_srid: srid.code(),
                        });
                    }
                }
            }
        }
        Ok(())
    }

    /// The SRID of `field` in the first staged row outside the slots `own`
    /// that holds a geometry there. Those rows passed this check, so they
    /// share it.
    fn earlier_staged_srid(
        &self,
        txn_id: TxnId,
        coll_key: &(DatabaseId, TenantId, String),
        field: &str,
        shape: &StagedShape<'_>,
        own: &HashSet<u32>,
    ) -> crate::Result<Option<Srid>> {
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(None);
        };
        let crs = self.crs_context();
        for item in overlay.iter_for_collection(coll_key) {
            let (surrogate, staged) = item?;
            if own.contains(&surrogate) {
                continue;
            }
            let Staged::Put(body) = &*staged else {
                continue;
            };
            let held = staged_geometries(body, shape, &crs)?
                .into_iter()
                .find(|(name, _)| name == field);
            if let Some((_, srid)) = held {
                return Ok(Some(srid));
            }
        }
        Ok(None)
    }
}

/// Each indexable geometry field of a staged body and its SRID, as the commit
/// install finds them: the geometry columns of a columnar row, every top-level
/// geometry field of a document.
fn staged_geometries(
    body: &[u8],
    shape: &StagedShape<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> crate::Result<Vec<(String, Srid)>> {
    let Some(doc) = decode_staged_spatial_row(body, shape.columnar, shape.strict)? else {
        return Ok(Vec::new());
    };
    let Value::Object(fields) = &doc else {
        return Ok(Vec::new());
    };
    let mut held = Vec::new();
    match shape.columnar {
        Some(schema) => {
            for column in &schema.columns {
                if column.column_type != ColumnType::Geometry {
                    continue;
                }
                let Some(cell) = fields.get(&column.name) else {
                    continue;
                };
                if let Some(geometry) = cell_geometry(cell, crs)? {
                    held.push((column.name.clone(), geometry.srid));
                }
            }
        }
        None => {
            for (name, value) in fields {
                let geometry = SridGeometry::from_value(value, crs)?;
                if let Some(geometry) = geometry.filter(|g| !g.is_empty()) {
                    held.push((name.clone(), geometry.srid));
                }
            }
        }
    }
    Ok(held)
}
