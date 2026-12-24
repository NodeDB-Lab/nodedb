// SPDX-License-Identifier: BUSL-1.1

//! The width rule of a statement's staged vectors.
//!
//! COMMIT install indexes each staged document, columnar and KV row into its
//! registered vector indexes, and refuses a value that is no vector or has
//! another width. No client is left to answer there, so the statement that
//! stages the row fails here with the same error. The reads are the install's
//! own: `schemaless_vector_cell`, `columnar_vector_cell`, `kv_vector_cell`.
//!
//! An index with no width fixed takes the width of the first vector it
//! stores. The staged rows of one field must then share one width.
//!
//! A strict document needs no check: its encoding holds each vector to the
//! declared column width, and `CREATE VECTOR INDEX` refuses another one.

use std::collections::{HashMap, HashSet};

use nodedb_physical::physical_plan::{KvOp, PhysicalPlan, written_collections};
use nodedb_types::columnar::ColumnarSchema;
use nodedb_types::value::Value;

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::doc_format::decode_document_value;
use crate::data::executor::handlers::columnar_write::ColumnarSearchTarget;
use crate::data::executor::handlers::kv::search_index::KvSearchTarget;
use crate::data::executor::handlers::point::apply_put::field_dimension_mismatch;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::handlers::vector_direct_row::VectorIndexKey;
use crate::data::executor::row_shape::kv_row_to_doc;
use crate::data::executor::sparse_body_format::SparseBodyFormat;
use crate::types::{DatabaseId, TenantId, TxnId};

type CollKey = (DatabaseId, TenantId, String);

/// The indexed vector fields of one collection, with how its staged bodies
/// read. Each field carries the key its index config sits under.
enum VectorFields {
    Columnar(ColumnarSchema, Vec<(VectorIndexKey, String, Option<usize>)>),
    Kv(Vec<(VectorIndexKey, String)>),
    Schemaless(Vec<(VectorIndexKey, String)>),
}

/// One vector of a staged row.
struct StagedVector {
    field: String,
    width: usize,
    /// Whether the field's index holds a width already.
    fixed: bool,
}

impl CoreLoop {
    /// Check what the commit install refuses in the rows `plan` staged at or
    /// after journal position `marker`: a geometry in another SRID, and a
    /// vector its index does not take. Changes nothing.
    pub(in crate::data::executor) fn check_staged_index_cells(
        &self,
        txn_id: TxnId,
        scope: (DatabaseId, TenantId),
        plan: &PhysicalPlan,
        marker: usize,
    ) -> crate::Result<()> {
        self.check_staged_geometry_srids(txn_id, scope, plan, marker)?;
        self.check_staged_vectors(txn_id, scope, plan, marker)
    }

    fn check_staged_vectors(
        &self,
        txn_id: TxnId,
        (database_id, tenant_id): (DatabaseId, TenantId),
        plan: &PhysicalPlan,
        marker: usize,
    ) -> crate::Result<()> {
        if !matches!(
            plan,
            PhysicalPlan::Document(_) | PhysicalPlan::Columnar(_) | PhysicalPlan::Kv(_)
        ) {
            return Ok(());
        }
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(());
        };
        let mut collections = written_collections(std::slice::from_ref(plan));
        // A transfer also stages the row at its destination.
        if let PhysicalPlan::Kv(KvOp::TransferItem {
            dest_collection, ..
        }) = plan
        {
            collections.push(dest_collection.to_string());
        }
        for collection in collections {
            let coll_key = (database_id, tenant_id, collection);
            let Some(fields) = self.staged_vector_fields(txn_id, &coll_key)? else {
                continue;
            };
            let touched = overlay.slots_touched_since(marker, &coll_key)?;
            let own: HashSet<u32> = touched.iter().map(|slot| slot.surrogate).collect();
            // The width each open field's staged rows must hold.
            let mut required: HashMap<String, usize> = HashMap::new();
            for slot in &touched {
                let Some(Staged::Put(body)) = &slot.after else {
                    continue;
                };
                for vector in self.staged_vectors(&coll_key, &fields, body)? {
                    if vector.fixed {
                        continue;
                    }
                    let expected = match required.get(&vector.field) {
                        Some(width) => *width,
                        None => {
                            let earlier = self
                                .earlier_staged_width(txn_id, &coll_key, &fields, &vector, &own)?;
                            let width = earlier.unwrap_or(vector.width);
                            required.insert(vector.field.clone(), width);
                            width
                        }
                    };
                    if vector.width != expected {
                        return Err(field_dimension_mismatch(
                            &vector.field,
                            expected,
                            vector.width,
                        ));
                    }
                }
            }
        }
        Ok(())
    }

    /// The indexed vector fields of `coll_key`. `None` when it has none, so
    /// no staged body is decoded.
    fn staged_vector_fields(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
    ) -> crate::Result<Option<VectorFields>> {
        let (database_id, tenant_id, collection) = coll_key;
        let (db, tid) = (database_id.as_u64(), tenant_id.as_u64());
        if let Some(schema) = self.columnar_txn_schema(coll_key, Some(txn_id))? {
            let fields = self.columnar_registered_vector_fields(db, tid, collection, &schema);
            return Ok((!fields.is_empty()).then_some(VectorFields::Columnar(schema, fields)));
        }
        let stages_kv = self
            .txn_overlays
            .get(&txn_id)
            .is_some_and(|overlay| overlay.stages_kv_rows(coll_key));
        if stages_kv || self.is_kv_collection(db, tid, collection) {
            let fields = self.kv_registered_vector_fields(db, tid, collection);
            return Ok((!fields.is_empty()).then_some(VectorFields::Kv(fields)));
        }
        match self.sparse_body_format(*database_id, *tenant_id, collection) {
            SparseBodyFormat::Document => {
                let fields = self.schemaless_vector_keys(db, tid, collection);
                Ok((!fields.is_empty()).then_some(VectorFields::Schemaless(fields)))
            }
            // A vector-primary row is held to its width when it stages.
            SparseBodyFormat::Strict(_) | SparseBodyFormat::VectorSidecar => Ok(None),
        }
    }

    /// The vectors the staged put `body` holds in `fields`.
    ///
    /// # Errors
    ///
    /// A body its engine does not read, a value that is no vector, and a
    /// width the field's index or column refuses.
    fn staged_vectors(
        &self,
        (database_id, tenant_id, collection): &CollKey,
        fields: &VectorFields,
        body: &[u8],
    ) -> crate::Result<Vec<StagedVector>> {
        let (db, tid) = (database_id.as_u64(), tenant_id.as_u64());
        let mut held = Vec::new();
        let mut hold = |params_key: &VectorIndexKey,
                        field: &str,
                        floats: Option<Vec<f32>>,
                        column: Option<usize>| {
            if let Some(floats) = floats {
                let store_key = Self::vector_index_key(db, tid, collection, field);
                held.push(StagedVector {
                    field: field.to_owned(),
                    width: floats.len(),
                    fixed: column.is_some() || self.vector_width_is_fixed(&store_key, params_key),
                });
            }
        };
        match fields {
            VectorFields::Columnar(schema, fields) => {
                let row = nodedb_types::value_from_msgpack(body).map_err(|e| {
                    crate::Error::Serialization {
                        format: "msgpack".into(),
                        detail: format!("staged row of '{collection}' does not decode: {e}"),
                    }
                })?;
                // A synced geometry document is no positional row.
                let Value::Array(values) = row else {
                    return Ok(held);
                };
                let target = ColumnarSearchTarget {
                    database_id: db,
                    tid,
                    collection,
                    schema,
                };
                for (params_key, field, column) in fields {
                    let spec = (params_key, field.as_str(), *column);
                    let floats = self.columnar_vector_cell(target, &values, spec)?;
                    hold(params_key, field, floats, *column);
                }
            }
            VectorFields::Kv(fields) => {
                // The key column holds no vector, so its text is not needed.
                let (_, doc) = kv_row_to_doc(&[], body)?;
                // The install indexes nothing of a value that is no object.
                let Ok(Value::Object(row)) = decode_document_value(&doc) else {
                    return Ok(held);
                };
                let target = KvSearchTarget::new(db, tid, collection);
                for (params_key, field) in fields {
                    let floats = self.kv_vector_cell(target, &row, (params_key, field.as_str()))?;
                    hold(params_key, field, floats, None);
                }
            }
            VectorFields::Schemaless(fields) => {
                // The install indexes nothing of a body that is no object.
                let Ok(Value::Object(row)) = decode_document_value(body) else {
                    return Ok(held);
                };
                let scope = (db, tid, collection.as_str());
                for (params_key, field) in fields {
                    let floats = self.schemaless_vector_cell(scope, params_key, field, &row)?;
                    let column = self.declared_schemaless_vector_dim(db, tid, collection, field);
                    hold(params_key, field, floats, column);
                }
            }
        }
        Ok(held)
    }

    /// The width of `vector`'s field in the first staged row outside the
    /// slots `own` that holds one. Those rows passed this check, so they
    /// share it.
    fn earlier_staged_width(
        &self,
        txn_id: TxnId,
        coll_key: &CollKey,
        fields: &VectorFields,
        vector: &StagedVector,
        own: &HashSet<u32>,
    ) -> crate::Result<Option<usize>> {
        let Some(overlay) = self.txn_overlays.get(&txn_id) else {
            return Ok(None);
        };
        for item in overlay.iter_for_collection(coll_key) {
            let (surrogate, staged) = item?;
            if own.contains(&surrogate) {
                continue;
            }
            let Staged::Put(body) = &*staged else {
                continue;
            };
            let held = self
                .staged_vectors(coll_key, fields, body)?
                .into_iter()
                .find(|earlier| earlier.field == vector.field);
            if let Some(earlier) = held {
                return Ok(Some(earlier.width));
            }
        }
        Ok(None)
    }
}

#[cfg(test)]
#[path = "stage_vectors_tests.rs"]
mod tests;
