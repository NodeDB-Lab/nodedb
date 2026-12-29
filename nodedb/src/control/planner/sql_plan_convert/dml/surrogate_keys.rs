// SPDX-License-Identifier: BUSL-1.1

//! The surrogate keys a batch of write plans resolves while it converts, read
//! off the plans before conversion. Each batch derives its keys the way the
//! plan's converter does, so conversion finds every key already answered.
//!
//! A key this module does not derive is still correct: conversion records it
//! as a miss, and the bind step resolves it and converts the plan again.

use nodedb_sql::types::{
    CtePlan, EngineType, InsertArrayPlan, InsertPlan, KvInsertPlan, SqlPlan, SqlValue,
    TimeseriesIngestPlan, UpsertPlan, VectorPrimaryDeletePlan, VectorPrimaryInsertPlan,
    VectorPrimaryUpdatePlan,
};

use nodedb_array::types::coord::value::CoordValue;
use nodedb_sql::types_array::ArrayInsertRow;

use super::super::convert::ConvertContext;
use super::super::value::{sql_value_to_key_bytes, sql_value_to_string};
use super::crdt_gate::document_collection_is_crdt;
use super::insert::{
    composite_identity_keys, composite_key_columns, declared_primary_key_name, doc_identity_keys,
    fresh_identity_count, is_auto_rowid_pk,
};

/// The keys of one collection that one plan resolves.
pub(in super::super) struct KeyBatch<'p> {
    /// The collection name as the plan names it. The converter builds the
    /// collection key from this same name.
    pub collection: &'p str,
    pub pks: Vec<Vec<u8>>,
    /// Whether conversion binds an absent key (a write that creates the row)
    /// or only reads the key's binding.
    pub binds: bool,
    /// How many rows conversion mints a fresh surrogate for.
    pub fresh: usize,
    /// For an `INSERT INTO ARRAY`: the plan's rows and their coerced
    /// coordinates. The bind step keeps them with `pks`, so conversion
    /// coerces and encodes no coordinate again.
    pub array_rows: Option<ArrayBatchRows<'p>>,
}

/// The rows of one `INSERT INTO ARRAY` plan and their coerced coordinates,
/// in row order.
pub(in super::super) struct ArrayBatchRows<'p> {
    pub rows: &'p [ArrayInsertRow],
    pub coords: Vec<Vec<CoordValue>>,
}

/// The key batches of every plan in `plans`, in plan order. A plan whose
/// conversion resolves no key yields none.
///
/// A plan whose keys cannot be read yet yields none either: an
/// `INSERT INTO ARRAY` whose array an earlier statement of the batch
/// creates, say. Its conversion reports the real error or records its keys.
pub(in super::super) fn plan_key_batches<'p>(
    plans: &'p [SqlPlan],
    ctx: &ConvertContext,
) -> Vec<KeyBatch<'p>> {
    let mut batches = Vec::new();
    for plan in plans {
        collect_key_batches(plan, ctx, &mut batches);
    }
    batches
}

/// The key batches of `plan` and of every plan it converts with it: a CTE's
/// definitions and outer statement (`WITH ... INSERT`), and the inputs of a
/// join, set operation, aggregate or subquery.
fn collect_key_batches<'p>(
    plan: &'p SqlPlan,
    ctx: &ConvertContext,
    batches: &mut Vec<KeyBatch<'p>>,
) {
    match plan {
        SqlPlan::Cte(CtePlan { definitions, outer }) => {
            for (_, definition) in definitions {
                collect_key_batches(definition, ctx, batches);
            }
            collect_key_batches(outer, ctx, batches);
        }
        SqlPlan::Join { left, right, .. }
        | SqlPlan::Intersect { left, right, .. }
        | SqlPlan::Except { left, right, .. } => {
            collect_key_batches(left, ctx, batches);
            collect_key_batches(right, ctx, batches);
        }
        SqlPlan::Union { inputs, .. } => {
            for input in inputs {
                collect_key_batches(input, ctx, batches);
            }
        }
        SqlPlan::Aggregate { input, .. } | SqlPlan::Subquery { input, .. } => {
            collect_key_batches(input, ctx, batches);
        }
        _ => {
            if let Ok(Some(batch)) = plan_key_batch(plan, ctx) {
                batches.push(batch);
            }
        }
    }
}

fn plan_key_batch<'p>(
    plan: &'p SqlPlan,
    ctx: &ConvertContext,
) -> crate::Result<Option<KeyBatch<'p>>> {
    let batch = match plan {
        SqlPlan::Insert(InsertPlan {
            collection,
            rows,
            primary_key,
            ..
        })
        | SqlPlan::Upsert(UpsertPlan {
            collection,
            rows,
            primary_key,
            ..
        }) => match primary_key.as_deref() {
            Some(pk) => row_identity_batch(ctx, collection, pk, rows)?,
            None => {
                if composite_key_columns(ctx, ctx.collection_key(collection))?.is_empty() {
                    return Ok(None);
                }
                row_identity_batch(ctx, collection, nodedb_types::DEFAULT_IDENTITY_COLUMN, rows)?
            }
        },
        SqlPlan::VectorPrimaryInsert(VectorPrimaryInsertPlan {
            collection,
            rows,
            primary_key: Some(primary_key),
            ..
        }) => {
            let rows: Vec<Vec<(String, SqlValue)>> = rows
                .iter()
                .map(|row| {
                    row.payload_fields
                        .iter()
                        .map(|(k, v)| (k.clone(), v.clone()))
                        .collect()
                })
                .collect();
            row_identity_batch(ctx, collection, primary_key, &rows)?
        }
        SqlPlan::KvInsert(KvInsertPlan {
            collection,
            entries,
            ..
        }) => KeyBatch {
            collection,
            pks: entries
                .iter()
                .filter(|(key, _)| !matches!(key, SqlValue::Null))
                .filter_map(|(key, _)| sql_value_to_key_bytes(key).ok())
                .collect(),
            binds: true,
            fresh: 0,
            array_rows: None,
        },
        SqlPlan::Update {
            collection,
            engine,
            target_keys,
            ..
        } => match engine {
            // A KV UPDATE resolves each key through the binding path.
            EngineType::KeyValue => KeyBatch {
                collection,
                pks: kv_keys(target_keys),
                binds: true,
                fresh: 0,
                array_rows: None,
            },
            EngineType::Timeseries | EngineType::Columnar | EngineType::Spatial => {
                return Ok(None);
            }
            // A CRDT UPDATE creates an absent key. A document UPDATE only
            // reads the binding. A document UPDATE naming several keys
            // converts to one predicate write, which resolves no key.
            _ => {
                let crdt = !target_keys.is_empty()
                    && document_collection_is_crdt(ctx, ctx.collection_key(collection))?;
                if !crdt && target_keys.len() > 1 {
                    return Ok(None);
                }
                KeyBatch {
                    collection,
                    pks: document_keys(target_keys),
                    binds: crdt,
                    fresh: 0,
                    array_rows: None,
                }
            }
        },
        // A document point read resolves its key's binding read-only.
        SqlPlan::PointGet {
            collection,
            engine: EngineType::DocumentSchemaless | EngineType::DocumentStrict,
            key_value,
            ..
        } => KeyBatch {
            collection,
            pks: document_keys(std::slice::from_ref(key_value)),
            binds: false,
            fresh: 0,
            array_rows: None,
        },
        SqlPlan::Delete {
            collection,
            engine,
            target_keys,
            ..
        } => match engine {
            EngineType::KeyValue
            | EngineType::Timeseries
            | EngineType::Columnar
            | EngineType::Spatial => return Ok(None),
            _ => KeyBatch {
                collection,
                pks: document_keys(target_keys),
                binds: false,
                fresh: 0,
                array_rows: None,
            },
        },
        SqlPlan::VectorPrimaryDelete(VectorPrimaryDeletePlan {
            collection,
            target_keys,
            ..
        })
        | SqlPlan::VectorPrimaryUpdate(VectorPrimaryUpdatePlan {
            collection,
            target_keys,
            ..
        }) => KeyBatch {
            collection,
            pks: document_keys(target_keys),
            binds: false,
            fresh: 0,
            array_rows: None,
        },
        // Every timeseries row takes a fresh identity.
        SqlPlan::TimeseriesIngest(TimeseriesIngestPlan {
            collection, rows, ..
        }) => KeyBatch {
            collection,
            pks: Vec::new(),
            binds: true,
            fresh: rows.len(),
            array_rows: None,
        },
        SqlPlan::InsertArray(InsertArrayPlan { name, rows, .. }) => {
            let keys = super::super::array_convert::insert_array_cell_keys(
                name,
                rows,
                ctx.tenant_id,
                ctx,
            )?;
            KeyBatch {
                collection: name,
                pks: keys.pks,
                binds: true,
                fresh: 0,
                array_rows: Some(ArrayBatchRows {
                    rows,
                    coords: keys.coords,
                }),
            }
        }
        _ => return Ok(None),
    };
    Ok((!batch.pks.is_empty() || batch.fresh > 0).then_some(batch))
}

/// The content keys of rows whose identity comes from the collection's
/// primary key, found as the insert converters find them.
fn row_identity_batch<'p>(
    ctx: &ConvertContext,
    collection: &'p str,
    primary_key: &str,
    rows: &[Vec<(String, SqlValue)>],
) -> crate::Result<KeyBatch<'p>> {
    let declared = if is_auto_rowid_pk(primary_key) {
        None
    } else {
        declared_primary_key_name(ctx, ctx.collection_key(collection))?
    };
    // A composite columnar key content-addresses each row by every key
    // column, as `columnar_row_surrogates` mints it.
    let composite_key = composite_key_columns(ctx, ctx.collection_key(collection))?;
    if !composite_key.is_empty() {
        return Ok(KeyBatch {
            collection,
            pks: composite_identity_keys(&composite_key, rows)
                .into_iter()
                .map(String::into_bytes)
                .collect(),
            binds: true,
            // A row that leaves a key column NULL is refused, never minted.
            fresh: 0,
            array_rows: None,
        });
    }
    Ok(KeyBatch {
        collection,
        pks: doc_identity_keys(primary_key, declared.as_deref(), rows)
            .into_iter()
            .map(String::into_bytes)
            .collect(),
        binds: true,
        fresh: fresh_identity_count(primary_key, declared.as_deref(), rows),
        array_rows: None,
    })
}

/// A document key's bytes: its rendered string, skipping SQL NULL literals.
fn document_keys(target_keys: &[SqlValue]) -> Vec<Vec<u8>> {
    target_keys
        .iter()
        .filter(|key| !matches!(key, SqlValue::Null))
        .map(|key| sql_value_to_string(key).into_bytes())
        .collect()
}

/// A KV key's bytes. A key that has no byte form is left to conversion, which
/// reports it.
fn kv_keys(target_keys: &[SqlValue]) -> Vec<Vec<u8>> {
    target_keys
        .iter()
        .filter_map(|key| sql_value_to_key_bytes(key).ok())
        .collect()
}

#[cfg(test)]
#[path = "surrogate_keys_tests.rs"]
mod tests;
