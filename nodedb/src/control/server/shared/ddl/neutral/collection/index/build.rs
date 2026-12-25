// SPDX-License-Identifier: BUSL-1.1

//! Build a secondary index committed in the `Building` state: backfill it on
//! every replica through the collection's data group, then mark it `Ready`.
//!
//! An autocommit `CREATE INDEX` runs this at once. Inside an explicit
//! transaction the statement buffers the `Building` entry and defers this to
//! COMMIT, so a ROLLBACK leaves no index entry behind.

use crate::control::catalog_entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::catalog::{IndexBuildState, IndexKind, StoredIndex};
use crate::control::server::shared::session::ddl_effect::SecondaryIndexBuild;
use crate::control::state::SharedState;

use super::super::super::super::result::DdlError;

/// Validate that no two rows currently visible in `build.collection` violate
/// the UNIQUE constraint of `build`, without mutating the catalog or engine.
///
/// When `txn_id` is `Some`, the scan merges that transaction's staged overlay
/// rows so intra-transaction duplicates fail fast at statement time and before
/// COMMIT finalizes DDL or dispatches sibling buffered DML.
pub(crate) async fn validate_unique_index_candidates(
    state: &SharedState,
    build: &SecondaryIndexBuild,
    txn_id: Option<crate::types::TxnId>,
) -> Result<(), DdlError> {
    if !build.unique {
        return Ok(());
    }
    if crate::control::server::shared::session::ddl_buffer::is_unregistered_buffered_collection(
        build.database_id,
        build.tenant_id.as_u64(),
        &build.collection,
    ) {
        return Ok(());
    }
    let Some(coll) = state
        .credentials
        .catalog()
        .get_collection(
            build.database_id,
            build.tenant_id.as_u64(),
            &build.collection,
        )
        .map_err(|e| DdlError::from_error(&e))?
        .filter(|c| c.is_active)
    else {
        return Ok(());
    };
    if coll.collection_type.is_kv()
        || matches!(
            coll.collection_type,
            nodedb_types::CollectionType::Columnar(_)
        )
    {
        return Ok(());
    }
    let parsed_predicate = match build.predicate.as_deref() {
        Some(text) => Some(
            crate::engine::document::predicate::IndexPredicate::parse(text).ok_or_else(|| {
                DdlError::internal(format!("partial-index predicate failed to parse: {text}"))
            })?,
        ),
        None => None,
    };
    let scan_plan = crate::bridge::envelope::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(
                build.database_id,
                &build.collection,
            ),
            limit: usize::MAX,
            offset: 0,
            sort_keys: Vec::new(),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            distinct: false,
            projection: Vec::new(),
            computed_columns: Vec::new(),
            window_functions: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            prefilter: None,
        },
    );
    let gateway = state
        .installed_gateway()
        .map_err(|e| DdlError::from_error_in_context("unique index validation scan", &e))?;
    let gw_ctx = crate::control::gateway::core::QueryContext {
        tenant_id: build.tenant_id,
        trace_id: crate::types::TraceId::ZERO,
        database_id: build.database_id,
        txn_id,
        linearizable: true,
    };
    let payloads = gateway
        .execute_internal_outcome(&gw_ctx, scan_plan)
        .await
        .map_err(|e| DdlError::from_error_in_context("unique index validation scan", &e))?
        .payloads;
    let crs = crate::control::crs_context::catalog_crs_context(state.credentials.catalog());
    check_unique_rows(&payloads, build, parsed_predicate.as_ref(), &crs)
}

fn extract_row_index_values(
    row: &crate::control::server::response_shape::types::ShapedRow,
    path: &str,
    is_array: bool,
) -> Vec<String> {
    let normalized = path
        .strip_prefix("$.")
        .or_else(|| path.strip_prefix('$'))
        .unwrap_or(path);
    let mut segments = normalized.split('.').filter(|s| !s.is_empty());
    let Some(first) = segments.next() else {
        return Vec::new();
    };
    let Some(mut current) = row.get(first) else {
        return Vec::new();
    };
    for segment in segments {
        let nodedb_types::Value::Object(map) = current else {
            return Vec::new();
        };
        let Some(next) = map.get(segment) else {
            return Vec::new();
        };
        current = next;
    }
    match current {
        nodedb_types::Value::Array(arr) if is_array => {
            arr.iter().filter_map(row_value_to_index_string).collect()
        }
        val => row_value_to_index_string(val).into_iter().collect(),
    }
}

fn row_value_to_index_string(val: &nodedb_types::Value) -> Option<String> {
    match val {
        nodedb_types::Value::String(s)
        | nodedb_types::Value::Uuid(s)
        | nodedb_types::Value::Ulid(s) => Some(s.clone()),
        nodedb_types::Value::Integer(n) => Some(n.to_string()),
        nodedb_types::Value::Float(f) => serde_json::Number::from_f64(*f).map(|n| n.to_string()),
        nodedb_types::Value::Bool(b) => Some(b.to_string()),
        nodedb_types::Value::Decimal(d) => Some(d.to_string()),
        nodedb_types::Value::Duration(d) => Some(d.to_string()),
        nodedb_types::Value::DateTime(dt) | nodedb_types::Value::NaiveDateTime(dt) => {
            Some(dt.to_string())
        }
        _ => None,
    }
}

fn check_unique_rows(
    payloads: &[Vec<u8>],
    build: &SecondaryIndexBuild,
    parsed_predicate: Option<&crate::engine::document::predicate::IndexPredicate>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<(), DdlError> {
    let mut seen: std::collections::HashMap<String, String> = std::collections::HashMap::new();
    let mut row_idx: usize = 0;
    for payload in payloads {
        let rows =
            crate::control::server::shared::ddl::neutral::query_functions::helpers::scan_rows(
                payload,
            )?;
        for row in &rows {
            let doc_id = row
                .get(nodedb_types::DEFAULT_IDENTITY_COLUMN)
                .and_then(
                    crate::control::server::shared::ddl::neutral::query_functions::helpers::value_text,
                )
                .unwrap_or_else(|| format!("<row:{row_idx}>"));
            row_idx += 1;
            let extracted = if let Some(pred) = parsed_predicate {
                let doc = serde_json::Value::Object(
                    crate::control::server::response_shape::cell::row_to_wire_json(row),
                );
                if !pred.evaluate_json(&doc, crs) {
                    continue;
                }
                crate::engine::document::store::extract_index_values(
                    &doc,
                    &build.extraction_path,
                    build.is_array,
                )
            } else {
                extract_row_index_values(row, &build.extraction_path, build.is_array)
            };
            for raw in extracted {
                let stored = if build.case_insensitive {
                    raw.to_lowercase()
                } else {
                    raw
                };
                if let Some(prev) = seen.get(&stored)
                    && prev != &doc_id
                {
                    return Err(DdlError::from_error(&crate::Error::RejectedConstraint {
                        collection: build.collection.clone(),
                        constraint: "unique".to_string(),
                        detail: format!(
                            "unique index backfill: duplicate value '{stored}' on '{}' \
                             (existing '{prev}', new '{doc_id}')",
                            build.extraction_path
                        ),
                    }));
                }
                seen.insert(stored, doc_id.clone());
            }
        }
    }
    Ok(())
}

/// Backfill `build` on every replica and flip it to `Ready`. Autocommit
/// `CREATE INDEX` and its deferred form at COMMIT both build through here.
///
/// A failed build returns its own error, such as SQLSTATE 23505 for a UNIQUE
/// duplicate, after the index is removed. When the removal fails too, the
/// error names both faults and the `DROP INDEX` that finishes the removal.
pub(crate) async fn build_secondary_index(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> Result<(), DdlError> {
    let Err(failure) = backfill_and_mark_ready(state, build).await else {
        return Ok(());
    };
    let Err(removal) = remove_failed_build(state, build).await else {
        return Err(failure);
    };
    crate::diag::index_rollback_failed(
        &removal,
        build.database_id.as_u64(),
        build.tenant_id.as_u64(),
        &build.collection,
        &build.index_name,
    );
    let name = &build.index_name;
    Err(DdlError {
        message: format!(
            "{}; removing the failed index '{name}' on '{}' also failed: {removal}; run DROP \
             INDEX {name} to remove it",
            failure.message, build.collection
        ),
        ..failure
    })
}

async fn backfill_and_mark_ready(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> Result<(), DdlError> {
    if !backfill_secondary_index(state, build).await? {
        return Ok(());
    }
    crate::fail_point_err!("create_index::before_mark_ready", |detail: String| {
        DdlError::internal(detail)
    });
    mark_ready(state, build).await
}

/// Whether `coll` holds the `Building` index this statement created: its name
/// and its spec. An index of the same name with another spec belongs to
/// another statement.
fn is_this_build(index: &StoredIndex, build: &SecondaryIndexBuild) -> bool {
    index.name == build.index_name
        && index.state == IndexBuildState::Building
        && index.field == build_path(&build.extraction_path, build.is_array)
        && index.unique == build.unique
        && index.case_insensitive == build.case_insensitive
        && index.predicate == build.predicate
}

/// Remove the index a failed build left: its engine entries, then its
/// `StoredIndex` entry, index record and owner row in one catalog batch.
async fn remove_failed_build(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> crate::Result<()> {
    crate::fail_point_err!(
        "create_index::before_failed_build_removal",
        |detail: String| crate::Error::Internal { detail }
    );
    // The engine entries go first, so a failure here leaves the records
    // `DROP INDEX` resolves.
    if let Some(coll) = state.credentials.catalog().get_collection(
        build.database_id,
        build.tenant_id.as_u64(),
        &build.collection,
    )? && coll.indexes.iter().any(|i| is_this_build(i, build))
    {
        super::teardown::purge_secondary_entries(
            state,
            &super::teardown::SecondaryEntries {
                tenant_id: build.tenant_id,
                database_id: build.database_id,
                coll: &coll,
                index_name: &build.index_name,
                field: &build_path(&build.extraction_path, build.is_array),
            },
        )
        .await
        .map_err(|e| crate::Error::Internal { detail: e.message })?;
    }
    propose_catalog_batch_async(state, |catalog| {
        let Some(mut coll) = catalog.get_collection(
            build.database_id,
            build.tenant_id.as_u64(),
            &build.collection,
        )?
        else {
            return Ok(Vec::new());
        };
        let Some(pos) = coll.indexes.iter().position(|i| is_this_build(i, build)) else {
            return Ok(Vec::new());
        };
        coll.indexes.remove(pos);
        Ok(vec![
            CatalogEntry::PutCollection(Box::new(coll)),
            CatalogEntry::DeleteIndexRecord {
                database_id: build.database_id.as_u64(),
                tenant_id: build.tenant_id.as_u64(),
                name: build.index_name.clone(),
                collection: build.collection.clone(),
                kind: IndexKind::Secondary,
            },
            CatalogEntry::DeleteOwner {
                object_type: IndexKind::Secondary.owner_object_type().to_string(),
                database_id: build.database_id.as_u64(),
                tenant_id: build.tenant_id.as_u64(),
                object_name: build.index_name.clone(),
            },
        ])
    })
    .await?;
    Ok(())
}

/// Backfill `build` on every replica without flipping the catalog descriptor
/// to `Ready`. Returns `Ok(true)` if the backfill ran, or `Ok(false)` when the
/// collection or index no longer exists.
///
/// Backfill failures (including SQLSTATE 23505 UNIQUE violations) are rolled
/// back by [`build_secondary_index`] so no `Building` index remains.
async fn backfill_secondary_index(
    state: &SharedState,
    build: &SecondaryIndexBuild,
) -> Result<bool, DdlError> {
    let SecondaryIndexBuild {
        tenant_id,
        database_id,
        collection,
        index_name,
        extraction_path,
        is_array,
        unique,
        case_insensitive,
        predicate,
    } = build;
    let (tenant_id, database_id) = (*tenant_id, *database_id);
    let catalog = state.credentials.catalog();
    let Some(coll) = catalog
        .get_collection(database_id, tenant_id.as_u64(), collection)
        .map_err(|e| DdlError::from_error(&e))?
        .filter(|coll| coll.indexes.iter().any(|i| &i.name == index_name))
    else {
        return Ok(false);
    };

    // A key-value collection's rows live in the KV engine, which keeps its
    // own secondary indexes: the index is built there, with a backfill.
    if coll.collection_type.is_kv() {
        let field = super::kv_index::kv_field(
            collection,
            &build_path(extraction_path, *is_array),
            &super::kv_index::KvIndexOptions {
                unique: *unique,
                case_insensitive: *case_insensitive,
                predicate: predicate.as_deref(),
            },
        )?;
        super::kv_index::register_kv_index(state, tenant_id, database_id, &coll, &field).await?;
        return Ok(true);
    }

    // The build proposal carries this node's metadata floor, so each replica
    // applies it only after the Building catalog entry. Every replica of the
    // collection's vShard builds from the rows it holds at the build's log
    // position, and adds the index to the paths it maintains in the same
    // transaction. Every write after the build maintains it. A UNIQUE
    // duplicate refuses the build on every replica with `23505`, and no
    // replica maintains the index.
    let backfill_plan = crate::bridge::envelope::PhysicalPlan::Document(
        nodedb_physical::physical_plan::DocumentOp::BackfillIndex {
            collection: nodedb_types::QualifiedCollection::new(database_id, collection),
            path: extraction_path.clone(),
            is_array: *is_array,
            unique: *unique,
            case_insensitive: *case_insensitive,
            predicate: predicate.clone(),
            owner: nodedb_physical::physical_plan::DocIndexOwner::Named(index_name.clone()),
            // The `Building` descriptor the build derives from. A retire of
            // the same name committed before it carries a lower fence.
            fence: crate::control::doc_index_install::doc_index_fence(&coll),
        },
    );
    super::engine_step::propose_index_step(
        state,
        tenant_id,
        database_id,
        collection,
        backfill_plan,
        "index backfill",
    )
    .await?;

    Ok(true)
}

/// The path as the statement named it: an array path keeps its `[]` suffix.
fn build_path(extraction_path: &str, is_array: bool) -> String {
    if is_array {
        format!("{extraction_path}[]")
    } else {
        extraction_path.to_string()
    }
}

/// Flip the built index to `Ready` on a fresh read under the DDL preparation
/// lock, so a concurrent mutation of the collection is folded in before the
/// index vector is rewritten. A collection or index dropped meanwhile leaves
/// nothing to flip.
async fn mark_ready(state: &SharedState, build: &SecondaryIndexBuild) -> Result<(), DdlError> {
    propose_catalog_batch_async(state, |catalog| {
        let Some(mut ready_coll) = catalog
            .get_collection(
                build.database_id,
                build.tenant_id.as_u64(),
                &build.collection,
            )?
            .filter(|c| c.indexes.iter().any(|i| i.name == build.index_name))
        else {
            return Ok(Vec::new());
        };
        for idx in ready_coll.indexes.iter_mut() {
            if idx.name == build.index_name {
                idx.state = IndexBuildState::Ready;
            }
        }
        Ok(vec![CatalogEntry::PutCollection(Box::new(ready_coll))])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;
    Ok(())
}
