// SPDX-License-Identifier: BUSL-1.1

//! CONVERT COLLECTION execution: catalog read, replicated re-encode, catalog
//! write.
//!
//! The re-encode is a `ReplicatedWrite::CollectionConvert` entry in the
//! collection's data-group log, and the catalog write follows on the metadata
//! log. A crash between the two leaves every replica's rows and modes in step
//! with the data log. Running the statement again finds the rows converted and
//! writes the catalog row.
//!
//! Accepted targets are `document_schemaless`, `document_strict` and `kv`.
//! The columnar, timeseries and spatial engines are creation-time choices and
//! are rejected here. A conversion that leaves a trigger unable to fire on the
//! target engine is refused.

use crate::control::server::shared::ddl::neutral::rewrite_propose::rewrite_collection;
use nodedb_types::DatabaseId;
use std::time::Duration;

use sonic_rs;

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::pgwire::types::error_to_sqlstate;
use crate::control::server::shared::write_admission::{check_mirror_writable, check_wal_writable};
use crate::control::state::SharedState;
use crate::control::wal_replication::propose::propose_replicated_entry;
use crate::control::wal_replication::{ReplicatedEntry, ReplicatedWrite};
use nodedb_physical::physical_plan::StorageMode;

use super::super::super::result::{DdlError, DdlResult};
use super::super::trigger::engine_support::check_conversion_keeps_triggers;
use super::column_defs::parse_convert_sql;
use super::fields::converted_fields;
use super::source_key::{bind_source_key, source_key};
use super::support::err;
use super::typeguard_columns::{carry_guard_clauses, typeguards_to_column_defs};

/// How long the statement waits for the conversion to apply on this node.
const CONVERT_TIMEOUT: Duration = Duration::from_secs(3600);

/// The storage mode a collection type's rows hold.
fn storage_mode_of(collection_type: &nodedb_types::CollectionType) -> StorageMode {
    match collection_type {
        nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(schema)) => {
            StorageMode::Strict {
                schema: schema.clone(),
            }
        }
        nodedb_types::CollectionType::KeyValue(config) => StorageMode::Strict {
            schema: config.schema.clone(),
        },
        nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        | nodedb_types::CollectionType::Columnar(_) => StorageMode::Schemaless,
    }
}

/// CONVERT COLLECTION <name> TO <target_type> [(<col_defs>)]
pub async fn convert_collection(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let (collection, target_type, explicit_columns) = parse_convert_sql(sql)?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &collection,
        "convert collections",
    )?;
    let tenant_id = identity.tenant_id;

    // Refused before the proposal: a mirror takes its rows from its source.
    check_mirror_writable(state, database_id, crate::event::EventSource::User, || {
        Ok(true)
    })
    .map_err(|e| DdlError::from_error(&e))?;
    check_wal_writable(state).map_err(|e| DdlError::from_error(&e))?;

    // Validate collection exists.
    let catalog = state.credentials.catalog();

    let mut coll = catalog
        .get_collection(database_id, tenant_id.as_u64(), &collection)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| err("42P01", format!("collection '{collection}' does not exist")))?;
    let tree_refs =
        crate::control::server::shared::ddl::neutral::permission_tree::find_active_permission_tree_dependents(
            catalog,
            database_id,
            tenant_id.as_u64(),
            &collection,
        )
        .map_err(|e| DdlError::from_error(&e))?;
    if !tree_refs.is_empty() {
        return Err(err(
            "2BP01",
            format!(
                "cannot convert collection '{collection}': referenced by active permission tree(s) \
                 on ({}); run ALTER COLLECTION ... DROP PERMISSION_TREE first",
                tree_refs.join(", ")
            ),
        ));
    }
    // The record the conversion is planned from.
    let seen = coll.clone();

    if coll.hash_chain {
        let refusal =
            crate::control::server::shared::ddl::neutral::collection::enforcement::EnforcementDeclError::HashChainConvert {
                collection: collection.clone(),
            };
        return Err(err(refusal.sqlstate(), refusal.to_string()));
    }

    // Build columns before dispatch — needed for both Data Plane and catalog.
    // The converted schema keeps the source's key column, and each guard's
    // DEFAULT / VALUE is carried onto the column it names.
    // Every CONVERT target keys a row by one column, which a composite key
    // has no form for.
    if !coll.composite_declared_key().is_empty() {
        return Err(err(
            "0A000",
            format!(
                "cannot CONVERT '{collection}': its composite PRIMARY KEY ({}) has no \
                 one-column key on the target engine",
                coll.composite_declared_key().join(", ")
            ),
        ));
    }
    ensure_convertible_document_collection(&collection, &coll)?;
    let key = source_key(&coll.collection_type, coll.single_declared_key());
    let (columns, generated_sources): (Option<Vec<nodedb_types::columnar::ColumnDef>>, _) =
        match target_type.as_str() {
            "document_strict" | "kv" => {
                let explicit = explicit_columns.is_some();
                let mut cols = match explicit_columns {
                    Some(cols) => cols,
                    None if !coll.type_guards.is_empty() => {
                        typeguards_to_column_defs(&coll.type_guards)?
                    }
                    None => {
                        return Err(err(
                            "42601",
                            "CONVERT TO strict requires column definitions or active typeguards",
                        ));
                    }
                };
                bind_source_key(&mut cols, &key, explicit)?;
                let generated = carry_guard_clauses(
                    &mut cols,
                    &coll.type_guards,
                    target_type == "document_strict",
                )?;
                (Some(cols), generated)
            }
            _ => (None, Vec::new()),
        };

    let schema_json_for_dp = if let Some(ref cols) = columns {
        sonic_rs::to_string(cols)
            .map_err(|e| DdlError::internal(format!("schema serialization: {e}")))?
    } else {
        String::new()
    };

    // The catalog row's new type. Built before the conversion is proposed, so
    // every replica takes the mode this row names.
    let new_type = match target_type.as_str() {
        "document_schemaless" => nodedb_types::CollectionType::document(),
        "document_strict" | "kv" => {
            let Some(columns) = columns else {
                return Err(DdlError::internal(
                    "columns missing for a document_strict/kv target",
                ));
            };
            // The declared-field record follows the converted columns, as
            // `CREATE COLLECTION` records them.
            coll.fields = converted_fields(&columns, &generated_sources);
            // A bitemporal collection keeps its flag across the CONVERT, so
            // its strict schema carries the reserved version columns the Data
            // Plane encoded every version with.
            let schema = if coll.bitemporal {
                nodedb_types::columnar::StrictSchema::new_bitemporal(columns)
                    .map_err(|e| err("42P16", format!("bitemporal strict schema: {e}")))?
            } else {
                nodedb_types::columnar::StrictSchema {
                    columns,
                    version: 1,
                    dropped_columns: Vec::new(),
                    bitemporal: false,
                }
            };
            if target_type == "kv" {
                nodedb_types::CollectionType::kv(schema)
            } else {
                nodedb_types::CollectionType::strict(schema)
            }
        }
        _ => {
            return Err(err(
                "42601",
                format!("unsupported target type: {target_type}"),
            ));
        }
    };

    check_conversion_keeps_triggers(catalog, database_id, tenant_id, &collection, &new_type)?;

    // Both modes come from the catalog types with the same match as
    // `build_doc_config_from_stored`, so the Data Plane decodes the rows the way
    // the collection's own register path does.
    let source_storage_mode = storage_mode_of(&coll.collection_type);
    let target_storage_mode = storage_mode_of(&new_type);
    let generation = coll
        .storage_conversion
        .as_ref()
        .map_or(0, |conversion| conversion.generation)
        + 1;

    // The converted descriptor passes the catalog's size limits before any
    // row moves, so a conversion never lands rows its catalog row refuses.
    let mut converted = coll.clone();
    converted.collection_type = new_type.clone();
    crate::control::catalog_entry::collection_limits::check_stored_collection(&converted).map_err(
        |e| {
            let (_, code, message) = error_to_sqlstate(&e);
            err(code, message)
        },
    )?;

    // Every replica re-encodes at one position of the collection's data-group
    // log (strict = Binary Tuple). A row the target refuses refuses the entry
    // on every replica, and the catalog keeps its row.
    let vshard = nodedb_types::CollectionKey::from_bare(database_id, &collection).vshard();
    let qualified = nodedb_types::QualifiedCollection::new(database_id, &collection);
    let entry = ReplicatedEntry::new(
        tenant_id.as_u64(),
        database_id.as_u64(),
        vshard.as_u32(),
        ReplicatedWrite::CollectionConvert {
            collection: collection.clone(),
            target_type: target_type.clone(),
            schema_json: schema_json_for_dp,
            source_storage_mode: source_storage_mode.clone(),
            target_storage_mode,
            generation,
            incarnation: coll.incarnation,
        },
    )
    .naming([qualified.as_str()]);
    let proposer = state
        .async_raft_proposer()
        .map_err(|e| DdlError::from_error(&e))?;
    let deadline = tokio::time::Instant::now() + CONVERT_TIMEOUT;
    // A Data-Plane verdict (a row breaking the target schema, say) keeps its
    // own typed SQLSTATE instead of collapsing to a generic internal error.
    propose_replicated_entry(state, proposer, entry, deadline)
        .await
        .map_err(|e| {
            let (_, code, message) = error_to_sqlstate(&e);
            err(code, message)
        })?;

    coll.storage_conversion = Some(nodedb_physical::physical_plan::StorageConversion {
        generation,
        incarnation: coll.incarnation,
        source: source_storage_mode,
    });
    coll.collection_type = new_type;
    // The strict or KV schema is also stored as JSON, as `CREATE COLLECTION`
    // stores it. ALTER and generated-column registration read that copy.
    coll.timeseries_config = match &coll.collection_type {
        nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(schema)) => Some(
            sonic_rs::to_string(schema)
                .map_err(|e| DdlError::internal(format!("schema serialization: {e}")))?,
        ),
        nodedb_types::CollectionType::KeyValue(config) => Some(
            sonic_rs::to_string(config)
                .map_err(|e| DdlError::internal(format!("schema serialization: {e}")))?,
        ),
        nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Schemaless)
        | nodedb_types::CollectionType::Columnar(_) => None,
    };
    // The key column the converted rows are keyed by. A system row id is no
    // declared key.
    coll.declared_primary_key = if key != nodedb_types::ROWID_COLUMN {
        vec![key.clone()]
    } else {
        Vec::new()
    };

    // A strict or KV schema subsumes type checking: carry each guard's CHECK
    // onto a CHECK constraint, then drop the guards. Their DEFAULT / VALUE
    // already reached the converted columns.
    if matches!(target_type.as_str(), "document_strict" | "kv") && !coll.type_guards.is_empty() {
        for guard in &coll.type_guards {
            if let Some(ref check_expr) = guard.check_expr {
                // Avoid duplicate names.
                let name = format!("_guard_{}", guard.field);
                if !coll.check_constraints.iter().any(|c| c.name == name) {
                    coll.check_constraints.push(
                        crate::control::security::catalog::types::CheckConstraintDef {
                            name,
                            check_sql: check_expr.clone(),
                            has_subquery: false,
                        },
                    );
                }
            }
        }
        coll.type_guards.clear();
    }

    // The converted record and its data conversion follow from the record read
    // above. A record changed since then refuses the statement.
    let (outcome, converted_row) = rewrite_collection(state, &seen, |row| {
        if row.descriptor_version != seen.descriptor_version {
            return Err(err(
                "40001",
                format!(
                    "collection '{}' changed during CONVERT; retry the statement",
                    seen.name
                ),
            ));
        }
        *row = coll;
        Ok(Vec::new())
    })
    .await?;

    // Refresh this node's Data Plane `doc_configs` entry to the NEW storage
    // mode. Without this, every later read of the collection resolves its
    // body format from the pre-conversion entry until the process restarts.
    // A durable apply refreshed it in its post-apply.
    crate::control::server::shared::ddl::neutral::collection::register_proposed_collection(
        state,
        outcome,
        &converted_row,
    )
    .await
    .map_err(|e| DdlError::from_error(&e))?;

    tracing::info!(
        %collection,
        target_type,
        tenant = tenant_id.as_u64(),
        "collection converted"
    );

    Ok(vec![DdlResult::Status {
        command: "CONVERT COLLECTION".to_string(),
        rows_affected: None,
    }])
}

/// Refuse `CONVERT` on non-document source collections (`columnar`,
/// `timeseries`, `spatial`, `kv`, CRDT, and vector-primary).
fn ensure_convertible_document_collection(
    collection: &str,
    coll: &crate::control::security::catalog::StoredCollection,
) -> Result<(), DdlError> {
    if coll.crdt {
        return Err(err(
            "0A000",
            format!(
                "cannot CONVERT '{collection}': CRDT collections reconcile outside document \
                 storage conversion"
            ),
        ));
    }
    if coll.primary == nodedb_types::PrimaryEngine::Vector || coll.vector_primary.is_some() {
        return Err(err(
            "0A000",
            format!(
                "cannot CONVERT '{collection}': vector-primary collections cannot be converted"
            ),
        ));
    }
    match &coll.collection_type {
        nodedb_types::CollectionType::Document(_) => Ok(()),
        nodedb_types::CollectionType::Columnar(profile) => Err(err(
            "0A000",
            format!(
                "cannot CONVERT '{collection}': {} collections cannot be converted",
                profile.as_str()
            ),
        )),
        nodedb_types::CollectionType::KeyValue(_) => Err(err(
            "0A000",
            format!("cannot CONVERT '{collection}': key-value collections cannot be converted"),
        )),
    }
}

#[cfg(test)]
#[path = "driver_tests.rs"]
mod tests;
