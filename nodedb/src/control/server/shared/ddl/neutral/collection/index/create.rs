// SPDX-License-Identifier: BUSL-1.1

//! `CREATE [UNIQUE] INDEX` on a collection field.
//!
//! CREATE INDEX mutates the owning [`StoredCollection`]'s `indexes` vector and
//! commits a `CatalogEntry::PutCollection`. The replicated applier's
//! `put_async` post-apply hook fans out a fresh `Register` to every node's
//! Data Plane (including this leader), so `doc_configs` reflects the new index
//! before the next write arrives.
//!
//! The index is also registered in the catalog index registry, which is what
//! `SHOW INDEXES` lists and `DROP INDEX` resolves. The ownership row backs
//! authorization and is filed under the collection's own database so a
//! database-scoped owner lookup finds it.
//!
//! [`StoredCollection`]: crate::control::security::catalog::StoredCollection

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::collection_limits::check_collection_limits;
use crate::control::metadata_proposer::{BatchOutcome, propose_catalog_batch_async};
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::{
    IndexBuildState, IndexKind, IndexRecordState, StoredIndex, SystemCatalog,
};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::index_registry::{
    IndexRegistration, index_name_holder, index_record_entry,
};
use crate::control::server::shared::ddl::owner::owner_entry;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::server::shared::session::ddl_effect::{DeferredDdlEffect, SecondaryIndexBuild};
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

use super::super::super::super::result::{DdlError, DdlResult};
use super::build::{build_secondary_index, validate_unique_index_candidates};
use super::commit::err;

/// Normalize a user-supplied field reference into the canonical JSON path
/// used by the sparse-index extraction (`$.field` / `$.nested.field`).
/// Plain column names gain the `$.` prefix; already-prefixed paths are
/// returned unchanged.
fn normalize_index_field(field: &str) -> String {
    if field.starts_with("$.") || field.starts_with('$') {
        field.to_string()
    } else {
        format!("$.{field}")
    }
}

/// Parsed `CREATE INDEX` request.
#[derive(Clone, Copy)]
pub struct CreateIndexRequest<'a> {
    pub is_unique: bool,
    pub index_name_opt: Option<&'a str>,
    pub collection: &'a str,
    pub field: &'a str,
    pub case_insensitive: bool,
    pub where_condition: Option<&'a str>,
    pub database_id: DatabaseId,
    /// `IF NOT EXISTS` — an index of this name that already exists makes the
    /// statement a successful no-op instead of SQLSTATE 42710. Only the
    /// name-already-taken checks are relaxed; every other failure (missing
    /// collection, permission denied, catalog read fault, backfill error)
    /// still surfaces. An index still `Building` is refused with 55000.
    pub if_not_exists: bool,
}

/// Successful completion tag for `CREATE INDEX`, shared by the real create
/// path and the `IF NOT EXISTS` no-op so a client cannot tell them apart.
fn create_index_ok() -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: "CREATE INDEX".to_string(),
        rows_affected: None,
    }]
}

/// Answer `IF NOT EXISTS` for a secondary index `collection` already holds.
///
/// A committed `Building` index enforces nothing yet, so it is refused with
/// SQLSTATE 55000. An index the open transaction created is `Building` only
/// inside that transaction, and COMMIT builds it or fails.
fn existing_index_ok(
    catalog: &SystemCatalog,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    index_name: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let building = catalog
        .get_committed_collection(database_id, tenant_id.as_u64(), collection)
        .map_err(|e| DdlError::from_error(&e))?
        .is_some_and(|c| {
            c.indexes
                .iter()
                .any(|i| i.name == index_name && i.state == IndexBuildState::Building)
        });
    if building {
        return Err(err(
            "55000",
            format!(
                "CREATE INDEX IF NOT EXISTS: index '{index_name}' on '{collection}' is still \
                 Building; wait for its CREATE INDEX to finish, or run DROP INDEX {index_name} \
                 and create it again"
            ),
        ));
    }
    Ok(create_index_ok())
}

/// A COMMIT check that `collection`'s committed record is still the one this
/// statement read.
fn unchanged_collection_guard(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
) -> Result<CreateGuard, DdlError> {
    let name = collection.to_string();
    let version = move |state: &SharedState| {
        state
            .credentials
            .catalog()
            .get_collection(database_id, tenant_id.as_u64(), &name)
            .map(|record| record.map(|record| record.descriptor_version))
            .map_err(|e| DdlError::from_error(&e))
    };
    let seen = ddl_buffer::without_overlay(|| version(state))?;
    CreateGuard::new("collection", collection, move |state| {
        Ok(version(state)? != seen)
    })
    .refusing_with(
        "40001",
        format!(
            "collection '{collection}' changed after CREATE INDEX in this transaction; \
             retry the transaction"
        ),
    )
    .observe_committed(state)
}

/// CREATE [UNIQUE] INDEX [IF NOT EXISTS] [name] ON <collection> (<field>) [WHERE condition]
///
/// Creates an index by appending a [`StoredIndex`] to the collection's
/// `indexes` vector and committing the mutation through `PutCollection`.
/// UNIQUE enforces uniqueness at write pre-commit. COLLATE NOCASE lowercases
/// the indexed value. WHERE defines a partial index predicate.
///
/// All fields are pre-parsed by the `nodedb-sql` AST layer.
pub async fn create_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &CreateIndexRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateIndexRequest {
        is_unique,
        index_name_opt,
        collection,
        field,
        case_insensitive,
        where_condition,
        database_id,
        if_not_exists,
    } = *req;
    if collection.is_empty() {
        return Err(err(
            "42601",
            "CREATE INDEX requires at least: ON <collection> (<field>)",
        ));
    }

    // Auto-generate name if omitted.
    let index_name = match index_name_opt {
        Some(n) if !n.is_empty() => n.to_string(),
        _ => format!("idx_{}_{}", collection, field),
    };

    let where_condition = where_condition.map(str::to_string);
    let tenant_id = identity.tenant_id;

    // Verify collection exists, capture it, and check CREATE permission.
    let catalog = state.credentials.catalog();
    let coll = match catalog.get_collection(database_id, tenant_id.as_u64(), collection) {
        Ok(Some(c)) if c.is_active => c,
        _ => {
            return Err(err(
                "42P01",
                format!("collection '{collection}' does not exist"),
            ));
        }
    };

    let is_owner = coll.owner == identity.username;
    if !is_owner
        && !identity.is_superuser
        && !identity.has_role(&crate::control::security::identity::Role::TenantAdmin)
    {
        return Err(err(
            "42501",
            "permission denied: must be collection owner or admin to create indexes",
        ));
    }

    if let nodedb_types::CollectionType::Columnar(profile) = &coll.collection_type {
        let engine = profile.as_str();
        return Err(err(
            "0A000",
            format!(
                "collection '{collection}' uses engine '{engine}', which does not support \
                 secondary indexes"
            ),
        ));
    }

    // Reject duplicates within this collection. `IF NOT EXISTS` turns this
    // into a no-op, matching CREATE COLLECTION IF NOT EXISTS.
    if coll.indexes.iter().any(|i| i.name == index_name) {
        if if_not_exists {
            return existing_index_ok(catalog, database_id, tenant_id, collection, &index_name);
        }
        return Err(err(
            "42710",
            format!("index '{index_name}' already exists on '{collection}'"),
        ));
    }

    // Reject a name already taken by an index of any kind in this database:
    // the registry is keyed by name, so two kinds sharing one name will make
    // exactly one of them droppable. The registry read itself must still fail
    // loudly — only a genuine name collision is absorbed by `IF NOT EXISTS`.
    if let Some(existing) =
        index_name_holder(state, database_id, tenant_id, &index_name, "CREATE INDEX")?
    {
        if if_not_exists
            && existing.is_active
            && existing.state != IndexRecordState::Dropping
            && existing.collection == collection
            && existing.kind == IndexKind::Secondary
        {
            return existing_index_ok(catalog, database_id, tenant_id, collection, &index_name);
        }
        return Err(err(
            "42710",
            format!(
                "index '{index_name}' already exists on '{}' ({})",
                existing.collection,
                existing.kind.display_type()
            ),
        ));
    }

    let index_owner = coll.owner.clone();
    let canonical_field = normalize_index_field(field);
    let is_array = canonical_field.ends_with("[]");
    let extraction_path = canonical_field
        .strip_suffix("[]")
        .unwrap_or(&canonical_field)
        .to_string();

    // A key-value collection's index lives in the KV engine, which indexes
    // one top-level field by equality. Refuse what it cannot build before
    // any catalog entry is written.
    if coll.collection_type.is_kv() {
        super::kv_index::kv_field(
            collection,
            &canonical_field,
            &super::kv_index::KvIndexOptions {
                unique: is_unique,
                case_insensitive,
                predicate: where_condition.as_deref(),
            },
        )?;
    }

    // Building→Ready pipeline. Phase 1 commits the `Building` descriptor, the
    // index identity record, and the ownership row in one metadata batch. A
    // failed build (such as SQLSTATE 23505) removes all three. A crash before
    // that leaves a `Building` index that `DROP INDEX` removes.
    // Readers skip `Building` indexes (the planner filters to `Ready`).
    // A collection created in this same transaction that has never been
    // flushed to Data Plane cores has zero rows by construction: mark the
    // index `Ready` directly in the buffered `PutCollection` so COMMIT
    // coalesces everything into a single `RegisterBatch` barrier instead
    // of firing extra post-commit `mark_ready` barriers.
    let freshly_created_empty = ddl_buffer::is_unregistered_buffered_collection(
        database_id,
        tenant_id.as_u64(),
        collection,
    );
    let build = SecondaryIndexBuild {
        tenant_id,
        database_id,
        collection: collection.to_string(),
        index_name: index_name.clone(),
        extraction_path,
        is_array,
        unique: is_unique,
        case_insensitive,
        predicate: where_condition.clone(),
    };
    // Inside an explicit transaction, pre-validate UNIQUE against committed
    // rows plus this transaction's staged overlay before buffering any DDL
    // descriptor. PostgreSQL fail-fast semantics: duplicates abort with 23505
    // at statement time rather than after COMMIT flushes sibling writes.
    if is_unique && !freshly_created_empty && ddl_buffer::is_active() {
        let txn_id = crate::control::server::shared::session::read_scope::current_txn_id();
        validate_unique_index_candidates(state, &build, txn_id).await?;
    }
    let mut building_index = Some(StoredIndex {
        name: index_name.clone(),
        field: canonical_field.clone(),
        unique: is_unique,
        case_insensitive,
        predicate: where_condition.clone(),
        state: if freshly_created_empty {
            IndexBuildState::Ready
        } else {
            IndexBuildState::Building
        },
        owner: index_owner.clone(),
    });
    let mut index_record = Some(index_record_entry(&IndexRegistration {
        database_id,
        tenant_id,
        name: &index_name,
        kind: IndexKind::Secondary,
        collection,
        fields: vec![canonical_field.clone()],
        // A secondary index tracks its build state on the collection's
        // `StoredIndex` entry.
        state: IndexRecordState::Ready,
    }));
    let mut owner_record = Some(owner_entry(
        IndexKind::Secondary.owner_object_type(),
        database_id.as_u64(),
        tenant_id,
        &index_name,
        &index_owner,
    ));

    // The entry below holds the whole collection record. Inside a transaction
    // COMMIT refuses it when another commit changed the record meanwhile.
    let guard = if ddl_buffer::is_active() {
        Some(unchanged_collection_guard(
            state,
            database_id,
            tenant_id,
            collection,
        )?)
    } else {
        None
    };

    // Another block can commit the same name on another collection meanwhile.
    let name_guard = if ddl_buffer::is_active() {
        let name = index_name.clone();
        let guard = CreateGuard::new("index", index_name.clone(), move |state| {
            Ok(index_name_holder(state, database_id, tenant_id, &name, "CREATE INDEX")?.is_some())
        });
        Some(guard.observe_committed(state)?)
    } else {
        None
    };

    let phase1 = propose_catalog_batch_async(state, |catalog| {
        let Some(mut current) = catalog
            .get_collection(database_id, tenant_id.as_u64(), collection)?
            .filter(|c| c.is_active)
        else {
            return Ok(Vec::new());
        };
        if current.indexes.iter().any(|i| i.name == index_name) {
            return Ok(Vec::new());
        }
        if let Some(holder) =
            catalog.get_index_record(database_id.as_u64(), tenant_id.as_u64(), &index_name)?
        {
            let committed_dropping = holder.state == IndexRecordState::Dropping
                && catalog
                    .get_committed_index_record(
                        database_id.as_u64(),
                        tenant_id.as_u64(),
                        &index_name,
                    )?
                    .is_some_and(|c| c.state == IndexRecordState::Dropping);
            if holder.state != IndexRecordState::Dropping || committed_dropping {
                return Ok(Vec::new());
            }
        }
        let (Some(idx), Some(rec), Some(own)) = (
            building_index.take(),
            index_record.take(),
            owner_record.take(),
        ) else {
            return Ok(Vec::new());
        };
        current.indexes.push(idx);
        let put_coll = CatalogEntry::PutCollection(Box::new(current));
        check_collection_limits(&put_coll)?;
        Ok(vec![put_coll, rec, own])
    })
    .await
    .map_err(|e| DdlError::from_error_in_context("metadata propose", &e))?;

    if phase1.outcome == BatchOutcome::Buffered {
        // The batch holds the collection record first, then the index record.
        if let Some(guard) = guard {
            ddl_buffer::attach_create_guard(phase1.entries.len(), guard);
        }
        if let Some(guard) = name_guard {
            ddl_buffer::attach_create_guard(phase1.entries.len() - 1, guard);
        }
    }

    if phase1.outcome == BatchOutcome::Empty {
        let current = catalog
            .get_collection(database_id, tenant_id.as_u64(), collection)
            .map_err(|e| DdlError::from_error(&e))?
            .filter(|c| c.is_active)
            .ok_or_else(|| err("42P01", format!("collection '{collection}' does not exist")))?;
        if current.indexes.iter().any(|i| i.name == index_name) {
            if if_not_exists {
                return existing_index_ok(catalog, database_id, tenant_id, collection, &index_name);
            }
            return Err(err(
                "42710",
                format!("index '{index_name}' already exists on '{collection}'"),
            ));
        }
        if let Some(existing) =
            index_name_holder(state, database_id, tenant_id, &index_name, "CREATE INDEX")?
        {
            if if_not_exists
                && existing.is_active
                && existing.state != IndexRecordState::Dropping
                && existing.collection == collection
                && existing.kind == IndexKind::Secondary
            {
                return existing_index_ok(catalog, database_id, tenant_id, collection, &index_name);
            }
            return Err(err(
                "42710",
                format!(
                    "index '{index_name}' already exists on '{}' ({})",
                    existing.collection,
                    existing.kind.display_type()
                ),
            ));
        }
        return Err(err(
            "42P01",
            format!("collection '{collection}' does not exist"),
        ));
    }

    // Phase 2 and 3: backfill on every node, then flip the index to `Ready`.
    // Inside an explicit transaction the build waits for COMMIT after the
    // buffered entries land; a ROLLBACK discards all three together.
    if !freshly_created_empty {
        let deferred =
            ddl_buffer::defer_effect(DeferredDdlEffect::SecondaryIndexBuild(build.clone()));
        if !deferred {
            build_secondary_index(state, &build).await?;
        }
    }

    let kind = if is_unique { "unique index" } else { "index" };
    let ci = if case_insensitive {
        " COLLATE NOCASE"
    } else {
        ""
    };
    let cond = where_condition
        .as_deref()
        .map(|c| format!(" WHERE {c}"))
        .unwrap_or_default();
    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("created {kind} '{index_name}' on '{collection}' ({canonical_field}){ci}{cond}"),
    );

    Ok(create_index_ok())
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
