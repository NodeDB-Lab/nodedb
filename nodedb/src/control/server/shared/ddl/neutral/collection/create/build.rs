// SPDX-License-Identifier: BUSL-1.1

//! Shared implementation behind `CREATE COLLECTION` and `CREATE TABLE`.
//!
//! The two surface DDLs differ in only five places: the
//! error label ("collection" vs "table"), whether an empty column list is
//! allowed, the default `CollectionType` when no engine is named (schemaless
//! vs strict), the audit-log verb, and the response tag. Everything in
//! between — name validation, duplicate check, engine validation, schema
//! construction, vector-primary parsing, flag validation, `StoredCollection`
//! assembly, propose+apply, SERIAL sequence auto-creation, vector-field
//! auto-config — is identical and runs here. The
//! result is the protocol-neutral [`DdlResult`] / [`DdlError`].
//!
//! [`build_and_persist`] is the single body; [`Variant`] supplies the five
//! differences declaratively. Name/flag validation lives in
//! [`build_flags`], vector-primary resolution in [`build_primary_engine`],
//! the dropped-row purge in `purge_dropped`, and post-create side effects in
//! [`build_post_create`].

use nodedb_types::DatabaseId;

use crate::control::propose_outcome::ProposeOutcome;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::catalog::propose_batch_and_apply_async;
use crate::control::server::shared::session::create_guard::CreateGuard;
use crate::control::state::SharedState;

use super::super::super::super::result::{DdlError, DdlResult};
use super::super::crdt_generated::refuse_crdt_generated_field;
use super::super::enforcement::{
    parse_and_validate_balanced_clause, resolve_custom_type_columns, validate_hash_chain_flags,
    validate_hash_chain_storage,
};
use super::engine_option::validate_engine_name;
use super::request::CreateCollectionRequest;

use super::super::super::create_propose::{Created, propose_all_if_free};
use super::build_columns::refuse_unsupported_composite_key;
pub(in crate::control::server::shared::ddl::neutral::collection) use super::build_columns::schemaless_generated_fields;
use super::build_flags::{
    authorize_dropped_collection_replace, declare_hash_chain_columns, err, resolve_crdt_flag,
    validate_balanced_storage, validate_crdt_signing_storage, validate_name,
};
use super::build_post_create::{
    log_vector_fields, refuse_taken_sequences, serial_sequence_entries,
};
use super::build_primary_engine::{resolve_primary_engine, vector_engine_options};
use super::purge_dropped::purge_dropped;
use crate::control::server::shared::ddl::neutral::column_default::validate_column_defaults;
use crate::control::server::shared::ddl::neutral::declared_typmod::validate_declared_typmods;

/// Per-surface configuration. The fields are the entire surface-level
/// difference between `CREATE COLLECTION` and `CREATE TABLE`.
pub struct Variant {
    /// Object-class label used in the duplicate-name / empty-columns
    /// error messages and in the audit log entry.
    /// `"collection"` for CREATE COLLECTION, `"table"` for CREATE TABLE.
    pub label: &'static str,
    /// Response tag returned on success.
    /// `"CREATE COLLECTION"` / `"CREATE TABLE"`.
    pub response_tag: &'static str,
    /// CREATE TABLE requires a column list by convention; CREATE
    /// COLLECTION accepts an empty one (schemaless documents).
    pub require_columns: bool,
    /// `default_strict` argument to `build_collection_type` when no
    /// engine is named in WITH: CREATE COLLECTION → schemaless,
    /// CREATE TABLE → strict.
    pub default_strict: bool,
}

/// A proposed CREATE COLLECTION / CREATE TABLE.
pub struct CreatedCollection {
    /// The client response.
    pub results: Vec<DdlResult>,
    /// What the proposer did with the `PutCollection` entry. A durable outcome
    /// already registered the collection on every local core. A buffered one
    /// registered nothing.
    pub outcome: ProposeOutcome,
    /// The collection the entry carries.
    pub collection: StoredCollection,
    /// `true` when `IF NOT EXISTS` absorbed a concurrent create race; no
    /// catalog entry was written and callers must not fire a registration
    /// barrier.
    pub already_existed: bool,
}

/// Shared body. Validates the request, builds the
/// `StoredCollection`, replicates it through the metadata raft
/// group, and runs the post-create side effects (SERIAL sequence
/// auto-creation, vector-field logging, audit).
pub async fn build_and_persist(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &CreateCollectionRequest<'_>,
    database_id: DatabaseId,
    variant: &Variant,
) -> Result<CreatedCollection, DdlError> {
    let CreateCollectionRequest {
        name,
        engine,
        columns,
        options,
        flags,
        balanced_raw,
        if_not_exists,
    } = *req;

    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "collections and tables",
    )?;

    validate_name(name, variant.label)?;
    if variant.require_columns && columns.is_empty() {
        return Err(err(
            "42601",
            "CREATE TABLE requires a column list; for schemaless collections use CREATE COLLECTION"
                .to_string(),
        ));
    }

    // Refuse an invalid `DECIMAL(p,s)` typmod on every engine. It runs
    // before the DEFAULT gate, which reads the declared type to check a
    // literal against it.
    validate_declared_typmods(columns)?;
    // Refuse a DEFAULT the server cannot evaluate, or that the declared
    // column type cannot hold, here, not at the first INSERT. It runs before
    // any lifecycle guard or predecessor purge, so a rejected declaration
    // leaves the existing state untouched. A SERIAL
    // column carries no DEFAULT text yet; the `nextval` this build generates
    // for it names a registered function and clears the same gate.
    validate_column_defaults(columns)?;

    let tenant_id = identity.tenant_id;

    // A materialized-view definition durably owns its same-name target even if
    // a crash occurred between definition and target registration.
    let catalog = state.credentials.catalog();
    if catalog
        .get_materialized_view(database_id.as_u64(), tenant_id.as_u64(), name)
        .map_err(|error| DdlError::from_error(&error))?
        .is_some()
    {
        return Err(err(
            "42P07",
            format!("materialized view '{name}' already owns this collection name"),
        ));
    }

    // Collections and continuous aggregates share one relation namespace.
    if catalog
        .get_continuous_aggregate(database_id.as_u64(), tenant_id.as_u64(), name)
        .map_err(|error| DdlError::from_error(&error))?
        .is_some()
    {
        return Err(err(
            "42P07",
            format!("relation '{name}' already exists as a continuous aggregate"),
        ));
    }

    // Arrays and collections bind surrogates in one scope namespace keyed by
    // name, so a shared name would alias their bindings.
    if catalog
        .get_array_in_database(tenant_id, database_id, name)
        .map_err(|error| DdlError::from_error(&error))?
        .is_some()
    {
        return Err(err(
            "42P07",
            format!("relation '{name}' already exists as an array"),
        ));
    }

    // Check if the object already exists. A catalog-read fault must abort the
    // CREATE — proceeding as if no row exists can build a fresh collection
    // over a soft-deleted incarnation's still-present storage.
    let existing = catalog
        .get_collection(database_id, tenant_id.as_u64(), name)
        .map_err(|error| DdlError::from_error(&error))?;
    let dropped = match existing {
        Some(existing) if existing.is_active => {
            return name_exists(variant, if_not_exists, existing);
        }
        Some(existing) => {
            authorize_dropped_collection_replace(
                state,
                identity,
                database_id,
                &existing,
                variant.label,
            )?;
            Some(existing)
        }
        None => None,
    };
    let replacing_dropped = dropped.is_some();

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    let canonical_engine = validate_engine_name(engine, options)?;
    // `engine='vector'` builds a vector-primary collection: its implied
    // `primary='vector'` joins the options every later step reads.
    let resolved_options = vector_engine_options(canonical_engine, options)?;
    let options: &[(String, String)] = &resolved_options;
    let bitemporal_flag = flags.iter().any(|f| f == "BITEMPORAL");

    // Expand SERIAL / BIGSERIAL first, so every later reader of the column
    // list sees the backing type plus the `nextval` DEFAULT naming the
    // sequence `serial_sequence_entries` builds below.
    let (expanded_columns, serial_fields) =
        crate::control::server::shared::ddl::schema_validation::parse_fields_clause_from_pairs(
            name, columns,
        );

    // Resolve user-defined type names to TEXT for schema building.
    // Original names are preserved in `fields` for drop-protection.
    let resolved_columns: Vec<(String, String)> = resolve_custom_type_columns(
        &expanded_columns,
        state,
        database_id.as_u64(),
        tenant_id.as_u64(),
    );

    let (mut collection_type, columnar_schema_columns) =
        nodedb_sql::ddl_ast::build_collection_type(
            canonical_engine,
            &resolved_columns,
            options,
            bitemporal_flag,
            variant.default_strict,
        )
        .map_err(|e| match e {
            nodedb_sql::SqlError::Unsupported { .. } => err("0A000", e.to_string()),
            e => err("42601", e.to_string()),
        })?;
    declare_hash_chain_columns(
        &mut collection_type,
        flags.iter().any(|f| f == "HASH_CHAIN"),
    )?;

    let field_defs = schemaless_generated_fields(&collection_type, &expanded_columns)?;
    super::super::generated_validate::validate_generated_columns(
        state,
        identity,
        database_id,
        &collection_type,
        &expanded_columns,
    )?;

    let mut fields = expanded_columns.clone();
    if fields.is_empty() && !columnar_schema_columns.is_empty() {
        fields = columnar_schema_columns;
    }

    let schema_json = match &collection_type {
        nodedb_types::CollectionType::Document(nodedb_types::DocumentMode::Strict(schema)) => {
            sonic_rs::to_string(schema).ok()
        }
        nodedb_types::CollectionType::KeyValue(config) => sonic_rs::to_string(config).ok(),
        _ => None,
    };

    let (primary, vector_primary) =
        resolve_primary_engine(options, &expanded_columns, &fields, &collection_type)?;

    let append_only = flags.iter().any(|f| f == "APPEND_ONLY");
    let hash_chain = flags.iter().any(|f| f == "HASH_CHAIN");
    let bitemporal = bitemporal_flag;
    let crdt_signing_required = flags.iter().any(|flag| flag == "SIGNED_DELTAS");
    validate_hash_chain_flags(hash_chain, append_only)
        .map_err(|e| err(e.sqlstate(), e.to_string()))?;

    let crdt = resolve_crdt_flag(options, &collection_type)?;
    for field_def in &field_defs {
        refuse_crdt_generated_field(crdt, &field_def.name, field_def.is_generated)?;
    }
    validate_hash_chain_storage(hash_chain, crdt).map_err(|e| err(e.sqlstate(), e.to_string()))?;
    validate_crdt_signing_storage(
        crdt_signing_required,
        crdt,
        state.wal.payloads_authenticated(),
    )?;
    // Checked only against an ENFORCED schema. Custom-typed columns are
    // physically TEXT, so the resolved list is the one to check.
    //
    // A schemaless collection is deliberately not checked: its field list is
    // advisory, a write can carry any field whether or not it appears there,
    // and the commit-time check reads whatever the row actually holds. Refusing
    // a BALANCED column that is merely absent from that list will reject
    // `CREATE COLLECTION x WITH BALANCED ON (...)` — a declaration with no
    // column list at all, which is the ordinary schemaless spelling.
    let balanced =
        parse_and_validate_balanced_clause(balanced_raw.unwrap_or(""), &resolved_columns)
            .map_err(|e| err(e.sqlstate(), e.to_string()))?;
    validate_balanced_storage(crdt, balanced.is_some())?;

    let partition_strategy =
        nodedb_types::PartitionStrategy::default_for_collection_type(&collection_type);

    // Record every declared PRIMARY KEY column of the raw column list, in
    // schema order. Recorded on every engine so schemaless collections can
    // key their document id off it instead of the hardcoded `id` field;
    // harmless for strict/KV, which already track the PK on their schema.
    let declared_primary_key =
        crate::control::planner::sql_plan_convert::dml::declared_key_columns(&expanded_columns);
    refuse_unsupported_composite_key(&collection_type, &declared_primary_key)?;

    let coll = StoredCollection {
        tenant_id: tenant_id.as_u64(),
        name: name.to_string(),
        owner: identity.username.clone(),
        created_at: now,
        deactivated_at_ns: 0,
        storage_conversion: None,
        added_columns: Vec::new(),
        descriptor_version: 0,
        constraint_version: 0,
        crdt_signing_required,
        modification_hlc: nodedb_types::Hlc::ZERO,
        incarnation: nodedb_types::Hlc::ZERO,
        fields,
        field_defs,
        event_defs: Vec::new(),
        collection_type,
        timeseries_config: schema_json,
        conflict_policy: None,
        is_active: true,
        append_only,
        hash_chain,
        balanced,
        last_chain_hash: None,
        period_lock: None,
        retention_period: None,
        legal_holds: Vec::new(),
        state_constraints: Vec::new(),
        transition_checks: Vec::new(),
        type_guards: Vec::new(),
        check_constraints: Vec::new(),
        materialized_sums: Vec::new(),
        lvc_enabled: false,
        bitemporal,
        crdt,
        permission_tree_def: None,
        indexes: Vec::new(),
        size_bytes_estimate: 0,
        primary,
        vector_primary,
        partition_strategy,
        database_id,
        cloned_from: None,
        clone_status: nodedb_types::CloneStatus::default(),
        has_implicit_edges: false,
        declared_primary_key,
    };

    // A sequence name held by another sequence refuses the CREATE.
    let sequences =
        serial_sequence_entries(state, identity, database_id, name, &serial_fields, now)?;

    // A collection created or restored under the name since the read above is
    // kept: the purge takes the dropped incarnation only.
    if let Some(dropped) = &dropped
        && let Some(live) = purge_dropped(state, identity, dropped, variant.label).await?
    {
        return name_exists(variant, if_not_exists, live);
    }

    // The apply of a new incarnation clears the name's storage before the
    // engine registers, on every node, this one included.
    // A plain create checks the name again under the DDL preparation lock, so
    // a create that committed after the check above is refused, not replaced.
    // The collection and the sequences its defaults read commit together.
    // The name of each sequence is checked there too.
    // `CREATE ... IF NOT EXISTS` emits `PutCollectionIfAbsent` so a concurrent
    // create before COMMIT is absorbed without overwriting its schema. A plain
    // `CREATE` marks its buffered `PutCollection` so COMMIT fails with `42P07`
    // if another session created the same name first.
    let absent_only = if_not_exists && !replacing_dropped;
    let collection_entry = if absent_only {
        crate::control::catalog_entry::CatalogEntry::PutCollectionIfAbsent(Box::new(coll.clone()))
    } else {
        crate::control::catalog_entry::CatalogEntry::PutCollection(Box::new(coll.clone()))
    };
    let mut entries = vec![collection_entry];
    entries.extend(sequences.iter().cloned());
    let in_transaction = crate::control::server::shared::session::ddl_buffer::is_active();
    let outcome = if absent_only && in_transaction {
        propose_batch_and_apply_async(state, entries).await?
    } else {
        let guard = CreateGuard::new(variant.label, name, {
            let name = name.to_string();
            move |state| {
                Ok(state
                    .credentials
                    .catalog()
                    .get_collection(database_id, tenant_id.as_u64(), &name)
                    .map_err(|error| DdlError::from_error(&error))?
                    .is_some_and(|existing| existing.is_active))
            }
        });
        let created = propose_all_if_free(state, entries, guard, || {
            let types_now = resolve_custom_type_columns(
                &expanded_columns,
                state,
                database_id.as_u64(),
                tenant_id.as_u64(),
            );
            if types_now != resolved_columns {
                return Err(err(
                    "40001",
                    format!("a type that '{name}' uses changed during the CREATE; retry it"),
                ));
            }
            refuse_taken_sequences(state, &sequences).map(|()| false)
        })
        .await?;
        let Created::Proposed(outcome) = created else {
            return name_exists(variant, if_not_exists, coll);
        };
        outcome
    };
    if matches!(outcome, ProposeOutcome::Buffered) && !if_not_exists && !replacing_dropped {
        crate::control::server::shared::session::ddl_buffer::mark_collection_create_must_be_absent(
            database_id,
            tenant_id.as_u64(),
            name,
        );
    }

    log_vector_fields(name, &coll.fields);

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("created {} '{name}'", variant.label),
    );

    Ok(CreatedCollection {
        results: vec![DdlResult::Status {
            command: variant.response_tag.to_string(),
            rows_affected: None,
        }],
        outcome,
        collection: coll,
        already_existed: false,
    })
}

/// The answer for a name that a live collection holds: a skip under
/// `IF NOT EXISTS`, else `42P07`.
fn name_exists(
    variant: &Variant,
    if_not_exists: bool,
    collection: StoredCollection,
) -> Result<CreatedCollection, DdlError> {
    if !if_not_exists {
        return Err(err(
            "42P07",
            format!("{} '{}' already exists", variant.label, collection.name),
        ));
    }
    Ok(CreatedCollection {
        results: vec![DdlResult::Status {
            command: variant.response_tag.to_string(),
            rows_affected: None,
        }],
        outcome: ProposeOutcome::Buffered,
        collection,
        already_existed: true,
    })
}

#[cfg(test)]
#[path = "build_tests.rs"]
mod composite_key_tests;
