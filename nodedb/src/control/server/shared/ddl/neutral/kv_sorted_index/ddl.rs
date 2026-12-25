// SPDX-License-Identifier: BUSL-1.1

//! `CREATE SORTED INDEX` / `DROP SORTED INDEX`.
//!
//! Creation registers the index in the catalog index registry, which is what
//! binds the index name to the collection it was built over. Every later read
//! of the index — `RANK`, `TOPK`, `RANGE`, `SORTED_COUNT` — names only the
//! index, so that record is the sole thing that can resolve the collection
//! those reads must be authorized against.

use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;

use crate::control::metadata_proposer::propose_catalog_batch_async;
use crate::control::security::audit::AuditEvent;
use crate::control::security::catalog::{IndexKind, StoredIndexRecord};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::owner::owner_delete_entry;
use crate::control::server::shared::ddl::sql_parse::parse_ident_token;
use crate::control::server::shared::session::create_guard::ParentCollection;
use crate::control::server::shared::session::ddl_buffer;
use crate::control::server::shared::session::ddl_effect::DeferredDdlEffect;
use crate::control::server::shared::session::deadline;
use crate::control::state::SharedState;
use crate::types::DatabaseId;
use nodedb_physical::physical_plan::{KvOp, PhysicalPlan};

use super::super::super::index_registry::{
    IndexRegistration, index_name_holder, index_record_delete_entry, index_record_entry,
    propose_delete_index_record,
};
use super::super::super::result::{DdlError, DdlResult};
use super::super::index_create::{IndexCreate, KindCheck, propose_new_index, unexpected_block};
use super::super::refuse_gate::RefusingReadGate;
use super::dispatch::{SortedIndexTarget, drop_in_engine, register_in_engine};
use super::gate::owning_collection;
use super::parse::{ddl_err, parse_sort_columns};
use super::tail::{IndexTail, parse_index_tail};

/// Building the index reads every row of the collection into the order-stat
/// tree, so the caller must be allowed to read it, and a read policy makes the
/// index underivable: it is shared by every reader, so one principal's
/// filtered view will answer other principals' `TOPK` from rows that were
/// never indexed.
const CREATE_WHAT: &str =
    "CREATE SORTED INDEX, which backfills the index from every row of the collection";

/// Handle `CREATE SORTED INDEX name ON collection (col DIR, ...) KEY key_col [WINDOW ...]`
pub async fn create_sorted_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "sorted indexes",
    )?;
    // Extract optional IF NOT EXISTS and index name token-by-token so
    // arbitrary whitespace (tabs, newlines, repeated spaces) is accepted.
    let rest = nodedb_types::strip_prefix_ascii_case_insensitive(sql, "CREATE SORTED INDEX ")
        .ok_or_else(|| ddl_err("42601", "expected CREATE SORTED INDEX"))?;
    let mut tokens = rest.split_whitespace();
    let first = tokens
        .next()
        .ok_or_else(|| ddl_err("42601", "missing index name"))?;
    let (if_not_exists, name_token) = if first.eq_ignore_ascii_case("IF") {
        match (tokens.next(), tokens.next()) {
            (Some(not_tok), Some(exists_tok))
                if not_tok.eq_ignore_ascii_case("NOT")
                    && exists_tok.eq_ignore_ascii_case("EXISTS") =>
            {
                let name = tokens
                    .next()
                    .ok_or_else(|| ddl_err("42601", "missing index name"))?;
                (true, name)
            }
            _ => return Err(ddl_err("42601", "expected IF NOT EXISTS")),
        }
    } else {
        (false, first)
    };
    let index_name = parse_ident_token(name_token)?;

    // Extract collection name after ON.
    let on_pos = find_ascii_case_insensitive(sql, " ON ")
        .ok_or_else(|| ddl_err("42601", "missing ON clause"))?;
    let after_on = sql
        .get(on_pos + 4..)
        .ok_or_else(|| ddl_err("42601", "missing collection name after ON"))?
        .trim();
    let collection = parse_ident_token(
        after_on
            .split_whitespace()
            .next()
            .ok_or_else(|| ddl_err("42601", "missing collection name after ON"))?,
    )?;

    // Extract sort columns from parentheses.
    let paren_start = sql
        .find('(')
        .ok_or_else(|| ddl_err("42601", "missing '(' for sort columns"))?;
    let paren_end = sql
        .find(')')
        .ok_or_else(|| ddl_err("42601", "missing ')' for sort columns"))?;
    let cols_str = sql
        .get(paren_start + 1..paren_end)
        .ok_or_else(|| ddl_err("42601", "missing '(' before ')' for sort columns"))?;
    let sort_columns = parse_sort_columns(cols_str)?;

    // KEY column and optional WINDOW clause, from the original text so quoted
    // identifiers keep their case.
    let tail = sql
        .get(paren_end + 1..)
        .ok_or_else(|| ddl_err("42601", "missing KEY clause"))?;
    let IndexTail { key_column, window } = parse_index_tail(tail, &sort_columns)?;

    let tenant_id = identity.tenant_id;
    let parent = match state
        .credentials
        .catalog()
        .get_collection(database_id, tenant_id.as_u64(), &collection)
        .map_err(|e| DdlError::from_error(&e))?
    {
        Some(c) if c.is_active => ParentCollection::of(&c),
        _ => {
            return Err(ddl_err(
                "42P01",
                format!("collection '{collection}' not found"),
            ));
        }
    };

    // The registry is keyed by name: a second index under a taken name
    // replaces the first one's record and leaves it undroppable.
    if let Some(taken) = index_name_holder(
        state,
        database_id,
        tenant_id,
        &index_name,
        "CREATE SORTED INDEX",
    )? {
        if if_not_exists && taken.collection == collection && taken.kind == IndexKind::Sorted {
            return Ok(vec![DdlResult::Status {
                command: "CREATE SORTED INDEX".to_string(),
                rows_affected: None,
            }]);
        }
        return Err(name_taken(&index_name, &taken));
    }

    let gate = RefusingReadGate::open(state, identity, database_id, &collection, CREATE_WHAT)?;
    gate.refuse_if_permission_tree(&collection, CREATE_WHAT)
        .await?;

    let fields: Vec<String> = sort_columns.iter().map(|(name, _)| name.clone()).collect();
    let plan = PhysicalPlan::Kv(KvOp::RegisterSortedIndex {
        collection: nodedb_types::QualifiedCollection::new(database_id, &collection),
        index_name: index_name.clone(),
        sort_columns,
        key_column,
        window_type: window.window_type,
        window_timestamp_column: window.timestamp_column,
        window_start_ms: window.start_ms,
        window_end_ms: window.end_ms,
    });

    // The records come first and the tree is built once they hold the name: a
    // registration replaces the tree of that name, so a create that loses the
    // name must never reach the engine. Inside an explicit transaction the
    // tree is built at COMMIT, so a ROLLBACK leaves no tree behind.
    let in_transaction = ddl_buffer::is_active();

    // Identity record and ownership: what resolves the index's owning
    // collection on every later read, what SHOW INDEXES lists, what DROP INDEX
    // resolves, and what authorizes a later DROP.
    let registration = IndexRegistration {
        database_id,
        tenant_id,
        name: &index_name,
        kind: IndexKind::Sorted,
        collection: &collection,
        fields,
        state: crate::control::security::catalog::IndexRecordState::Ready,
        parent,
    };
    match propose_new_index(
        state,
        &registration,
        index_record_entry(&registration),
        &identity.username,
        Vec::new(),
        KindCheck::None,
        "CREATE SORTED INDEX",
    )
    .await?
    {
        IndexCreate::Created => {}
        IndexCreate::NameTaken(taken) => {
            if if_not_exists && taken.collection == collection && taken.kind == IndexKind::Sorted {
                return Ok(vec![DdlResult::Status {
                    command: "CREATE SORTED INDEX".to_string(),
                    rows_affected: None,
                }]);
            }
            return Err(name_taken(&index_name, &taken));
        }
        IndexCreate::Blocked => return Err(unexpected_block("CREATE SORTED INDEX", &index_name)),
    }

    // Routed by the collection, not by the index name: the backfill this plan
    // performs reads the collection's rows out of the `KvEngine` of whichever
    // core executes it, and every later write that must keep the tree current
    // lands on the collection's own core. Registering anywhere else builds an
    // empty tree that no write ever updates.
    let response = if in_transaction {
        let deferred = ddl_buffer::defer_effect(DeferredDdlEffect::SortedIndexRegister {
            tenant_id,
            database_id,
            collection: collection.clone(),
            plan,
        });
        if !deferred {
            return Err(DdlError::internal(
                "CREATE SORTED INDEX: the transaction buffer took no entry to defer the \
                 index build on",
            ));
        }
        vec![DdlResult::Status {
            command: "CREATE SORTED INDEX".to_string(),
            rows_affected: None,
        }]
    } else {
        let target = SortedIndexTarget {
            tenant_id,
            database_id,
            collection: &collection,
        };
        match register_in_engine(state, &target, plan, "CREATE SORTED INDEX").await {
            Ok(response) => response,
            Err(error) => {
                remove_unbuilt_records(state, &registration).await;
                return Err(error);
            }
        }
    };

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("created sorted index '{index_name}' on '{collection}'"),
    );

    Ok(response)
}

/// Remove the records of an index whose tree the engine did not build, so the
/// name is free for a retry. Only records that still describe this index go.
async fn remove_unbuilt_records(state: &SharedState, registration: &IndexRegistration<'_>) {
    // The build can fail on the statement's own deadline.
    let _cleanup = deadline::enter_cleanup(state.tuning.network.default_deadline_secs);
    let (database_id, tenant_id) = (registration.database_id, registration.tenant_id);
    let removed = propose_catalog_batch_async(state, |catalog| {
        let current = catalog.get_index_record(
            database_id.as_u64(),
            tenant_id.as_u64(),
            registration.name,
        )?;
        let ours = current.is_some_and(|record| {
            record.kind == registration.kind
                && record.collection == registration.collection
                && record.fields == registration.fields
        });
        if !ours {
            return Ok(Vec::new());
        }
        Ok(vec![
            index_record_delete_entry(
                database_id,
                tenant_id,
                registration.name,
                registration.collection,
                registration.kind,
            ),
            owner_delete_entry(
                registration.kind.owner_object_type(),
                database_id.as_u64(),
                tenant_id,
                registration.name,
            ),
        ])
    })
    .await;
    if let Err(error) = removed {
        tracing::warn!(
            index = registration.name,
            collection = registration.collection,
            %error,
            "CREATE SORTED INDEX: the engine built no tree and the index records remain; \
             run DROP SORTED INDEX"
        );
    }
}

/// Handle `DROP SORTED INDEX name`
pub async fn drop_sorted_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let rest = nodedb_types::strip_prefix_ascii_case_insensitive(sql, "DROP SORTED INDEX ")
        .ok_or_else(|| ddl_err("42601", "expected DROP SORTED INDEX"))?;
    let index_name = parse_ident_token(
        rest.split_whitespace()
            .next()
            .ok_or_else(|| ddl_err("42601", "missing index name"))?,
    )?;

    let tenant_id = identity.tenant_id;
    // Resolved before the engine state goes: the registry row is what the
    // catalog cleanup below is keyed on, and it is unresolvable afterwards.
    // An unregistered name has no collection to authorize against, so it
    // fails closed with the same "not found" the read gates use rather than
    // dropping engine state ungated.
    let collection = owning_collection(state, identity, database_id, &index_name)?;

    // Ownership check against the row this index files under, mirroring the
    // generic `DROP INDEX` teardown's owner-or-admin gate
    // (`neutral/collection/index/drop.rs`): the caller must be the index's
    // recorded owner, a superuser, or hold TenantAdmin.
    let is_owner = state
        .permissions
        .get_owner(
            IndexKind::Sorted.owner_object_type(),
            database_id.as_u64(),
            tenant_id,
            &index_name,
        )
        .as_deref()
        == Some(&identity.username);

    if !is_owner
        && !identity.is_superuser
        && !identity.has_role(&crate::control::security::identity::Role::TenantAdmin)
    {
        return Err(ddl_err(
            "42501",
            "permission denied: must be index owner or admin",
        ));
    }

    // Autocommit drops the tree first, so a failed drop keeps the records a
    // retry resolves through. Inside an explicit transaction the records are
    // buffered first and the tree is dropped at COMMIT.
    let target = SortedIndexTarget {
        tenant_id,
        database_id,
        collection: &collection,
    };
    let in_transaction = ddl_buffer::is_active();
    if !in_transaction {
        super::super::audit_intent::record_action_intent(
            state,
            identity,
            Some(tenant_id),
            &format!("DROP SORTED INDEX {index_name} ON {collection}"),
        )?;
        drop_in_engine(state, &target, &index_name).await?;
    }

    propose_delete_index_record(
        state,
        database_id,
        tenant_id,
        &index_name,
        &collection,
        IndexKind::Sorted,
    )
    .await?;
    crate::control::server::shared::ddl::owner::propose_delete_owner(
        state,
        IndexKind::Sorted.owner_object_type(),
        database_id.as_u64(),
        tenant_id,
        &index_name,
    )
    .await?;

    if in_transaction
        && !ddl_buffer::defer_effect(DeferredDdlEffect::SortedIndexDrop {
            tenant_id,
            database_id,
            collection: collection.clone(),
            index_name: index_name.clone(),
        })
    {
        return Err(DdlError::internal(
            "DROP SORTED INDEX: the transaction buffer took no entry to defer the index \
             drop on",
        ));
    }

    Ok(vec![DdlResult::Status {
        command: "DROP SORTED INDEX".to_string(),
        rows_affected: None,
    }])
}

/// The error for a create whose index name is live. The registry is keyed by
/// name: a second index under a taken name replaces the first one's record
/// and leaves it undroppable.
fn name_taken(index_name: &str, taken: &StoredIndexRecord) -> DdlError {
    ddl_err(
        "42710",
        format!(
            "CREATE SORTED INDEX: index '{index_name}' already exists on '{}' ({})",
            taken.collection,
            taken.kind.display_type()
        ),
    )
}
