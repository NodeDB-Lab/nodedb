// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral DDL handlers for type guard field constraints on
//! schemaless collections.
//!
//! The get/put collection, schemaless check, duplicate pre-checks,
//! `type_guards` mutation, Data Plane re-registration and
//! `schema_version.bump()` run here. The result is the protocol-neutral
//! [`DdlResult`] / [`DdlError`].
//!
//! Every handler resolves the collection in the session's database.
//!
//! Syntax:
//! ```sql
//! CREATE TYPEGUARD ON users (
//!     email STRING REQUIRED,
//!     age   INT CHECK (age > 0),
//!     bio   STRING|NULL
//! );
//!
//! CREATE OR REPLACE TYPEGUARD ON users ( ... );
//!
//! ALTER TYPEGUARD ON users ADD score FLOAT REQUIRED CHECK (score >= 0.0);
//! ALTER TYPEGUARD ON users DROP email;
//!
//! DROP TYPEGUARD ON users;
//! DROP TYPEGUARD IF EXISTS ON users;
//!
//! SHOW TYPEGUARD ON users;
//! SHOW TYPEGUARDS;
//! ```

use crate::control::server::shared::ddl::neutral::rewrite_propose::rewrite_collection;
use nodedb_sql::parser::preprocess::lex::find_ascii_case_insensitive;
use nodedb_types::{DatabaseId, TypeGuardFieldDef};

use crate::control::server::response_shape::types::ColumnSpec;
use crate::control::server::response_shape::types::DdlColType;
use serde_json::{Map, Value as JsonValue};

use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::response_shape::types::ShapedRows;
use crate::control::state::SharedState;

use super::super::super::result::{DdlError, DdlResult};
use super::parse::{
    err, extract_collection_name, extract_outer_parens, parse_field_list, parse_single_field,
};

/// Build a single-tag status result.
fn status(command: &str) -> Vec<DdlResult> {
    vec![DdlResult::Status {
        command: command.to_string(),
        rows_affected: None,
    }]
}

/// Read `coll_name` from the session database.
fn load_collection(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    coll_name: &str,
) -> Result<StoredCollection, DdlError> {
    state
        .credentials
        .catalog()
        .get_collection(database_id, identity.tenant_id.as_u64(), coll_name)
        .map_err(|e| DdlError::from_error(&e))?
        .ok_or_else(|| err("42P01", &format!("collection '{coll_name}' not found")))
}

/// Refuse a collection that is not schemaless.
fn require_schemaless(coll: &StoredCollection, coll_name: &str) -> Result<(), DdlError> {
    if coll.collection_type.is_schemaless() {
        return Ok(());
    }
    Err(err(
        "0A000",
        &format!(
            "TYPEGUARD is only supported on schemaless collections; '{coll_name}' is not schemaless"
        ),
    ))
}

/// Refuse a guard DEFAULT or VALUE on a CRDT collection.
///
/// Every replica merges the CRDT state on its own, so the server cannot inject
/// a field without diverging from the replica that produced the delta.
/// REQUIRED, type and CHECK stay accepted: they only validate.
fn refuse_crdt_injection(
    coll: &StoredCollection,
    guard: &TypeGuardFieldDef,
) -> Result<(), DdlError> {
    if !coll.crdt {
        return Ok(());
    }
    let clause = if guard.value_expr.is_some() {
        "VALUE"
    } else if guard.default_expr.is_some() {
        "DEFAULT"
    } else {
        return Ok(());
    };
    Err(err(
        "0A000",
        &format!(
            "field '{}': typeguard {clause} is not supported on a CRDT collection; its state is \
             merged by every replica",
            guard.field
        ),
    ))
}

/// Replicate the changed guards, register them on this node's Data Plane, and
/// bump the schema version.
async fn persist_guards(
    state: &SharedState,
    seen: &StoredCollection,
    edit: impl FnOnce(&mut StoredCollection) -> Result<(), DdlError> + Send,
) -> Result<(), DdlError> {
    let (outcome, planned) =
        rewrite_collection(state, seen, |row| edit(row).map(|()| Vec::new())).await?;
    super::super::collection::register_proposed_collection(state, outcome, &planned)
        .await
        .map_err(|e| DdlError::from_error(&e))?;
    state.schema_version.bump();
    Ok(())
}

// ── CREATE TYPEGUARD ──────────────────────────────────────────────────────────

/// Handle `CREATE [OR REPLACE] TYPEGUARD ON <collection> ( field TYPE [REQUIRED] [CHECK (expr)], ... )`.
pub async fn create_typeguard(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let or_replace = find_ascii_case_insensitive(sql, "OR REPLACE").is_some();

    let coll_name = extract_collection_name(sql)?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &coll_name,
        "change type guards",
    )?;
    let field_list = extract_outer_parens(sql)?;
    let guards = parse_field_list(&field_list)?;

    if guards.is_empty() {
        return Err(err(
            "42601",
            "TYPEGUARD requires at least one field definition",
        ));
    }

    let coll = load_collection(state, identity, database_id, &coll_name)?;

    persist_guards(state, &coll, |coll| {
        require_schemaless(&coll, &coll_name)?;
        for guard in &guards {
            refuse_crdt_injection(&coll, guard)?;
        }

        if !or_replace && !coll.type_guards.is_empty() {
            return Err(err(
                "42710",
                &format!(
                    "type guards already exist on '{coll_name}'; use CREATE OR REPLACE TYPEGUARD to overwrite"
                ),
            ));
        }

        coll.type_guards = guards;
        Ok(())
    })
    .await?;

    Ok(status("CREATE TYPEGUARD"))
}

// ── ALTER TYPEGUARD ───────────────────────────────────────────────────────────

/// Handle `ALTER TYPEGUARD ON <collection> ADD field TYPE [REQUIRED] [CHECK (expr)]`.
pub async fn alter_typeguard_add(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let coll_name = extract_collection_name(sql)?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &coll_name,
        "change type guards",
    )?;

    let add_pos = find_ascii_case_insensitive(sql, " ADD ")
        .ok_or_else(|| err("42601", "ALTER TYPEGUARD requires ADD <field> <type>"))?;
    let after_add = sql[add_pos + 5..].trim();

    let guard = parse_single_field(after_add)?;

    let coll = load_collection(state, identity, database_id, &coll_name)?;

    persist_guards(state, &coll, |coll| {
        require_schemaless(&coll, &coll_name)?;
        refuse_crdt_injection(&coll, &guard)?;

        if coll.type_guards.iter().any(|g| g.field == guard.field) {
            return Err(err(
                "42710",
                &format!(
                    "type guard for field '{}' already exists on '{coll_name}'",
                    guard.field
                ),
            ));
        }

        coll.type_guards.push(guard);
        Ok(())
    })
    .await?;

    Ok(status("ALTER TYPEGUARD"))
}

/// Handle `ALTER TYPEGUARD ON <collection> DROP field`.
pub async fn alter_typeguard_drop(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let coll_name = extract_collection_name(sql)?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &coll_name,
        "change type guards",
    )?;

    let drop_pos = find_ascii_case_insensitive(sql, " DROP ")
        .ok_or_else(|| err("42601", "ALTER TYPEGUARD requires DROP <field>"))?;
    let field_name = crate::control::server::shared::ddl::sql_parse::resolve_name_token(
        sql[drop_pos + 6..].trim(),
    );

    if field_name.is_empty() {
        return Err(err("42601", "ALTER TYPEGUARD DROP requires a field name"));
    }

    let coll = load_collection(state, identity, database_id, &coll_name)?;

    persist_guards(state, &coll, |coll| {
        let before_len = coll.type_guards.len();
        coll.type_guards.retain(|g| g.field != field_name);

        if coll.type_guards.len() == before_len {
            return Err(err(
                "42704",
                &format!("type guard for field '{field_name}' not found on '{coll_name}'"),
            ));
        }
        Ok(())
    })
    .await?;

    Ok(status("ALTER TYPEGUARD"))
}

/// Dispatch `ALTER TYPEGUARD ON <collection> ADD|DROP ...`.
pub async fn alter_typeguard(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let upper = sql.to_uppercase();
    if upper.contains(" ADD ") {
        alter_typeguard_add(state, identity, database_id, sql).await
    } else if upper.contains(" DROP ") {
        alter_typeguard_drop(state, identity, database_id, sql).await
    } else {
        Err(err(
            "42601",
            "ALTER TYPEGUARD requires ADD <field> <type> or DROP <field>",
        ))
    }
}

// ── DROP TYPEGUARD ────────────────────────────────────────────────────────────

/// Handle `DROP TYPEGUARD [IF EXISTS] ON <collection>`.
pub async fn drop_typeguard(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let upper = sql.to_uppercase();
    let if_exists = upper.contains("IF EXISTS");

    let coll_name = extract_collection_name(sql)?;
    crate::control::server::shared::ddl::neutral::object_permission::require_owner_or_admin(
        state,
        identity,
        database_id,
        &coll_name,
        "change type guards",
    )?;

    let coll = load_collection(state, identity, database_id, &coll_name)?;

    if coll.type_guards.is_empty() && if_exists {
        return Ok(status("DROP TYPEGUARD"));
    }

    persist_guards(state, &coll, |coll| {
        if coll.type_guards.is_empty() {
            if if_exists {
                return Ok(());
            }
            return Err(err(
                "42704",
                &format!("no type guards defined on '{coll_name}'"),
            ));
        }

        coll.type_guards.clear();
        Ok(())
    })
    .await?;

    Ok(status("DROP TYPEGUARD"))
}

// ── SHOW TYPEGUARD / SHOW TYPEGUARDS ──────────────────────────────────────────

/// Columns of `show_typeguard`.
pub(crate) const SHOW_TYPEGUARD_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("field", DdlColType::Text),
    ColumnSpec::new("type", DdlColType::Text),
    ColumnSpec::new("required", DdlColType::Text),
    ColumnSpec::new("check", DdlColType::Text),
];

/// Handle `SHOW TYPEGUARD ON <collection>`.
pub fn show_typeguard(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let coll_name = extract_collection_name(sql)?;

    let coll = load_collection(state, identity, database_id, &coll_name)?;

    let columns = ColumnSpec::names(SHOW_TYPEGUARD_COLUMNS);

    let mut rows = Vec::with_capacity(coll.type_guards.len());
    for guard in &coll.type_guards {
        let check_str = guard.check_expr.clone().unwrap_or_default();
        let mut row = Map::new();
        row.insert("field".to_string(), JsonValue::String(guard.field.clone()));
        row.insert(
            "type".to_string(),
            JsonValue::String(guard.type_expr.clone()),
        );
        row.insert(
            "required".to_string(),
            JsonValue::String(guard.required.to_string()),
        );
        row.insert("check".to_string(), JsonValue::String(check_str));
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}

/// Columns of `show_typeguards`.
pub(crate) const SHOW_TYPEGUARDS_COLUMNS: &[ColumnSpec] = &[
    ColumnSpec::new("collection", DdlColType::Text),
    ColumnSpec::new("fields", DdlColType::Text),
];

/// Handle `SHOW TYPEGUARDS` — list all collections with active type guards.
pub fn show_typeguards(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    _sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let catalog = state.credentials.catalog();

    let tenant_id = identity.tenant_id.as_u64();
    let collections = catalog
        .load_collections_for_tenant(database_id, tenant_id)
        .map_err(|e| DdlError::from_error(&e))?;

    let columns = ColumnSpec::names(SHOW_TYPEGUARDS_COLUMNS);

    let mut rows = Vec::new();
    for coll in collections {
        if coll.type_guards.is_empty() {
            continue;
        }
        let field_names: Vec<&str> = coll.type_guards.iter().map(|g| g.field.as_str()).collect();
        let fields_str = field_names.join(", ");
        let mut row = Map::new();
        row.insert(
            "collection".to_string(),
            JsonValue::String(coll.name.clone()),
        );
        row.insert("fields".to_string(), JsonValue::String(fields_str));
        rows.push(row);
    }

    Ok(vec![DdlResult::Rows(ShapedRows::text_rows(columns, rows))])
}
