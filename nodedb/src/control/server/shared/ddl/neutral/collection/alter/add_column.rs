// SPDX-License-Identifier: BUSL-1.1

//! `ALTER {TABLE,COLLECTION} <name> ADD [COLUMN] <def>` — add a column to a
//! collection's declared shape.
//!
//! The result type is the protocol-neutral [`DdlResult`] / [`DdlError`], and
//! the command tag is `ALTER TABLE`. This file holds the steps every engine
//! shares:
//! - parse and gate the definition
//! - pick the engine's handler by an exhaustive match on the collection type
//! - propose, register, recompile RLS, and bump the plan-cache version
//! - create a `SERIAL` column's sequence, then audit
//!
//! Per engine:
//! - schemaless document: `add_column_schemaless`
//! - strict document and key-value: `add_column_typed`
//! - columnar, timeseries, spatial: `add_column_columnar`

use nodedb_types::{CollectionType, DatabaseId, DocumentMode};

use crate::control::security::audit::AuditEvent;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::collection::crdt_generated::refuse_crdt_generated_field;
use crate::control::server::shared::ddl::neutral::collection::create::build_post_create::{
    refuse_taken_sequences, serial_sequence_entries,
};
use crate::control::server::shared::ddl::neutral::collection::helpers::{
    parse_origin_column_def, split_leading_identifier,
};
use crate::control::server::shared::ddl::neutral::column_default::{
    DeclaredColumn, validate_column_default,
};
use crate::control::server::shared::ddl::neutral::declared_typmod::validate_declared_typmod;
use crate::control::server::shared::ddl::result::{DdlError, DdlResult};
use crate::control::server::shared::ddl::schema_validation::parse_fields_clause_from_pairs;
use crate::control::state::SharedState;

use super::add_column_columnar::add_columnar_column;
use super::add_column_schemaless::add_schemaless_column;
use super::add_column_typed::{add_kv_column, add_strict_column};
use super::strict_schema::rewrite_schema;
use super::support::{err, load_active_collection, status};

/// ALTER TABLE/COLLECTION <name> ADD [COLUMN] <name> <type> [NOT NULL] [DEFAULT ...]
pub(super) async fn alter_table_add_column(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    table_name: &str,
    col_def_str: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    let tenant_id = identity.tenant_id;

    // The declared type as written, with its modifiers: `SMALLINT NOT NULL`
    // from `age SMALLINT NOT NULL`, the same text `CREATE` records for a
    // column. `ColumnDef::column_type` cannot supply this: it has one `Int64`
    // variant for every integer width. A spaced parameter list such as
    // `DECIMAL(10, 2)` stays whole.
    let written_type = split_leading_identifier(col_def_str)
        .filter(|(_, declared)| !declared.is_empty())
        .map(|(raw_name, declared)| (raw_name, declared.trim()));
    // Decode the raw identifier once for validation and SERIAL sequence naming
    // (avoiding literal quotes in `{table}_{name}_seq`), while keeping
    // `raw_name` quoted for `parse_origin_column_def` so spaces and case stay intact.
    let decoded_name = written_type
        .map(|(raw_name, _)| {
            nodedb_sql::reserved::check_identifier(raw_name)
                .map_err(|e| err("42601", e.to_string()))
        })
        .transpose()?;
    // An invalid `DECIMAL(p,s)` typmod is refused with the SQLSTATE `CREATE`
    // gives it.
    if let (Some(name), Some((_, declared))) = (decoded_name.as_deref(), written_type) {
        validate_declared_typmod(name, declared)?;
    }
    // `SERIAL` / `BIGSERIAL` expand to the backing type plus a `nextval`
    // DEFAULT naming the sequence created below, as CREATE expands them.
    let (written_type, serial_fields) = match (decoded_name.as_deref(), written_type) {
        (Some(name), Some((raw_name, declared))) => {
            let (expanded, serial_fields) = parse_fields_clause_from_pairs(
                table_name,
                &[(name.to_string(), declared.to_string())],
            );
            let declared = expanded
                .into_iter()
                .next()
                .map(|(_, declared)| declared)
                .unwrap_or_else(|| declared.to_string());
            (Some((raw_name.to_string(), declared)), serial_fields)
        }
        _ => (None, Vec::new()),
    };
    let column = match &written_type {
        Some((name, declared)) => parse_origin_column_def(&format!("{name} {declared}")),
        None => parse_origin_column_def(col_def_str),
    }
    .map_err(|e| err("42601", e.to_string()))?;
    let column_name = column.name.clone();
    // Falls back to the resolved type's own name when the definition has no
    // separate type text to quote.
    let declared_type = written_type
        .map(|(_, declared)| declared)
        .unwrap_or_else(|| column.column_type.to_string());

    // Validate: new column must be nullable or have a default.
    if !column.nullable && column.default.is_none() {
        return Err(err(
            "42601",
            format!(
                "ALTER ADD COLUMN '{}': non-nullable column must have a DEFAULT",
                column.name
            ),
        ));
    }
    // A DEFAULT passes the same gate `CREATE` applies: evaluable, and a
    // literal the declared type can hold.
    if let Some(expr) = &column.default {
        validate_column_default(
            &DeclaredColumn {
                name: &column.name,
                declared_type: &declared_type,
                primary_key: column.primary_key,
            },
            expr,
        )?;
    }

    let seen = load_active_collection(state, database_id, tenant_id.as_u64(), table_name)?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| elapsed.as_secs())
        .unwrap_or_default();
    let sequences = serial_sequence_entries(
        state,
        identity,
        database_id,
        table_name,
        &serial_fields,
        now,
    )?;

    // The entry replicates through the metadata raft group and registers on
    // every core in its post-apply, exactly as a CREATE's entry does.
    rewrite_schema(state, &seen, |coll| {
        refuse_taken_sequences(state, &sequences)?;
        refuse_crdt_generated_field(coll.crdt, &column.name, column.generated_expr.is_some())?;

        // Exhaustive, so a new collection type is a compile error here.
        let updated = match coll.collection_type.clone() {
            CollectionType::Document(DocumentMode::Strict(_)) => {
                add_strict_column(state, identity, coll, column, &declared_type)?
            }
            CollectionType::Document(DocumentMode::Schemaless) => {
                add_schemaless_column(coll, &column, &declared_type)?
            }
            CollectionType::KeyValue(config) => {
                add_kv_column(coll, config, column, &declared_type)?
            }
            CollectionType::Columnar(profile) => {
                add_columnar_column(state, identity, coll, &profile, column, &declared_type)?
            }
        };
        Ok((updated, sequences))
    })
    .await?;

    state.audit_record(
        AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!("ALTER TABLE '{table_name}' ADD COLUMN '{column_name}'"),
    );

    Ok(status("ALTER TABLE"))
}
