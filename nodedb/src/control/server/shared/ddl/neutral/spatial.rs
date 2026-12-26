// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE SPATIAL INDEX` DDL handling.
//!
//! Syntax:
//! ```sql
//! CREATE SPATIAL INDEX [IF NOT EXISTS] [<name>] ON <collection>(<field>)
//!     [USING RTREE|GEOHASH] [PRECISION <n>]
//! DROP [SPATIAL] INDEX <name>
//! ```
//!
//! The index registers in the catalog index registry, which is what makes the
//! drop statements above resolve it — the registry is the only record of a
//! spatial index's identity, since the R-tree itself is built per collection.
//!
//! `ON <collection> FIELDS <field>` is accepted as an equivalent spelling of
//! the parenthesized column. Parsing goes through the shared index-DDL grammar
//! so an unknown `USING` value, an out-of-range `PRECISION`, and any leftover
//! token are rejected rather than replaced by a default the statement never
//! asked for.
//!
//! The handler builds [`DdlResult`](super::super::result::DdlResult) directly
//! and carries no pgwire types.

use crate::control::security::catalog::{IndexKind, StoredIndexRecord};
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::index_registry::{
    IndexRegistration, index_name_holder, index_record_entry,
};
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::result::{DdlError, DdlResult};
use super::dsl::options::{
    ColumnMode, HeaderSpec, IndexStatement, NameMode, OptionSpec, closed_set, parse_index_statement,
};
use super::index_create::{IndexCreate, KindCheck, propose_new_index, unexpected_block};

const CONTEXT: &str = "CREATE SPATIAL INDEX";
const LEADING: &[&str] = &["CREATE", "SPATIAL", "INDEX"];

const SYNTAX: &str = "CREATE SPATIAL INDEX [IF NOT EXISTS] [<name>] ON <collection>(<field>) \
     [USING RTREE|GEOHASH] [PRECISION <1-12>]";

/// Substituted by the parser when the statement names no index.
const PLACEHOLDER_NAME: &str = "_auto_spatial";

const HEADER: HeaderSpec = HeaderSpec {
    name: NameMode::Optional {
        fallback: PLACEHOLDER_NAME,
    },
    columns: ColumnMode::ExactlyOne,
    syntax: SYNTAX,
};

const OPTIONS: &[OptionSpec] = &[OptionSpec::ident("USING"), OptionSpec::uint("PRECISION")];

const KNOWN_INDEX_TYPES: &[&str] = &["rtree", "geohash"];

/// Geohash cells are encoded in base-32 characters; twelve is the finest
/// resolution the encoder produces.
const MAX_GEOHASH_PRECISION: usize = 12;

/// Default geohash resolution — roughly a 1 km cell, the useful middle of the
/// range for the point-proximity queries this index serves.
const DEFAULT_GEOHASH_PRECISION: usize = 6;

/// `CREATE SPATIAL INDEX [IF NOT EXISTS] [<name>] ON <collection>(<field>)
///  [USING RTREE|GEOHASH] [PRECISION <n>]`
pub async fn create_spatial_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "spatial indexes",
    )?;
    let stmt = parse_index_statement(sql, LEADING, &HEADER, OPTIONS, CONTEXT)?;

    let index_type = match stmt.options.text("USING") {
        Some(value) => closed_set(value, KNOWN_INDEX_TYPES, "index type", CONTEXT)?,
        None => "rtree".to_string(),
    };

    let precision = resolve_precision(&index_type, stmt.options.uint("PRECISION"))?;

    let index_name = &stmt.header.name;
    let collection = &stmt.header.collection;
    let field = stmt.header.column();
    let tenant_id = identity.tenant_id;

    let parent = super::dsl::ensure_index_target_supported(
        state,
        database_id,
        tenant_id,
        collection,
        CONTEXT,
    )?;

    // The parser substitutes a placeholder when the name is omitted; a
    // tenant-global placeholder will collide across collections and leave
    // only one of them droppable, so it resolves per collection and field.
    let index_name = if index_name == PLACEHOLDER_NAME {
        format!("{collection}_{field}_spatial_idx")
    } else {
        index_name.clone()
    };
    if let Some(taken) = index_name_holder(state, database_id, tenant_id, &index_name, CONTEXT)? {
        return name_taken(&stmt, &index_name, &taken);
    }

    let registration = IndexRegistration {
        database_id,
        tenant_id,
        name: &index_name,
        kind: IndexKind::Spatial,
        collection,
        fields: vec![field.to_string()],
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
        CONTEXT,
    )
    .await?
    {
        IndexCreate::Created => {}
        IndexCreate::NameTaken(taken) => return name_taken(&stmt, &index_name, &taken),
        IndexCreate::Blocked => return Err(unexpected_block(CONTEXT, &index_name)),
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!(
            "created spatial index '{index_name}' on '{collection}'({field}) \
             using {index_type}{}",
            match precision {
                Some(p) => format!(" precision {p}"),
                None => String::new(),
            }
        ),
    );

    Ok(vec![DdlResult::Status {
        command: CONTEXT.to_string(),
        rows_affected: None,
    }])
}

/// Resolve the geohash resolution, or reject a `PRECISION` that cannot apply.
///
/// The bound is a real limit of the encoder, so a value past it is a statement
/// that cannot be honoured — clamping it silently builds an index at a
/// resolution other than the one requested.
fn resolve_precision(
    index_type: &str,
    requested: Option<usize>,
) -> Result<Option<usize>, DdlError> {
    if index_type != "geohash" {
        return match requested {
            None => Ok(None),
            Some(_) => Err(DdlError::new(
                "42601",
                format!("{CONTEXT}: PRECISION applies only to USING GEOHASH"),
            )),
        };
    }

    match requested {
        None => Ok(Some(DEFAULT_GEOHASH_PRECISION)),
        Some(p) if (1..=MAX_GEOHASH_PRECISION).contains(&p) => Ok(Some(p)),
        Some(p) => Err(DdlError::new(
            "22023",
            format!("{CONTEXT}: PRECISION must be between 1 and {MAX_GEOHASH_PRECISION}, got {p}"),
        )),
    }
}

/// The reply to a create whose index name is live: success under
/// `IF NOT EXISTS` for an index of this kind, an error otherwise.
fn name_taken(
    stmt: &IndexStatement,
    index_name: &str,
    taken: &StoredIndexRecord,
) -> Result<Vec<DdlResult>, DdlError> {
    if stmt.header.if_not_exists && taken.kind == IndexKind::Spatial {
        return Ok(vec![DdlResult::Status {
            command: CONTEXT.to_string(),
            rows_affected: None,
        }]);
    }
    Err(DdlError::new(
        "42710",
        format!(
            "{CONTEXT}: index '{index_name}' already exists on '{}' ({})",
            taken.collection,
            taken.kind.display_type()
        ),
    ))
}

#[cfg(test)]
#[path = "spatial_tests.rs"]
mod tests;
