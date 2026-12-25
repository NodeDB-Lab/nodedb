// SPDX-License-Identifier: BUSL-1.1

//! `ALTER ... ADD COLUMN` on a columnar, timeseries or spatial collection.
//!
//! The column is recorded twice:
//! - its declared text in `fields`, as `CREATE` records a column
//! - its schema column in `added_columns`, with `added_at_version` set to the
//!   bumped schema version and its backfill
//!
//! The backfill is the DEFAULT, evaluated once here. A segment or partition
//! written before the ALTER holds no cell for the column, and every one of
//! its rows reads the backfill, or NULL without a DEFAULT. Every reader
//! decodes the one stored value, so every row reads the same value on every
//! node.
//!
//! Every check the register on each core runs on the added column runs here
//! first, before the catalog entry commits: the backfill fits the stored type.

use nodedb_types::ColumnarProfile;
use nodedb_types::columnar::ColumnDef;
use nodedb_types::columnar::schema::{TS_AUDIT_COLUMNS, TS_SERIES};

use crate::control::planner::sql_plan_convert::dml::{
    DEFAULT_IDENTITY_COLUMN, build_columnar_schema,
};
use crate::control::security::catalog::StoredCollection;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::state::SharedState;
use crate::engine::timeseries::declared_type::declares_symbol;
use crate::engine::timeseries::schema_evolution::added_ts_column;

use super::added_backfill::{encode_backfill, evaluate_backfill};
use super::strict_schema::add_field;
use super::support::err;

/// Add `column`, declared as `declared_type`, to the columnar-family
/// collection `coll` of profile `profile`.
pub(super) fn add_columnar_column(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    coll: StoredCollection,
    profile: &ColumnarProfile,
    column: ColumnDef,
    declared_type: &str,
) -> Result<StoredCollection, DdlError> {
    refuse_unaddable(&coll, profile, &column)?;

    let backfill = evaluate_backfill(state, identity, &coll, &column, declared_type)?
        .filter(|value| *value != nodedb_types::Value::Null);
    if backfill.is_some() {
        refuse_backfilled(profile, &column, declared_type)?;
    }
    if profile.is_timeseries() {
        check_timeseries_column(&column.name, declared_type, backfill.as_ref())?;
    }

    let mut updated = coll;
    if let Some(ref expr_json) = column.generated_expr {
        let declared_names: Vec<&str> = updated
            .fields
            .iter()
            .map(|(name, _)| name.as_str())
            .collect();
        let registry = nodedb_sql::functions::FunctionRegistry::new();
        super::super::generated_validate::validate_one_generated_expr(
            state,
            identity,
            updated.database_id,
            &column.name,
            expr_json,
            &column.generated_deps,
            Some(&declared_names),
            &registry,
        )?;
        updated
            .field_defs
            .push(crate::control::security::catalog::FieldDefinition {
                name: column.name.clone(),
                field_type: String::new(),
                default_expr: String::new(),
                value_expr: expr_json.clone(),
                assert_expr: String::new(),
                readonly: false,
                sequence_name: None,
                is_generated: true,
                generated_deps: column.generated_deps.clone(),
            });
    }
    let version = updated.columnar_schema_version().saturating_add(1);
    add_field(&mut updated, &column.name, declared_type);
    let added = schema_column(&updated, &column.name, version, backfill.as_ref())?;
    // A live columnar engine stores the backfill in each buffered row when
    // it adopts the column. A value the column cannot store is refused here.
    nodedb_columnar::reader::check_backfill(&added).map_err(|e| {
        err(
            "42804",
            format!(
                "ALTER ADD COLUMN '{}': the DEFAULT is not a value of type {}: {e}",
                added.name, added.column_type
            ),
        )
    })?;
    updated.added_columns.push(added);
    Ok(updated)
}

/// Refuse a non-NULL DEFAULT on a column whose stored rows cannot take one.
fn refuse_backfilled(
    profile: &ColumnarProfile,
    column: &ColumnDef,
    declared_type: &str,
) -> Result<(), DdlError> {
    // A timeseries tag is part of each row's series. A stored row keeps the
    // series it was written under, so a tag value for it contradicts the
    // series it names.
    if profile.is_timeseries() && declares_symbol(declared_type) {
        return Err(err(
            "0A000",
            format!(
                "ALTER ADD COLUMN '{}': a SYMBOL tag column added to a timeseries collection \
                 cannot take a DEFAULT, since each stored row keeps the series it was written \
                 under",
                column.name
            ),
        ));
    }
    // A write indexes each GEOMETRY cell it stores. A stored row never passed
    // through that write, so its backfill geometry has no index entry and a
    // spatial predicate misses it.
    if column.column_type == nodedb_types::columnar::ColumnType::Geometry {
        return Err(err(
            "0A000",
            format!(
                "ALTER ADD COLUMN '{}': a GEOMETRY column added to existing rows cannot take a \
                 DEFAULT, since the stored rows hold no index entry for it",
                column.name
            ),
        ));
    }
    Ok(())
}

/// Check the added timeseries column `name` the way each core's register
/// types it: by its declared type, with `backfill` as every older row's cell.
/// Without one, every older row reads NULL. A backfill the storage type does
/// not hold is SQLSTATE `42804`.
fn check_timeseries_column(
    name: &str,
    declared_type: &str,
    backfill: Option<&nodedb_types::Value>,
) -> Result<(), DdlError> {
    let null = nodedb_types::Value::Null;
    added_ts_column(name, declared_type, backfill.unwrap_or(&null))
        .map(|_| ())
        .map_err(|e| {
            err(
                "42804",
                format!(
                    "ALTER ADD COLUMN '{name}': the DEFAULT does not fit the timeseries storage \
                     of type {declared_type}: {e}"
                ),
            )
        })
}

/// Refuse a column no ALTER can add to `coll`, with the SQLSTATE each case
/// takes.
fn refuse_unaddable(
    coll: &StoredCollection,
    profile: &ColumnarProfile,
    column: &ColumnDef,
) -> Result<(), DdlError> {
    // A vector-primary collection stores tagged metadata sidecars, not rows.
    // Its payload columns are fixed by `payload_indexes` at CREATE.
    if coll.vector_primary.is_some() {
        return Err(err(
            "0A000",
            "ALTER ADD COLUMN is not supported on a vector-primary collection",
        ));
    }
    let engine = match profile {
        ColumnarProfile::Plain => "columnar",
        ColumnarProfile::Timeseries { .. } => "timeseries",
        ColumnarProfile::Spatial { .. } => "spatial",
    };
    // Every stored row is keyed, partitioned or indexed by these columns at
    // CREATE. A row stored before one existed has no value to key it by.
    let key_role = if column.primary_key {
        Some("PRIMARY KEY")
    } else if column.is_time_key() {
        Some("TIME_KEY")
    } else if column.is_spatial_index() {
        Some("SPATIAL_INDEX")
    } else {
        None
    };
    if let Some(role) = key_role {
        return Err(err(
            "0A000",
            format!(
                "ALTER ADD COLUMN '{}': a {role} column of a {engine} collection is declared \
                 at CREATE, never added",
                column.name
            ),
        ));
    }
    // With no declared columns each core infers the schema from its first
    // write, so no catalog schema exists for an added column to extend.
    if coll.fields.is_empty() {
        return Err(err(
            "0A000",
            format!(
                "ALTER ADD COLUMN '{}': {engine} collection '{}' declares no columns; \
                 declare its columns at CREATE",
                column.name, coll.name
            ),
        ));
    }
    if TS_AUDIT_COLUMNS.contains(&column.name.as_str()) || column.name == TS_SERIES {
        return Err(err(
            "42939",
            format!(
                "column name '{}' is reserved by the {engine} engine",
                column.name
            ),
        ));
    }
    if coll
        .fields
        .iter()
        .any(|(name, _)| name.eq_ignore_ascii_case(&column.name))
    {
        return Err(err(
            "42P07",
            format!("column '{}' already exists", column.name),
        ));
    }
    Ok(())
}

/// The schema column `name` of `coll`, as every columnar schema built from
/// the catalog holds it, added at `version` with `backfill`.
fn schema_column(
    coll: &StoredCollection,
    name: &str,
    version: u32,
    backfill: Option<&nodedb_types::Value>,
) -> Result<ColumnDef, DdlError> {
    let schema = build_columnar_schema(
        &coll.fields,
        &coll.declared_primary_key,
        DEFAULT_IDENTITY_COLUMN,
    )
    .ok_or_else(|| {
        err(
            "42601",
            format!(
                "ALTER ADD COLUMN '{name}': the columns of '{}' do not form a valid schema",
                coll.name
            ),
        )
    })?;
    let mut column = schema
        .columns
        .into_iter()
        .find(|c| c.name == name)
        .ok_or_else(|| {
            DdlError::internal(format!(
                "ALTER ADD COLUMN '{name}': the schema of '{}' built without the added column",
                coll.name
            ))
        })?;
    column.added_at_version = version;
    column.backfill = encode_backfill(coll, name, backfill)?;
    Ok(column)
}
