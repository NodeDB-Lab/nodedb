// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral `CREATE CONTINUOUS AGGREGATE` handler.
//!
//! The aggregate is a read-only relation of its own: `SELECT * FROM <name>`
//! reads its finalized buckets. Collections and continuous aggregates share
//! one relation namespace, so a name a collection or a catalog table holds
//! is refused with `42P07`.
//!
//! The aggregate's rows are system-derived from every row of its source.
//! A creator who reads the source through a read policy would expose the
//! hidden rows in aggregate, so a source with a read policy takes a creator
//! the policy does not bind: a superuser, a tenant admin, or the source's
//! owner. Anyone else gets `42501`.

use nodedb_types::DatabaseId;

use crate::control::security::catalog::StoredContinuousAggregate;
use crate::control::security::identity::{AuthenticatedIdentity, Role};
use crate::control::server::shared::session::create_guard::{CreateGuard, ParentCollection};
use crate::control::state::SharedState;
use crate::engine::timeseries::continuous_agg::ContinuousAggregateDef;

use super::super::super::result::{DdlError, DdlResult};
use super::super::create_propose::{Created, propose_if_free};
use super::super::read_gate::CollectionReadGate;
use super::parse::{extract_with_options, parse_create_sql};

/// The refusal for an aggregate name that an aggregate, a collection or a
/// system catalog table already holds, or `None` when the name is free. A
/// catalog-read fault is an error: a create must not go on when a check
/// failed.
fn name_taken(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<Option<DdlError>, DdlError> {
    let catalog = state.credentials.catalog();
    if aggregate_exists(state, database_id, tenant_id, name)? {
        return Ok(Some(err(
            "42P07",
            format!("continuous aggregate '{name}' already exists"),
        )));
    }
    // A dropped collection keeps its name until it is purged, so UNDROP
    // never meets an aggregate in its place.
    if catalog
        .get_collection(database_id, tenant_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .is_some()
    {
        return Ok(Some(err(
            "42P07",
            format!("relation '{name}' already exists as a collection"),
        )));
    }
    if catalog
        .get_array_in_database(nodedb_types::TenantId::new(tenant_id), database_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .is_some()
    {
        return Ok(Some(err(
            "42P07",
            format!("relation '{name}' already exists as an array"),
        )));
    }
    if crate::control::server::pgwire::catalog::schema::catalog_collection_info(name).is_some() {
        return Ok(Some(err(
            "42P07",
            format!("relation '{name}' is a system catalog table"),
        )));
    }
    Ok(None)
}

/// Whether a continuous aggregate of this name exists, which `IF NOT EXISTS`
/// skips. A collection or a system table of the name is never skipped.
fn aggregate_exists(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: u64,
    name: &str,
) -> Result<bool, DdlError> {
    let committed = state
        .credentials
        .catalog()
        .get_continuous_aggregate(database_id.as_u64(), tenant_id, name)
        .map_err(|e| DdlError::from_error(&e))?
        .is_some();
    Ok(crate::control::catalog_overlay::exists_in_block(
        &crate::control::catalog_entry::incarnation::RowKey::ContinuousAggregate(
            database_id.as_u64(),
            tenant_id,
            name,
        ),
        committed,
    ))
}

fn err(sqlstate: &str, message: String) -> DdlError {
    DdlError::new(sqlstate, message)
}

/// Parsed `CREATE CONTINUOUS AGGREGATE` request.
///
/// Syntax:
/// ```text
/// CREATE CONTINUOUS AGGREGATE <name> ON <source> BUCKET '<interval>'
///   AGGREGATE <func>(col) [AS alias], ...
///   [GROUP BY col, ...]
///   [WITH (refresh_policy = 'on_flush', retention = '7d')]
/// ```
///
/// `aggregate_exprs_raw` is the raw text after the AGGREGATE keyword.
/// `with_clause_raw` is the raw inner text of the trailing WITH(...), or empty.
#[derive(Clone, Copy)]
pub struct CreateContinuousAggregateRequest<'a> {
    pub name: &'a str,
    pub source: &'a str,
    pub bucket_raw: &'a str,
    pub aggregate_exprs_raw: &'a str,
    pub group_by: &'a [String],
    pub with_clause_raw: &'a str,
    pub if_not_exists: bool,
    /// Session database the continuous aggregate is created in. Scopes
    /// catalog lookups and Data-Plane dispatch routing.
    pub database_id: DatabaseId,
}

/// Handle `CREATE CONTINUOUS AGGREGATE`.
pub async fn create_continuous_aggregate(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    req: &CreateContinuousAggregateRequest<'_>,
) -> Result<Vec<DdlResult>, DdlError> {
    let CreateContinuousAggregateRequest {
        name,
        source,
        bucket_raw,
        aggregate_exprs_raw,
        group_by,
        with_clause_raw,
        if_not_exists,
        database_id,
    } = *req;
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "continuous aggregates",
    )?;
    if if_not_exists
        && state
            .credentials
            .catalog()
            .get_continuous_aggregate(database_id.as_u64(), identity.tenant_id.as_u64(), name)
            .map_err(|e| DdlError::from_error(&e))?
            .is_some()
    {
        return Ok(vec![DdlResult::Status {
            command: "CREATE CONTINUOUS AGGREGATE".to_string(),
            rows_affected: None,
        }]);
    }
    // Reconstruct minimal SQL for parse_create_sql reuse.
    // This avoids duplicating the complex AggregateExpr parsing logic.
    let reconstructed = format!(
        "CREATE CONTINUOUS AGGREGATE {name} ON {source} BUCKET '{bucket_raw}' AGGREGATE {aggregate_exprs_raw}"
    );
    let def_from_parts = parse_create_sql(&reconstructed)?;

    // Apply group_by and with_clause_raw overrides.
    let (refresh_policy, retention_period_ms) = if with_clause_raw.is_empty() {
        (
            def_from_parts.refresh_policy,
            def_from_parts.retention_period_ms,
        )
    } else {
        let fake_with_sql = format!("dummy WITH ({with_clause_raw})");
        let (rp, ret) = extract_with_options(&fake_with_sql.to_uppercase(), &fake_with_sql)?;
        (rp, ret)
    };

    let def = ContinuousAggregateDef {
        database_id: database_id.as_u64(),
        name: def_from_parts.name,
        source: def_from_parts.source,
        bucket_interval: def_from_parts.bucket_interval,
        bucket_interval_ms: def_from_parts.bucket_interval_ms,
        group_by: group_by.to_vec(),
        aggregates: def_from_parts.aggregates,
        refresh_policy,
        retention_period_ms,
        stale: false,
        incarnation: state.hlc_clock.now(),
    };

    crate::control::relation_name::check_relation_name("continuous aggregate", &def.name)?;
    crate::control::catalog_entry::collection_limits::check_collection_name(&def.name)?;

    // Validate source collection exists and is timeseries.
    let tenant_id = identity.tenant_id;
    let source_coll = {
        let catalog = state.credentials.catalog();
        let coll = match catalog.get_collection(database_id, tenant_id.as_u64(), &def.source) {
            Ok(Some(coll)) if coll.collection_type.is_timeseries() => coll,
            Ok(Some(_)) => {
                return Err(err(
                    "42809",
                    format!("'{}' is not a timeseries collection", def.source),
                ));
            }
            _ => {
                return Err(err(
                    "42P01",
                    format!("collection '{}' does not exist", def.source),
                ));
            }
        };

        if let Some(taken) = name_taken(state, database_id, tenant_id.as_u64(), &def.name)? {
            if if_not_exists && aggregate_exists(state, database_id, tenant_id.as_u64(), &def.name)?
            {
                return Ok(vec![DdlResult::Status {
                    command: "CREATE CONTINUOUS AGGREGATE".to_string(),
                    rows_affected: None,
                }]);
            }
            return Err(taken);
        }
        coll
    };
    authorize_source(state, identity, database_id, &def.source)?;
    let qualified_source = nodedb_types::QualifiedCollection::new(database_id, &def.source);
    crate::control::planner::redaction_refusal::refuse_redacted_aggregate_columns(
        &state.redaction,
        tenant_id.as_u64(),
        qualified_source.as_str(),
        &def.group_by,
        &def.aggregates,
    )
    .map_err(|e| DdlError::from_error(&e))?;
    validate_source_columns(&source_coll, &def)?;

    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();

    // Serialize the runtime def into the catalog row. Stored opaquely
    // so the on-disk format does not depend on Data Plane tuning
    // fields — the def is decoded on register dispatch in
    // `post_apply::async_dispatch::continuous_aggregate::put_async`.
    let def_bytes = zerompk::to_msgpack_vec(&def)
        .map_err(|e| DdlError::internal(format!("serialize continuous aggregate def: {e}")))?;

    let stored = StoredContinuousAggregate {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        name: def.name.clone(),
        source: def.source.clone(),
        def_bytes,
        owner: identity.username.clone(),
        created_at: now,
        // Stamped by the metadata applier at commit time.
        descriptor_version: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    };

    let entry =
        crate::control::catalog_entry::CatalogEntry::PutContinuousAggregate(Box::new(stored));
    let guard = CreateGuard::new("continuous aggregate", def.name.clone(), {
        let name = def.name.clone();
        move |state| Ok(name_taken(state, database_id, tenant_id.as_u64(), &name)?.is_some())
    })
    .on_collection(ParentCollection::of(&source_coll));
    let created = propose_if_free(state, entry, guard).await?;
    if created == Created::Taken {
        // The name check ran again under the lock and found a holder.
        if if_not_exists && aggregate_exists(state, database_id, tenant_id.as_u64(), &def.name)? {
            return Ok(vec![DdlResult::Status {
                command: "CREATE CONTINUOUS AGGREGATE".to_string(),
                rows_affected: None,
            }]);
        }
        return Err(
            name_taken(state, database_id, tenant_id.as_u64(), &def.name)?
                .unwrap_or_else(|| err("42P07", format!("relation '{}' already exists", def.name))),
        );
    }

    tracing::info!(
        name = def.name,
        source = def.source,
        interval = def.bucket_interval,
        tenant = tenant_id.as_u64(),
        "continuous aggregate created"
    );

    Ok(vec![DdlResult::Status {
        command: "CREATE CONTINUOUS AGGREGATE".to_string(),
        rows_affected: None,
    }])
}

/// `identity` reads `source`, and no read policy on `source` binds it.
fn authorize_source(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    source: &str,
) -> Result<(), DdlError> {
    CollectionReadGate::for_request(state, identity, database_id)?.authorize(source)?;
    let qualified = nodedb_types::QualifiedCollection::new(database_id, source);
    if state
        .rls
        .read_policies(identity.tenant_id.as_u64(), qualified.as_str())
        .is_empty()
    {
        return Ok(());
    }
    let is_owner = state
        .permissions
        .get_owner(
            crate::control::security::catalog::auth_types::object_type::COLLECTION,
            database_id.as_u64(),
            identity.tenant_id,
            source,
        )
        .is_some_and(|owner| owner == identity.username);
    if identity.is_superuser || identity.has_role(&Role::TenantAdmin) || is_owner {
        return Ok(());
    }
    Err(err(
        "42501",
        format!(
            "permission denied to create a continuous aggregate on '{source}': its read policy \
             binds you, and the aggregate would expose the rows it hides"
        ),
    ))
}

fn validate_source_columns(
    coll: &crate::control::security::catalog::StoredCollection,
    def: &ContinuousAggregateDef,
) -> Result<(), DdlError> {
    use crate::engine::timeseries::continuous_agg::AggFunction;

    for col in &def.group_by {
        if lookup_source_column_type(coll, col).is_none() {
            return Err(err(
                "42703",
                format!("GROUP BY column '{col}' does not exist on '{}'", def.source),
            ));
        }
    }

    for agg in &def.aggregates {
        if agg.source_column == "*" {
            if agg.function == AggFunction::Count {
                continue;
            }
            return Err(err(
                "42601",
                format!(
                    "{}(*) is not supported; specify a column name",
                    agg.function.as_str()
                ),
            ));
        }

        let Some(column_type) = lookup_source_column_type(coll, &agg.source_column) else {
            return Err(err(
                "42703",
                format!(
                    "column '{}' does not exist on '{}'",
                    agg.source_column, def.source
                ),
            ));
        };

        if matches!(
            agg.function,
            AggFunction::Sum | AggFunction::Avg | AggFunction::Percentile(_)
        ) && !is_numeric_aggregate_input(column_type)
        {
            return Err(err(
                "42804",
                format!(
                    "{}({}) requires a numeric column, got {}",
                    agg.function.as_str(),
                    agg.source_column,
                    column_type
                ),
            ));
        }
    }

    Ok(())
}

fn lookup_source_column_type(
    coll: &crate::control::security::catalog::StoredCollection,
    name: &str,
) -> Option<nodedb_types::columnar::ColumnType> {
    use nodedb_types::columnar::ColumnType;

    let field_match = coll.fields.iter().find(|(col, _)| col == name).or_else(|| {
        coll.fields
            .iter()
            .find(|(col, _)| col.eq_ignore_ascii_case(name))
    });
    if let Some((_, type_str)) = field_match {
        // Timeseries stores custom/SYMBOL/TEXT types as string-like columns,
        // never as numeric accumulators.
        return Some(ColumnType::from_declared_type(type_str).unwrap_or(ColumnType::String));
    }

    coll.added_columns
        .iter()
        .find(|c| c.name == name)
        .or_else(|| {
            coll.added_columns
                .iter()
                .find(|c| c.name.eq_ignore_ascii_case(name))
        })
        .map(|c| c.column_type)
}

fn is_numeric_aggregate_input(column_type: nodedb_types::columnar::ColumnType) -> bool {
    matches!(
        column_type,
        nodedb_types::columnar::ColumnType::Int64
            | nodedb_types::columnar::ColumnType::Float64
            | nodedb_types::columnar::ColumnType::Decimal(_)
    )
}

#[cfg(test)]
#[path = "create_tests.rs"]
mod tests;
