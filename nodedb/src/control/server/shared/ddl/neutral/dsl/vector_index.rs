// SPDX-License-Identifier: BUSL-1.1

//! `CREATE VECTOR INDEX` DSL handler.
//!
//! Parses through the shared index-DDL grammar in [`super::options`], so a
//! statement is either understood exactly as written or rejected: an
//! unrecognized option keyword, an unparseable value, an unknown metric or
//! index type, and a dimension of zero are all errors at DDL time. The
//! quantization surface (INDEX_TYPE, PQ_M, IVF_CELLS, IVF_NPROBE) is validated
//! before anything is dispatched or persisted.
//!
//! The Data Plane's verdict is propagated to the client and nothing is made
//! durable until it accepts. A configuration the engine refuses must not be
//! reported as a created index, and must not be left in the catalog for the
//! next boot to seed.

use crate::bridge::envelope::PhysicalPlan;
use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::post_apply::{rebuild_plan, set_params_plan};
use crate::control::security::catalog::IndexKind;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::index_registry::{
    IndexRegistration, index_name_holder, index_record_entry,
};
use crate::control::server::shared::session::ddl_buffer;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};
use nodedb_physical::physical_plan::VectorOp;

use super::super::super::result::{DdlError, DdlResult};
use super::super::index_create::{IndexCreate, KindCheck, propose_new_index};
use super::options::{
    ColumnMode, HeaderSpec, NameMode, OptionSpec, ParsedOptions, closed_set, parse_index_statement,
};
use super::support::ddl_err;
use super::vector_column::validate_strict_vector_column;
use super::vector_reply::{describe_column, name_taken, params_exist, status};

pub(super) const CONTEXT: &str = "CREATE VECTOR INDEX";
const LEADING: &[&str] = &["CREATE", "VECTOR", "INDEX"];

const SYNTAX: &str = "CREATE VECTOR INDEX [IF NOT EXISTS] <name> ON <collection> [(<column>)] \
     DIM <dim> [METRIC cosine|l2|inner_product|manhattan|chebyshev|hamming|jaccard|pearson] \
     [M <m>] [EF_CONSTRUCTION <ef>] [INDEX_TYPE hnsw|hnsw_pq|ivf_pq] [PQ_M <m>] \
     [IVF_CELLS <n>] [IVF_NPROBE <n>]";

const HEADER: HeaderSpec = HeaderSpec {
    name: NameMode::Required,
    columns: ColumnMode::AtMostOne,
    syntax: SYNTAX,
};

const OPTIONS: &[OptionSpec] = &[
    OptionSpec::ident("METRIC"),
    OptionSpec::uint("M"),
    OptionSpec::uint("EF_CONSTRUCTION"),
    OptionSpec::uint("DIM"),
    OptionSpec::ident("INDEX_TYPE"),
    OptionSpec::uint("PQ_M"),
    OptionSpec::uint("IVF_CELLS"),
    OptionSpec::uint("IVF_NPROBE"),
];

/// Distance metrics `execute_set_vector_params` accepts — kept in sync with
/// its `resolved_metric_str` match so a metric the Control Plane admits can
/// never be one the Data Plane refuses.
const KNOWN_METRICS: &[&str] = &[
    "l2",
    "euclidean",
    "cosine",
    "inner_product",
    "ip",
    "dot",
    "manhattan",
    "l1",
    "chebyshev",
    "linf",
    "hamming",
    "jaccard",
    "pearson",
];

/// Supported INDEX_TYPE keywords — kept in sync with
/// `nodedb_vector::index_config::IndexType`.
const KNOWN_INDEX_TYPES: &[&str] = &["hnsw", "hnsw_pq", "ivf_pq"];

/// The validated build parameters of one vector index.
struct VectorIndexParams {
    metric: String,
    m: usize,
    ef_construction: usize,
    dim: usize,
    index_type: String,
    pq_m: usize,
    ivf_cells: usize,
    ivf_nprobe: usize,
}

/// `CREATE VECTOR INDEX [IF NOT EXISTS] <name> ON <collection> [(<column>)] …`
///
/// The optional `(<column>)` names the embedding column the index covers, so
/// one collection can carry several vector indexes (e.g. a text-embedding and
/// an image-embedding column). Omitted → the collection's default vector field.
pub async fn create_vector_index(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    sql: &str,
) -> Result<Vec<DdlResult>, DdlError> {
    crate::control::server::shared::ddl::neutral::object_permission::require_create_permission(
        state,
        identity,
        database_id,
        "vector indexes",
    )?;
    let stmt = parse_index_statement(sql, LEADING, &HEADER, OPTIONS, CONTEXT)?;
    let params = validate(&stmt.options)?;

    let index_name = &stmt.header.name;
    let collection = &stmt.header.collection;
    let field_name = stmt.header.column().to_string();
    let tenant_id = identity.tenant_id;

    let parent = super::support::ensure_index_target_supported(
        state,
        database_id,
        tenant_id,
        collection,
        CONTEXT,
    )?;
    let resolved_field = validate_strict_vector_column(
        state,
        database_id,
        tenant_id,
        collection,
        &field_name,
        params.dim,
    )?;
    let field_name = resolved_field.unwrap_or(field_name);
    let is_vector_primary = super::support::is_vector_primary_target(
        state,
        database_id,
        tenant_id,
        collection,
        CONTEXT,
    )?;

    let existing = state
        .credentials
        .catalog()
        .get_vector_index_params(
            database_id.as_u64(),
            tenant_id.as_u64(),
            collection,
            &field_name,
        )
        .map_err(|e| DdlError::from_error_in_context("read vector index params", &e))?;
    if existing.is_some() {
        return params_exist(&stmt, collection, &field_name);
    }

    // A name already taken by an index of any kind will leave exactly one of
    // the two droppable, since the registry is keyed by name.
    if let Some(taken) = index_name_holder(state, database_id, tenant_id, index_name, CONTEXT)? {
        return name_taken(&stmt, index_name, &taken);
    }

    let install_plan = PhysicalPlan::Vector(VectorOp::SetParams {
        collection: nodedb_types::QualifiedCollection::new(database_id, collection),
        field_name: field_name.clone(),
        dim: params.dim,
        m: params.m,
        ef_construction: params.ef_construction,
        metric: params.metric.clone(),
        index_type: params.index_type.clone(),
        pq_m: params.pq_m,
        ivf_cells: params.ivf_cells,
        ivf_nprobe: params.ivf_nprobe,
    });

    // The engine checks the stored rows against the new parameters, and a row
    // it cannot index refuses the statement before anything is durable. The
    // build can take long, so it runs before the DDL preparation lock. A create
    // that then loses the name puts the winner's parameters back.
    //
    // Inside an explicit transaction the parameters install at COMMIT from
    // the buffered catalog row, so the pre-flight changes nothing: only a
    // vector-primary index (which does not backfill document rows) probes for
    // a materialized index and refuses the same way.
    let in_transaction = ddl_buffer::is_active();
    #[cfg(feature = "failpoints")]
    park_before_preflight().await;
    if !in_transaction {
        crate::control::server::shared::ddl::engine_apply::apply_in_engine(
            state,
            tenant_id,
            database_id,
            collection,
            install_plan,
            CONTEXT,
        )
        .await?;
    } else if is_vector_primary {
        crate::control::server::shared::ddl::engine_apply::refuse_materialized_vector_index(
            state,
            tenant_id,
            database_id,
            collection,
            &field_name,
            CONTEXT,
        )
        .await?;
    }

    // The record, its owner and the parameters commit as one batch. The
    // replicated parameter row re-registers the index at boot via
    // `seed_vector_index_params`, and each node's post-apply appends its own
    // `VectorParams` redo record for `replay_vector_wal`, so a crash between
    // them converges on the next start.
    let stored = nodedb_types::StoredVectorIndexParams {
        database_id: database_id.as_u64(),
        tenant_id: tenant_id.as_u64(),
        collection: collection.to_string(),
        field_name: field_name.clone(),
        dim: params.dim,
        metric: params.metric.clone(),
        m: params.m,
        ef_construction: params.ef_construction,
        index_type: params.index_type.clone(),
        pq_m: params.pq_m,
        ivf_cells: params.ivf_cells,
        ivf_nprobe: params.ivf_nprobe,
        // Frozen by the proposer's stamp.
        modification_hlc: nodedb_types::Hlc::ZERO,
    };
    let registration = IndexRegistration {
        database_id,
        tenant_id,
        name: index_name,
        kind: IndexKind::Vector,
        collection,
        fields: vec![field_name.clone()],
        state: crate::control::security::catalog::IndexRecordState::Ready,
        parent,
    };
    let params_exist_now = Box::new({
        let (collection, field_name) = (collection.to_string(), field_name.clone());
        move |state: &SharedState| -> Result<bool, DdlError> {
            Ok(state
                .credentials
                .catalog()
                .get_vector_index_params(
                    database_id.as_u64(),
                    tenant_id.as_u64(),
                    &collection,
                    &field_name,
                )
                .map_err(|e| DdlError::from_error_in_context("read vector index params", &e))?
                .is_some())
        }
    });
    let created = propose_new_index(
        state,
        &registration,
        index_record_entry(&registration),
        &identity.username,
        vec![CatalogEntry::PutVectorIndexParams(Box::new(stored))],
        KindCheck::AlsoAtCommit(params_exist_now),
        CONTEXT,
    )
    .await?;
    if !in_transaction && !matches!(created, IndexCreate::Created) {
        reinstall_committed_params(state, database_id, tenant_id, collection, &field_name).await;
    }
    match created {
        IndexCreate::Created => {}
        IndexCreate::NameTaken(taken) => return name_taken(&stmt, index_name, &taken),
        IndexCreate::Blocked => return params_exist(&stmt, collection, &field_name),
    }

    state.audit_record(
        crate::control::security::audit::AuditEvent::AdminAction,
        Some(tenant_id),
        &identity.username,
        &format!(
            "created vector index '{index_name}' on '{collection}'{} \
             (metric={}, m={}, ef_construction={}, dim={}, index_type={}, \
             pq_m={}, ivf_cells={}, ivf_nprobe={})",
            describe_column(&field_name),
            params.metric,
            params.m,
            params.ef_construction,
            params.dim,
            params.index_type,
            params.pq_m,
            params.ivf_cells,
            params.ivf_nprobe,
        ),
    );

    Ok(vec![status()])
}

/// Hold the statement before its engine step while a test keeps the file
/// absent. `<file>.parked` tells the test that the statement arrived.
#[cfg(feature = "failpoints")]
async fn park_before_preflight() {
    use crate::fail_point::{FailAction, FailScope, lookup};
    let point = "ddl::vector_index::before_preflight";
    let Some(FailAction::WaitForFile(release)) = lookup(FailScope::Any, point) else {
        return;
    };
    if let Err(error) = std::fs::write(release.with_extension("parked"), b"") {
        tracing::warn!(%error, point, "mark the parked statement");
    }
    while !release.exists() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}

/// Put the committed parameters of `field_name` back on the core that took
/// the ones of a create that lost. The core keeps only one of the two plans:
/// it takes the parameters while its index is unbuilt, and reshapes a built one.
async fn reinstall_committed_params(
    state: &SharedState,
    database_id: DatabaseId,
    tenant_id: TenantId,
    collection: &str,
    field_name: &str,
) {
    let row = state.credentials.catalog().get_vector_index_params(
        database_id.as_u64(),
        tenant_id.as_u64(),
        collection,
        field_name,
    );
    let row = match row {
        Ok(Some(row)) => row,
        Ok(None) => return,
        Err(error) => {
            tracing::warn!(collection, field_name, %error, "read committed vector index params");
            return;
        }
    };
    for plan in [set_params_plan(&row), rebuild_plan(&row)] {
        let installed = crate::control::server::shared::ddl::engine_apply::apply_in_engine(
            state,
            tenant_id,
            database_id,
            collection,
            plan,
            CONTEXT,
        )
        .await;
        match installed {
            Ok(()) => return,
            Err(error) => tracing::warn!(
                collection,
                field_name,
                error = %error.message,
                "the core refused the committed vector index params"
            ),
        }
    }
}

/// Resolve every option to a value the engine will accept, or fail.
fn validate(options: &ParsedOptions) -> Result<VectorIndexParams, DdlError> {
    let metric = match options.text("METRIC") {
        Some(value) => closed_set(value, KNOWN_METRICS, "metric", CONTEXT)?,
        None => "cosine".to_string(),
    };

    let index_type = match options.text("INDEX_TYPE") {
        Some(value) => closed_set(value, KNOWN_INDEX_TYPES, "index_type", CONTEXT)?,
        None => "hnsw".to_string(),
    };

    // A zero-dimension index can never match anything, so an omitted DIM is
    // the same defect as an explicit `DIM 0` — reached without the user ever
    // typing a bad value. Both are refused here rather than at first search.
    let dim = options.uint("DIM").ok_or_else(|| {
        ddl_err(
            "42601",
            format!("{CONTEXT}: DIM is required; syntax: {SYNTAX}"),
        )
    })?;
    if dim == 0 {
        return Err(ddl_err(
            "22023",
            format!("{CONTEXT}: DIM must be greater than zero"),
        ));
    }

    let m = positive(options, "M", 16)?;
    let ef_construction = positive(options, "EF_CONSTRUCTION", 200)?;

    let uses_pq = matches!(index_type.as_str(), "hnsw_pq" | "ivf_pq");
    let pq_m = options.uint("PQ_M").unwrap_or(0);
    let ivf_cells = options.uint("IVF_CELLS").unwrap_or(0);
    let ivf_nprobe = options.uint("IVF_NPROBE").unwrap_or(0);

    if !uses_pq && (options.has("PQ_M") || options.has("IVF_CELLS") || options.has("IVF_NPROBE")) {
        return Err(ddl_err(
            "42601",
            format!(
                "{CONTEXT}: PQ_M / IVF_CELLS / IVF_NPROBE require INDEX_TYPE hnsw_pq or ivf_pq"
            ),
        ));
    }

    // An omitted PQ_M takes the engine default, which must fit the PQ limits too.
    let effective_pq_m = if pq_m > 0 {
        pq_m
    } else {
        nodedb_vector::index_config::DEFAULT_PQ_M
    };
    if uses_pq {
        nodedb_vector::quantize::pq::check_pq_shape(dim, effective_pq_m)
            .map_err(|e| ddl_err("22023", format!("{CONTEXT}: {e}")))?;
    }

    if index_type == "ivf_pq" && ivf_nprobe > 0 && ivf_cells > 0 && ivf_nprobe > ivf_cells {
        return Err(ddl_err(
            "22023",
            format!("{CONTEXT}: ivf_nprobe ({ivf_nprobe}) must not exceed ivf_cells ({ivf_cells})"),
        ));
    }

    if index_type != "ivf_pq" && options.has("IVF_NPROBE") && options.has("IVF_CELLS") {
        return Err(ddl_err(
            "42601",
            format!("{CONTEXT}: IVF_CELLS / IVF_NPROBE require INDEX_TYPE ivf_pq"),
        ));
    }

    Ok(VectorIndexParams {
        metric,
        m,
        ef_construction,
        dim,
        index_type,
        pq_m,
        ivf_cells,
        ivf_nprobe,
    })
}

/// An explicitly specified build parameter must be positive: zero reaches the
/// engine as "unspecified" and is silently replaced by the default, which is
/// not what a statement that named the option asked for.
fn positive(
    options: &ParsedOptions,
    name: &'static str,
    default: usize,
) -> Result<usize, DdlError> {
    match options.uint(name) {
        None => Ok(default),
        Some(0) => Err(ddl_err(
            "22023",
            format!("{CONTEXT}: {name} must be greater than zero"),
        )),
        Some(value) => Ok(value),
    }
}

#[cfg(test)]
#[path = "vector_index_tests.rs"]
mod tests;
