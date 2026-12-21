// SPDX-License-Identifier: BUSL-1.1

//! Canonical grouping and authorization preflight for ILP batches.
//!
//! Parses and authorizes every unique collection in a batch before any
//! quota accounting, task construction, sequencer submission, or catalog
//! projection work runs.

use std::collections::BTreeMap;

use crate::control::security::audit::AuditEmitter;
use crate::control::security::identity::{AuthenticatedIdentity, Permission};
use crate::control::server::shared::authorization::authorize_collection;
use crate::types::DatabaseId;

/// Preflighted raw ILP lines for one canonical measurement.
///
/// `raw_lines` preserve physical source order; map iteration canonicalizes
/// measurement order. `catalog_time_column` and `catalog_fields` are a
/// rebuildable control-plane projection of the authoritative timeseries-engine
/// schema.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct IlpMeasurementBatch {
    pub(super) measurement: String,
    pub(super) raw_lines: Vec<String>,
    /// The column inference names for the line timestamp. The catalog merge
    /// drops it for a collection whose declared time key carries that time.
    pub(super) catalog_time_column: Option<(String, String)>,
    /// The inferred tag and field columns, in inference order.
    pub(super) catalog_fields: Vec<(String, String)>,
}

impl IlpMeasurementBatch {
    /// The batch of `raw_lines`, all of `measurement`, with the catalog
    /// projection inferred from them. Authorizes nothing: the caller has
    /// already authorized the write to `measurement`.
    pub(crate) fn from_lines(
        measurement: String,
        raw_lines: Vec<String>,
    ) -> Result<Self, crate::engine::timeseries::ilp::IlpError> {
        let grouped_source = raw_lines.join("\n");
        let parsed_group = crate::engine::timeseries::ilp::parse_batch(&grouped_source)?;
        let schema = crate::engine::timeseries::ilp_ingest::infer_schema(parsed_group.lines());
        let mut catalog_time_column = None;
        let mut catalog_fields = Vec::with_capacity(schema.columns.len());
        for (index, (name, ty)) in schema.columns.iter().enumerate() {
            let projected = (name.clone(), ty.ddl_type_name().to_owned());
            if index == schema.timestamp_idx {
                catalog_time_column = Some(projected);
            } else {
                catalog_fields.push(projected);
            }
        }
        Ok(Self {
            measurement,
            raw_lines,
            catalog_time_column,
            catalog_fields,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum IlpPreflightFailure {
    Parse,
    PermissionDenied,
}

/// Parse and authorize every unique collection before quota accounting, task
/// construction, sequencer submission, or catalog projection work.
///
/// A `BTreeMap` gives canonical deterministic authorization/dispatch order,
/// while appending each original raw line preserves source order within a
/// measurement group.
pub(super) fn preflight_ilp_batch(
    identity: &AuthenticatedIdentity,
    database_id: DatabaseId,
    batch: &str,
    permissions: &crate::control::security::permission::PermissionStore,
    roles: &crate::control::security::role::RoleStore,
    audit: &dyn AuditEmitter,
) -> Result<Vec<IlpMeasurementBatch>, IlpPreflightFailure> {
    let parsed = crate::engine::timeseries::ilp::parse_batch(batch)
        .map_err(|_| IlpPreflightFailure::Parse)?;
    if parsed.lines().is_empty() {
        return Err(IlpPreflightFailure::Parse);
    }

    let mut grouped = BTreeMap::<String, Vec<String>>::new();
    for line in parsed.lines() {
        grouped
            .entry(line.measurement.to_string())
            .or_default()
            .push(line.raw.to_owned());
    }

    let mut groups = Vec::with_capacity(grouped.len());
    for (measurement, raw_lines) in grouped {
        authorize_collection(
            identity,
            database_id,
            &measurement,
            Permission::Write,
            permissions,
            roles,
            audit,
        )
        .map_err(|_| IlpPreflightFailure::PermissionDenied)?;
        groups.push(
            IlpMeasurementBatch::from_lines(measurement, raw_lines)
                .map_err(|_| IlpPreflightFailure::Parse)?,
        );
    }
    Ok(groups)
}

#[cfg(test)]
#[path = "preflight_tests.rs"]
mod tests;
