// SPDX-License-Identifier: BUSL-1.1

//! Timeseries plan builders.

use nodedb_types::QualifiedCollection;
use nodedb_types::protocol::TextFields;

use crate::bridge::envelope::PhysicalPlan;
use crate::control::server::native::dispatch::DispatchCtx;
use crate::engine::timeseries::resolved_ingest::{
    CLONE_COPY_INGEST_FORMAT, RESOLVED_INGEST_FORMAT,
};
use nodedb_physical::physical_plan::TimeseriesOp;

pub(crate) async fn build_scan(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let start = fields.time_range_start.unwrap_or(0);
    let end = fields.time_range_end.unwrap_or(i64::MAX);
    let limit = super::requested_limit(fields)?;
    // An interval that does not parse is refused by value, never read as
    // "no bucketing".
    let bucket_interval_ms = match fields.bucket_interval.as_deref() {
        None => 0,
        Some(text) => {
            let ms = nodedb_types::kv_parsing::parse_interval_to_ms(text).map_err(|_| {
                crate::Error::BadRequest {
                    detail: format!("invalid bucket_interval '{text}'"),
                }
            })?;
            i64::try_from(ms).map_err(|_| crate::Error::BadRequest {
                detail: format!("bucket_interval '{text}' is too large"),
            })?
        }
    };

    Ok(PhysicalPlan::Timeseries(TimeseriesOp::Scan {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        time_range: (start, end),
        projection: Vec::new(),
        limit,
        filters: Vec::new(),
        sort_keys: Vec::new(),
        bucket_interval_ms,
        group_by: Vec::new(),
        aggregates: Vec::new(),
        gap_fill: String::new(),
        computed_columns: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        valid_at_ms: None,
        having: Vec::new(),
        tiering: None,
        output_columns: Vec::new(),
    }))
}

pub(crate) async fn build_ingest(
    ctx: &DispatchCtx<'_>,
    fields: &TextFields,
    collection: &str,
) -> crate::Result<PhysicalPlan> {
    let payload = fields
        .payload
        .as_ref()
        .or(fields.data.as_ref())
        .ok_or_else(|| crate::Error::BadRequest {
            detail: "missing 'payload' or 'data'".to_string(),
        })?
        .clone();
    let format = fields.format.as_deref().unwrap_or("ilp").to_string();
    // A resolved batch and a clone copy carry server-stamped rows, so a
    // client cannot name either format.
    if format == RESOLVED_INGEST_FORMAT || format == CLONE_COPY_INGEST_FORMAT {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "timeseries ingest into '{collection}' takes format 'ilp', 'msgpack' or \
                 'json', got the server format '{format}'"
            ),
        });
    }

    Ok(PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: QualifiedCollection::new(ctx.database_id(), collection),
        payload,
        format,
        wal_lsn: None,
        // Native bulk ingest forwards the opaque payload (typically ILP
        // or pre-encoded msgpack); the CP cannot enumerate row PKs
        // without a decode pass, so the engine integration owns
        // per-row identity binding.
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    }))
}
