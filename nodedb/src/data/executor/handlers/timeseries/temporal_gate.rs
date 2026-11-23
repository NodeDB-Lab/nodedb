// SPDX-License-Identifier: BUSL-1.1

//! The temporal-column gate of a timeseries ingest.
//!
//! Every ingest path parses its payload into ILP lines and runs this gate
//! before the first row is staged, resolved or stored. The gate applies the
//! rule every non-planner ingest shares (`ingest_valid_time`).

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::ingest_valid_time::{IngestTemporal, RowOrigin};
use crate::engine::timeseries::ilp::IlpLine;
use crate::engine::timeseries::resolved_ingest::CLONE_COPY_INGEST_FORMAT;
use crate::types::{DatabaseId, TenantId};

/// Where the rows of an ingest in `format` come from. A clone copy, which a
/// RESTORE also uses, carries stored versions. Every other format carries
/// new rows.
pub(in crate::data::executor) fn ingest_origin(format: &str) -> RowOrigin {
    if format == CLONE_COPY_INGEST_FORMAT {
        RowOrigin::Stored
    } else {
        RowOrigin::Write
    }
}

impl CoreLoop {
    /// Refuse `lines` when one of them sets `_ts_system`, `_ts_valid_from`
    /// or `_ts_valid_until` the wrong way for `collection`.
    ///
    /// The refusal names the column, the collection and the value kind
    /// (`IngestTemporal::line_bounds`).
    pub(in crate::data::executor) fn admit_ts_temporal_lines(
        &self,
        database_id: DatabaseId,
        tid: TenantId,
        collection: &str,
        lines: &[IlpLine<'_>],
        origin: RowOrigin,
    ) -> crate::Result<()> {
        let temporal = IngestTemporal {
            collection,
            bitemporal: self.is_bitemporal(database_id.as_u64(), tid.as_u64(), collection),
            origin,
        };
        for line in lines {
            temporal.line_bounds(line)?;
        }
        Ok(())
    }
}
