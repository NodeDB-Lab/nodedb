// SPDX-License-Identifier: BUSL-1.1

//! Chunk dispatch and the refusals of an array bulk load.

use nodedb_mem::MemError;
use nodedb_sql::SqlError;
use nodedb_sql::catalog::SqlCatalog;
use nodedb_sql::engine_rules::{BulkLoadParams, BulkLoadPlan};

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl::neutral::collection::dml::{
    PlanBuilder, plan_and_dispatch_built,
};
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::entry::wrap_row_error;
use super::chunker::Chunk;
use super::decode::RowError;

/// Who loads, into which database, in which transaction scope.
pub(crate) struct ArrayLoadCtx<'a> {
    pub state: &'a SharedState,
    pub identity: &'a AuthenticatedIdentity,
    pub database_id: DatabaseId,
    pub txn_ctx: &'a DmlTxnCtx<'a>,
}

/// Dispatch one chunk through the write funnel.
pub(super) async fn dispatch_chunk(
    ctx: &ArrayLoadCtx<'_>,
    array: &str,
    chunk: Chunk,
    label: &str,
) -> Result<(), DdlError> {
    let Chunk { rows, first_row } = chunk;
    let collection = array.to_string();
    let build: PlanBuilder<'_> = Box::new(move |catalog: &dyn SqlCatalog| {
        let params = BulkLoadParams {
            collection: collection.clone(),
            cells: rows,
        };
        match nodedb_sql::planner::dml::plan_bulk_load(params, catalog)? {
            BulkLoadPlan::CellChunks(plans) => Ok(plans),
            BulkLoadPlan::RowInserts => Err(SqlError::Unsupported {
                detail: format!("COPY: '{collection}' is no longer an array"),
            }),
        }
    });
    plan_and_dispatch_built(
        ctx.state,
        ctx.identity,
        ctx.identity.tenant_id,
        ctx.database_id,
        build,
        ctx.txn_ctx,
        true,
    )
    .await
    .map_err(|e| refuse(e, first_row, label))?;
    Ok(())
}

/// The `54000` refusal of an incomplete record of `len` bytes that the memory
/// governor refuses to hold.
pub(super) fn record_over_cap(len: usize, refusal: &MemError, row: usize, label: &str) -> DdlError {
    let e = DdlError::new(
        "54000",
        format!(
            "{len} bytes hold no record end, and the memory governor refuses to hold them: \
             {refusal}; check the input's line breaks and quotes"
        ),
    );
    refuse(e, row, label)
}

/// A refused row. Row 0 is the input as a whole, such as a bad delimiter,
/// so its message names no row.
pub(super) fn refuse_row(e: RowError, label: &str) -> DdlError {
    if e.row == 0 {
        return DdlError::new(
            e.sqlstate,
            format!("COPY: {label}: {} (0 rows committed)", e.message),
        );
    }
    let row = e.row;
    refuse(DdlError::new(e.sqlstate, e.message), row, label)
}

/// `COPY: <label> row <n>: <message> (0 rows committed)`.
pub(super) fn refuse(e: DdlError, row: usize, label: &str) -> DdlError {
    let mut e = wrap_row_error(e, row, label);
    e.message = format!("{} (0 rows committed)", e.message);
    e
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_refusal_names_the_row_and_zero_committed() {
        let e = refuse_row(RowError::new(1000, "22P02", "bad value".into()), "CSV");
        assert_eq!(e.sqlstate, "22P02");
        assert_eq!(
            e.message,
            "COPY: CSV row 1000: bad value (0 rows committed)"
        );
    }

    #[test]
    fn an_endless_record_is_refused_with_54000() {
        let refusal = MemError::BudgetExhausted {
            engine: nodedb_mem::EngineId::Array,
            requested: 300,
            available: 200,
            limit: 1000,
        };
        let e = record_over_cap(300, &refusal, 7, "CSV");
        assert_eq!(e.sqlstate, "54000");
        assert!(
            e.message.starts_with("COPY: CSV row 7: 300 bytes"),
            "{}",
            e.message
        );
        assert!(e.message.contains("limit: 1000 bytes"), "{}", e.message);
        assert!(e.message.ends_with("(0 rows committed)"), "{}", e.message);
    }
}
