// SPDX-License-Identifier: BUSL-1.1

//! Capture site for a failed secondary-index build whose catalog rollback failed.

use faultbox::{Capture, EventKind, error_chain_of};

use super::shared::error_class;
use crate::diag::context;

/// Report a secondary-index catalog rollback failure after backfill errored.
pub fn index_rollback_failed(
    err: &(dyn std::error::Error + 'static),
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    index_name: &str,
) {
    let class = error_class(err);
    let ctx = context::IndexRollbackFailed {
        database_id,
        tenant_id,
        collection,
        index_name,
        cause_class: &class,
    };
    let _ = Capture::new(
        EventKind::Error,
        "secondary index catalog rollback failed after backfill error",
    )
    .error_chain(error_chain_of(err))
    .domain(&ctx)
    .emit();
}
