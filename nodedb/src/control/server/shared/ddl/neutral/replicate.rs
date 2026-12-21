// SPDX-License-Identifier: BUSL-1.1

//! Shared propose helper for replicated neutral DDL writes.
//!
//! A replicated catalog mutation proposes a `CatalogEntry`. The proposer
//! applies it on this node through the metadata group, with its post-apply
//! hooks. A handler never writes the catalog itself.

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::metadata_proposer::propose_catalog_entry_async;
use crate::control::propose_outcome::ProposeOutcome;
use crate::control::state::SharedState;

use super::super::result::DdlError;

/// Propose `entry`, on any runtime flavor. It awaits every wait of the
/// propose, the entry's post-apply Data Plane work included.
///
/// A propose failure keeps the SQLSTATE class of its typed error.
pub(crate) async fn propose_and_apply_async(
    state: &SharedState,
    entry: &CatalogEntry,
) -> Result<(), DdlError> {
    propose_and_apply_outcome_async(state, entry)
        .await
        .map(|_| ())
}

/// [`propose_and_apply_async`], returning the outcome the proposer reported.
pub(crate) async fn propose_and_apply_outcome_async(
    state: &SharedState,
    entry: &CatalogEntry,
) -> Result<ProposeOutcome, DdlError> {
    propose_catalog_entry_async(state, entry)
        .await
        .map_err(|e| DdlError::from_error_in_context("catalog propose failed", &e))
}

#[cfg(test)]
#[path = "replicate_tests.rs"]
mod tests;
