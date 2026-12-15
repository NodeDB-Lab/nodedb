// SPDX-License-Identifier: BUSL-1.1

//! Debug-build referential integrity check after a catalog apply.

use crate::control::catalog_entry::entry::CatalogEntry;
use crate::control::cluster::recovery_check::divergence::DivergenceKind;
use crate::control::security::catalog::SystemCatalog;

/// Raise when `catalog` holds an orphan row after `entry` applied.
///
/// Only `OrphanRow` counts: a primary row without its owner row, or the
/// reverse. `DanglingReference` is test-fixture hygiene or legitimate startup
/// state, left to the full startup-time verifier.
pub(super) fn check(entry: &CatalogEntry, catalog: &SystemCatalog) -> Result<(), crate::Error> {
    let orphans: Vec<_> =
        crate::control::cluster::recovery_check::integrity::verify_redb_integrity(catalog)
            .into_iter()
            .filter(|d| matches!(d.kind, DivergenceKind::OrphanRow { .. }))
            .collect();
    let Some(DivergenceKind::OrphanRow { kind, .. }) = orphans.first().map(|d| &d.kind) else {
        return Ok(());
    };
    crate::diag::catalog_apply_orphan_row(entry.kind(), kind, orphans.len());
    Err(crate::Error::CatalogIntegrityViolation {
        entry_kind: entry.kind().to_string(),
        detail: format!(
            "every parent-replicated Put* variant must write both the primary row \
             and the StoredOwner row; orphan violations: {orphans:?}"
        ),
    })
}
