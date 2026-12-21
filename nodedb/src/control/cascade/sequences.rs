// SPDX-License-Identifier: BUSL-1.1

//! Implicit-sequence enumeration for `PurgeCollection` cascade.
//!
//! `SERIAL` / `BIGSERIAL` columns transparently create a sequence
//! named `{collection}_{field}_seq` at `CREATE TABLE` time. Those
//! sequences are owned by the collection even though there is no
//! explicit FK — when the collection is dropped with `CASCADE`, they
//! must go too.
//!
//! The enumeration is deliberately conservative: we only match
//! sequence names of the form `{collection}_<suffix>_seq`. A
//! user-named sequence that happens to share the prefix by coincidence
//! is treated as a dependent, which is the safe side — the operator
//! must explicitly re-create it if they want to keep it. The
//! alternative (look up declared `SERIAL` columns on the collection)
//! would miss sequences created by earlier schema versions whose
//! metadata has since changed.

use crate::control::security::catalog::SystemCatalog;

/// Enumerate implicit sequences owned by `(database_id, tenant_id,
/// collection)`. Returns sequence names only.
pub fn find_implicit_sequences(
    catalog: &SystemCatalog,
    database_id: u64,
    tenant_id: u64,
    collection: &str,
) -> crate::Result<Vec<String>> {
    let prefix = format!("{collection}_");
    let all = catalog.load_sequences_for_tenant(database_id, tenant_id)?;
    let mut out: Vec<String> = all
        .into_iter()
        .filter_map(|s| {
            if s.name.starts_with(&prefix) && s.name.ends_with("_seq") {
                Some(s.name)
            } else {
                None
            }
        })
        .collect();
    out.sort();
    Ok(out)
}

#[cfg(test)]
#[path = "sequences_tests.rs"]
mod tests;
