// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for tenant sequence listings.
//!
//! Ensures `DROP COLLECTION` cascading implicit `{collection}_{field}_seq`
//! cleanup sees `SERIAL` sequences created earlier in the same transaction.

use std::collections::BTreeMap;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::security::catalog::sequence_types::StoredSequence;
use crate::control::server::shared::session::ddl_buffer;

/// Merge this connection's uncommitted sequence DDL into a committed listing.
pub fn resolve_tenant_sequences(
    database_id: u64,
    tenant_id: u64,
    committed: Vec<StoredSequence>,
) -> Vec<StoredSequence> {
    let replayed = ddl_buffer::with_buffered(|buffered| {
        let mut by_name: BTreeMap<String, StoredSequence> = committed
            .iter()
            .map(|seq| (seq.name.clone(), seq.clone()))
            .collect();
        let mut touched = false;
        for item in buffered {
            match &item.entry {
                CatalogEntry::PutSequence(stored)
                    if stored.database_id == database_id && stored.tenant_id == tenant_id =>
                {
                    by_name.insert(stored.name.clone(), (**stored).clone());
                    touched = true;
                }
                CatalogEntry::DeleteSequence {
                    database_id: entry_db,
                    tenant_id: entry_tenant,
                    name,
                    ..
                } if *entry_db == database_id && *entry_tenant == tenant_id => {
                    by_name.remove(name);
                    touched = true;
                }
                _ => {}
            }
        }
        touched.then(|| by_name.into_values().collect::<Vec<_>>())
    });
    match replayed {
        Some(Some(seqs)) => seqs,
        Some(None) | None => committed,
    }
}
