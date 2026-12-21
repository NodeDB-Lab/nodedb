// SPDX-License-Identifier: BUSL-1.1

//! Replay arm for `RecordType::SurrogateBindBatch`: idempotently re-apply
//! every `(surrogate, pk_bytes)` binding of the batch to the catalog and
//! advance the in-memory registry past the highest bound surrogate.

use nodedb_types::DatabaseId;
use nodedb_types::Surrogate;
use nodedb_types::TenantId;
use nodedb_wal::record::SurrogateBindBatchPayload;

use crate::control::security::catalog::SystemCatalog;
use crate::control::surrogate::SurrogateRegistryHandle;

/// Write every binding of `batch` in one catalog transaction, insert or
/// overwrite, in batch order. Returns the number of bindings applied.
pub fn apply_surrogate_bind_batch(
    batch: &SurrogateBindBatchPayload,
    database_id: DatabaseId,
    tenant_id: TenantId,
    catalog: &SystemCatalog,
    registry: &SurrogateRegistryHandle,
) -> crate::Result<usize> {
    let rows: Vec<(&[u8], Surrogate)> = batch
        .entries
        .iter()
        .map(|(surrogate, pk)| (pk.as_slice(), Surrogate::new(*surrogate)))
        .collect();
    catalog.overwrite_surrogates(
        nodedb_types::CollectionKey::from_bare(database_id, &batch.collection),
        tenant_id,
        &rows,
    )?;
    let Some(highest) = batch.entries.iter().map(|(surrogate, _)| *surrogate).max() else {
        return Ok(0);
    };
    let guard = registry.write().map_err(|_| crate::Error::Internal {
        detail: "surrogate registry lock poisoned during WAL replay".into(),
    })?;
    // Bind records can legally be below the current hwm — `SurrogateAlloc`
    // records flush in batches at the 1024-ops boundary, so during replay
    // the alloc record may advance the registry past binds replayed later
    // in the stream. Only raise; never lower; never fail.
    if highest > guard.current_hwm() {
        guard.restore_hwm(highest)?;
    }
    Ok(rows.len())
}

#[cfg(test)]
#[path = "bind_tests.rs"]
mod tests;
