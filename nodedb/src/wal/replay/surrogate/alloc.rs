// SPDX-License-Identifier: BUSL-1.1

//! Replay arm for `RecordType::SurrogateAlloc`: monotonically advance
//! the in-memory `SurrogateRegistry` hwm.

use nodedb_wal::record::SurrogateAllocPayload;

use crate::control::surrogate::SurrogateRegistryHandle;

pub fn apply_surrogate_alloc(
    payload: &[u8],
    registry: &SurrogateRegistryHandle,
) -> crate::Result<()> {
    let parsed = SurrogateAllocPayload::from_bytes(payload).map_err(crate::Error::Wal)?;
    let guard = registry.write().map_err(|_| crate::Error::Internal {
        detail: "surrogate registry lock poisoned during WAL replay".into(),
    })?;
    guard.restore_hwm(parsed.hi)?;
    Ok(())
}

#[cfg(test)]
#[path = "alloc_tests.rs"]
mod tests;
