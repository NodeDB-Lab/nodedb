// SPDX-License-Identifier: BUSL-1.1

// ── Re-export shared types from nodedb-types ──
pub use nodedb_types::id::{DatabaseId, DocumentId, RequestId, TenantId, TxnId, VShardId};

#[cfg(test)]
#[path = "id_tests.rs"]
mod tests;
