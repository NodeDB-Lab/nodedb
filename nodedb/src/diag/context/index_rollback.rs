// SPDX-License-Identifier: BUSL-1.1

//! Forensic payload for a failed secondary-index build whose catalog rollback
//! also failed.

use faultbox::DomainContext;
use faultbox::serde_json::{Value, json};

/// One secondary-index build whose catalog rollback failed after backfill errored.
pub(in crate::diag) struct IndexRollbackFailed<'a> {
    pub database_id: u64,
    pub tenant_id: u64,
    pub collection: &'a str,
    pub index_name: &'a str,
    pub cause_class: &'a str,
}

impl DomainContext for IndexRollbackFailed<'_> {
    fn domain_kind(&self) -> &'static str {
        "nodedb.index_rollback_failed"
    }

    fn grouping_key(&self) -> String {
        format!("cause={}", self.cause_class)
    }

    fn to_json(&self) -> Value {
        json!({
            "database_id": self.database_id,
            "tenant_id": self.tenant_id,
            "collection": self.collection,
            "index_name": self.index_name,
            "cause_class": self.cause_class,
        })
    }
}
