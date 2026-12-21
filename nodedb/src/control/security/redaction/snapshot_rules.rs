// SPDX-License-Identifier: BUSL-1.1

//! Immutable redaction rules for one authenticated response scope.

use std::collections::BTreeMap;

use nodedb_types::{TenantId, Value};

use super::apply::redacted_typed_value;
use super::store::RedactionStore;
use super::types::{RedactionRule, policy_key};

/// Owned policy state captured before response evaluation.
#[derive(Debug, Clone)]
pub struct RedactionSnapshot {
    tenant_id: TenantId,
    collection: String,
    roles: Vec<String>,
    version: u64,
    rules: Vec<RedactionRule>,
}

impl RedactionStore {
    /// Capture rules using the authenticated tenant, collection, and ordered roles.
    /// The read lock covers both the rules and their policy version.
    pub fn snapshot_rules(
        &self,
        tenant_id: TenantId,
        collection: &str,
        roles: &[String],
    ) -> RedactionSnapshot {
        let policies = self.lock_read();
        let rules = roles
            .iter()
            .flat_map(|role| {
                policies
                    .get(&policy_key(tenant_id.as_u64(), collection, role))
                    .into_iter()
                    .flat_map(|policy| policy.rules.iter().cloned())
            })
            .collect();
        RedactionSnapshot {
            tenant_id,
            collection: collection.to_owned(),
            roles: roles.to_vec(),
            version: self.version(),
            rules,
        }
    }
}

impl RedactionSnapshot {
    pub fn tenant_id(&self) -> TenantId {
        self.tenant_id
    }
    pub fn collection(&self) -> &str {
        &self.collection
    }
    pub fn roles(&self) -> &[String] {
        &self.roles
    }
    pub fn version(&self) -> u64 {
        self.version
    }

    /// Mask source fields before aliases or computed expressions exist.
    pub fn apply(&self, row: &mut BTreeMap<String, Value>) {
        for rule in &self.rules {
            if let Some(current) = row.get(&rule.field) {
                let value = redacted_typed_value(&rule.mode, Some(current));
                row.insert(rule.field.clone(), value);
            }
        }
    }
}

#[cfg(test)]
#[path = "snapshot_rules_tests.rs"]
mod tests;
