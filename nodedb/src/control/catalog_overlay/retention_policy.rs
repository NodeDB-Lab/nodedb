// SPDX-License-Identifier: BUSL-1.1

//! Uncommitted-DDL overlay for retention policies.
//!
//! Retention policies created, altered, or dropped inside an open transaction
//! stay in `ddl_buffer` until COMMIT; `RetentionPolicyRegistry` is only updated
//! in `post_apply`. Replaying buffered entries over committed registry reads
//! keeps `CREATE`, `ALTER`, `DROP`, and `SHOW RETENTION POLICIES` consistent
//! within the same transaction while leaving other sessions unaffected.

use std::collections::BTreeMap;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::server::shared::session::ddl_buffer;
use crate::engine::timeseries::retention_policy::{RetentionPolicyDef, RetentionPolicyRegistry};

fn targets(entry: &CatalogEntry, database_id: u64, tenant_id: u64, name: &str) -> bool {
    match entry {
        CatalogEntry::PutRetentionPolicy(def) => {
            def.database_id == database_id && def.tenant_id == tenant_id && def.name == name
        }
        CatalogEntry::DeleteRetentionPolicy {
            database_id: entry_db,
            tenant_id: entry_tenant,
            name: entry_name,
            ..
        } => *entry_db == database_id && *entry_tenant == tenant_id && entry_name == name,
        _ => false,
    }
}

fn step(current: Option<RetentionPolicyDef>, entry: &CatalogEntry) -> Option<RetentionPolicyDef> {
    match entry {
        CatalogEntry::PutRetentionPolicy(def) => Some((**def).clone()),
        CatalogEntry::DeleteRetentionPolicy { .. } => None,
        _ => current,
    }
}

/// Resolve one retention policy by name through uncommitted DDL.
pub fn resolve_retention_policy(
    database_id: u64,
    tenant_id: u64,
    name: &str,
    committed: Option<RetentionPolicyDef>,
) -> Option<RetentionPolicyDef> {
    super::core::resolve(
        committed,
        |entry| targets(entry, database_id, tenant_id, name),
        step,
    )
}

/// List every retention policy for `(database_id, tenant_id)`, merging
/// uncommitted buffered mutations over `registry`.
pub fn resolve_retention_policies(
    database_id: u64,
    tenant_id: u64,
    registry: &RetentionPolicyRegistry,
) -> Vec<RetentionPolicyDef> {
    let committed = registry.list_for_tenant_in_database(database_id, tenant_id);
    let overlaid = ddl_buffer::with_buffered(|buffered| {
        let mut by_name: BTreeMap<String, RetentionPolicyDef> = committed
            .iter()
            .map(|def| (def.name.clone(), def.clone()))
            .collect();
        let mut touched = false;
        for item in buffered {
            match &item.entry {
                CatalogEntry::PutRetentionPolicy(def)
                    if def.database_id == database_id && def.tenant_id == tenant_id =>
                {
                    by_name.insert(def.name.clone(), (**def).clone());
                    touched = true;
                }
                CatalogEntry::DeleteRetentionPolicy {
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
    match overlaid {
        Some(Some(policies)) => policies,
        Some(None) | None => committed,
    }
}

/// Resolve the retention policy targeting `collection` through uncommitted DDL.
pub fn resolve_retention_policy_for_collection(
    database_id: u64,
    tenant_id: u64,
    collection: &str,
    registry: &RetentionPolicyRegistry,
) -> Option<RetentionPolicyDef> {
    if !ddl_buffer::is_active() {
        return registry.get_for_collection(database_id, tenant_id, collection);
    }
    resolve_retention_policies(database_id, tenant_id, registry)
        .into_iter()
        .find(|policy| policy.collection == collection)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::control::server::shared::session::conn_scope;
    use crate::engine::timeseries::retention_policy::TierDef;

    fn sample(name: &str, collection: &str) -> RetentionPolicyDef {
        RetentionPolicyDef {
            database_id: 0,
            tenant_id: 1,
            name: name.to_owned(),
            collection: collection.to_owned(),
            tiers: vec![TierDef {
                tier_index: 0,
                resolution_ms: 0,
                aggregates: Vec::new(),
                retain_ms: 60_000,
                archive: None,
            }],
            auto_tier: false,
            enabled: true,
            eval_interval_ms: RetentionPolicyDef::DEFAULT_EVAL_INTERVAL_MS,
            owner: "alice".into(),
            created_at: 100,
        }
    }

    #[tokio::test]
    async fn create_then_drop_policy_in_one_txn_is_consistent() {
        let reg = RetentionPolicyRegistry::new();
        reg.register(sample("old_p", "metrics"));
        conn_scope::scoped(async {
            ddl_buffer::activate();
            assert!(resolve_retention_policy_for_collection(0, 1, "metrics", &reg).is_some());
            assert!(ddl_buffer::try_buffer(
                CatalogEntry::DeleteRetentionPolicy {
                    database_id: 0,
                    tenant_id: 1,
                    name: "old_p".into(),
                    collection: "metrics".into(),
                }
            ));
            assert!(resolve_retention_policy_for_collection(0, 1, "metrics", &reg).is_none());
            assert!(ddl_buffer::try_buffer(CatalogEntry::PutRetentionPolicy(
                Box::new(sample("new_p", "metrics"))
            )));
            let resolved =
                resolve_retention_policy_for_collection(0, 1, "metrics", &reg).expect("new_p");
            assert_eq!(resolved.name, "new_p");
            assert_eq!(resolve_retention_policies(0, 1, &reg).len(), 1);
        })
        .await;
    }
}
