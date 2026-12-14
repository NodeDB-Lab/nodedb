// SPDX-License-Identifier: BUSL-1.1

//! `AlertRegistry` verifier.
//!
//! Checks that the in-memory `AlertRegistry` is consistent with
//! the `_system.alert_rules` redb table.
//!
//! **What it checks:**
//! - Every alert rule in redb has a matching entry in memory
//!   (key = `{tenant_id}|{name}`, value encodes `enabled` and
//!   `collection` so mutations to either field surface).
//! - Every alert rule in memory has a backing redb row.
//!
//! **What it does NOT check:**
//! - Whether the source collection exists or is active. That
//!   cross-entity check is deferred to a future integrity pass.
//!   The verifier strictly covers load_from coherence.

use crate::control::security::catalog::SystemCatalog;
use crate::event::alert::AlertRegistry;

use super::super::divergence::{Divergence, DivergenceKind};
use super::diff::diff_sorted;

pub fn verify_alerts(
    registry: &AlertRegistry,
    catalog: &SystemCatalog,
) -> crate::Result<Vec<Divergence>> {
    let mut expected: Vec<(String, String)> = catalog
        .load_all_alert_rules()?
        .into_iter()
        .map(|a| {
            let key = format!("{}|{}|{}", a.database_id, a.tenant_id, a.name);
            let value = format!("en={},coll={}", a.enabled, a.collection);
            (key, value)
        })
        .collect();
    expected.sort_by(|a, b| a.0.cmp(&b.0));

    let mut actual: Vec<(String, String)> = registry
        .list_all()
        .into_iter()
        .map(|a| {
            let key = format!("{}|{}|{}", a.database_id, a.tenant_id, a.name);
            let value = format!("en={},coll={}", a.enabled, a.collection);
            (key, value)
        })
        .collect();
    actual.sort_by(|a, b| a.0.cmp(&b.0));

    let diff = diff_sorted(&expected, &actual, |a, b| a == b);
    let mut out = Vec::new();
    for (key, _) in &diff.only_in_expected {
        out.push(Divergence::new(DivergenceKind::MissingInRegistry {
            registry: "alert_rules",
            key: key.clone(),
        }));
    }
    for (key, _) in &diff.only_in_actual {
        out.push(Divergence::new(DivergenceKind::ExtraInRegistry {
            registry: "alert_rules",
            key: key.clone(),
        }));
    }
    for (key, redb_val, mem_val) in &diff.mismatched {
        out.push(Divergence::new(DivergenceKind::ValueMismatch {
            registry: "alert_rules",
            key: key.clone(),
            detail: format!("redb={redb_val}, memory={mem_val}"),
        }));
    }
    Ok(out)
}

/// Repair: clear and reload from redb.
pub fn repair_alerts(registry: &AlertRegistry, catalog: &SystemCatalog) -> crate::Result<()> {
    registry.clear_and_reload(catalog)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::event::alert::types::{AlertCondition, AlertDef, CompareOp};

    fn alert(database_id: u64, name: &str, enabled: bool) -> AlertDef {
        AlertDef {
            database_id,
            tenant_id: 1,
            name: name.into(),
            collection: "m".into(),
            where_filter: None,
            condition: AlertCondition {
                agg_func: "avg".into(),
                column: "t".into(),
                op: CompareOp::Gt,
                threshold: 1.0,
            },
            group_by: Vec::new(),
            window_ms: 1000,
            fire_after: 1,
            recover_after: 1,
            severity: "warning".into(),
            notify_targets: Vec::new(),
            enabled,
            owner: "o".into(),
            created_at: 0,
        }
    }

    /// Two databases may each hold an alert of one name that differ.
    #[test]
    fn one_name_in_two_databases_is_no_divergence() {
        let dir = tempfile::tempdir().expect("tmpdir");
        let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("catalog");
        let registry = AlertRegistry::new();
        for i in 0..16 {
            let name = format!("a{i}");
            for (database_id, enabled) in [(1, true), (2, false)] {
                let def = alert(database_id, &name, enabled);
                catalog.put_alert_rule(&def).expect("put");
                registry.register(def);
            }
        }

        let divergences = verify_alerts(&registry, &catalog).expect("verify");

        assert!(divergences.is_empty(), "{divergences:?}");
    }
}
