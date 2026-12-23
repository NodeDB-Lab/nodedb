// SPDX-License-Identifier: BUSL-1.1

//! Rows without a clock, as entries, for the tests that key and restore them.

use nodedb_types::DatabaseId;

use crate::control::catalog_entry::CatalogEntry;
use crate::control::catalog_entry::apply::apply_to;
use crate::control::security::catalog::{StoredRedactionPolicy, StoredRlsPolicy, SystemCatalog};
use crate::event::alert::types::{AlertCondition, AlertDef, CompareOp};
use crate::event::scheduler::types::{MissedPolicy, ScheduleDef, ScheduleScope};
use crate::event::streaming_mv::StreamingMvDef;

/// Two definitions of one name, and the delete of that name.
pub(crate) struct ClocklessRow {
    pub kind: &'static str,
    pub first: CatalogEntry,
    pub second: CatalogEntry,
    pub delete: CatalogEntry,
}

pub(crate) fn rls_policy(name: &str, predicate: &str) -> CatalogEntry {
    CatalogEntry::PutRlsPolicy(Box::new(StoredRlsPolicy {
        tenant_id: 7,
        database_id: 3,
        collection: "3/orders".into(),
        display_collection: "orders".into(),
        name: name.into(),
        policy_type_tag: 0,
        predicate_text: predicate.into(),
        mode_tag: 0,
        on_deny_json: "\"Silent\"".into(),
        enabled: true,
        created_by: "alice".into(),
        created_at: 100,
    }))
}

fn redaction_policy(rules_json: &str) -> CatalogEntry {
    CatalogEntry::PutRedactionPolicy(Box::new(StoredRedactionPolicy {
        tenant_id: 7,
        collection: "3/orders".into(),
        display_collection: "orders".into(),
        for_role: "x".into(),
        name: "label".into(),
        rules_json: rules_json.into(),
    }))
}

fn schedule(cron_expr: &str) -> CatalogEntry {
    CatalogEntry::PutSchedule(Box::new(ScheduleDef {
        database_id: 3,
        tenant_id: 7,
        name: "x".into(),
        cron_expr: cron_expr.into(),
        body_sql: "BEGIN RETURN 1; END".into(),
        scope: ScheduleScope::Normal,
        missed_policy: MissedPolicy::Skip,
        allow_overlap: true,
        enabled: true,
        target_collection: None,
        owner: "alice".into(),
        created_at: 100,
    }))
}

fn alert_rule(threshold: f64) -> CatalogEntry {
    CatalogEntry::PutAlertRule(Box::new(AlertDef {
        database_id: 3,
        tenant_id: 7,
        name: "x".into(),
        collection: "metrics".into(),
        where_filter: None,
        condition: AlertCondition {
            agg_func: "avg".into(),
            column: "v".into(),
            op: CompareOp::Gt,
            threshold,
        },
        group_by: Vec::new(),
        window_ms: 1_000,
        fire_after: 1,
        recover_after: 1,
        severity: "warning".into(),
        notify_targets: Vec::new(),
        enabled: true,
        owner: "alice".into(),
        created_at: 100,
    }))
}

/// One row of each kind that holds no clock.
pub(crate) fn clockless_rows() -> Vec<ClocklessRow> {
    vec![
        ClocklessRow {
            kind: "rls policy",
            first: rls_policy("x", "a = 1"),
            second: rls_policy("x", "a = 2"),
            delete: CatalogEntry::DeleteRlsPolicy {
                tenant_id: 7,
                collection: "3/orders".into(),
                name: "x".into(),
            },
        },
        ClocklessRow {
            kind: "redaction policy",
            first: redaction_policy("[]"),
            second: redaction_policy("[ ]"),
            delete: CatalogEntry::DeleteRedactionPolicy {
                tenant_id: 7,
                collection: "3/orders".into(),
                for_role: "x".into(),
            },
        },
        ClocklessRow {
            kind: "schedule",
            first: schedule("0 1 * * *"),
            second: schedule("0 2 * * *"),
            delete: CatalogEntry::DeleteSchedule {
                database_id: DatabaseId::new(3),
                tenant_id: 7,
                name: "x".into(),
            },
        },
        ClocklessRow {
            kind: "alert rule",
            first: alert_rule(1.0),
            second: alert_rule(2.0),
            delete: CatalogEntry::DeleteAlertRule {
                database_id: 3,
                tenant_id: 7,
                name: "x".into(),
            },
        },
    ]
}

/// The put and the delete of one streaming view, which no key names.
pub(crate) fn streaming_view() -> [CatalogEntry; 2] {
    [
        CatalogEntry::PutStreamingMaterializedView(Box::new(StreamingMvDef {
            database_id: DatabaseId::new(3),
            tenant_id: 7,
            name: "x".into(),
            source_stream: "s".into(),
            group_by_columns: Vec::new(),
            aggregates: Vec::new(),
            filter_expr: None,
            owner: "alice".into(),
            created_at: 100,
        })),
        CatalogEntry::DeleteStreamingMaterializedView {
            database_id: 3,
            tenant_id: 7,
            name: "x".into(),
        },
    ]
}

pub(crate) fn empty_catalog() -> (SystemCatalog, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("create test directory");
    let catalog = SystemCatalog::open(&dir.path().join("system.redb")).expect("open catalog");
    (catalog, dir)
}

/// Write `entry` to the catalog the way the applier does.
pub(crate) fn store(entry: &CatalogEntry, catalog: &SystemCatalog) {
    apply_to(entry, catalog).expect("apply entry");
}
