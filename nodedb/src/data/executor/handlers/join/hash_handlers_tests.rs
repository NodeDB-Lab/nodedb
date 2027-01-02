// SPDX-License-Identifier: BUSL-1.1

use crate::data::executor::handlers::scan_budget::{budget_exceeded, scan_bytes_exceeded};

#[test]
fn build_side_budget_guard_helper_enforces_limit() {
    let over_budget: Vec<(String, Vec<u8>)> = vec![
        ("id1".to_string(), vec![0u8; 600]),
        ("id2".to_string(), vec![0u8; 600]),
    ];
    assert!(scan_bytes_exceeded(&over_budget, 1024));

    let within_budget: Vec<(String, Vec<u8>)> = vec![
        ("id1".to_string(), vec![0u8; 100]),
        ("id2".to_string(), vec![0u8; 100]),
    ];
    assert!(!scan_bytes_exceeded(&within_budget, 1024));
}

#[test]
fn build_side_budget_zero_is_unlimited() {
    let huge: Vec<(String, Vec<u8>)> = vec![("id".to_string(), vec![0u8; 1_000_000])];
    assert!(!scan_bytes_exceeded(&huge, 0));
    assert!(!budget_exceeded(usize::MAX, 0));
}

#[test]
fn build_side_budget_exactly_at_limit_is_allowed() {
    let at_limit: Vec<(String, Vec<u8>)> = vec![("x".to_string(), vec![0u8; 1023])];
    assert!(!scan_bytes_exceeded(&at_limit, 1024));
}

/// A KV side is read whole: the prefiltered side read is a document scan,
/// which holds none of the rows a KV bitmap names.
#[test]
fn a_join_side_takes_no_bitmap_from_a_kv_sub_plan() {
    let sub_plan =
        crate::bridge::envelope::PhysicalPlan::Kv(nodedb_physical::physical_plan::KvOp::Scan {
            collection: nodedb_types::QualifiedCollection::new(
                crate::types::DatabaseId::DEFAULT,
                "kv",
            ),
            cursor: Vec::new(),
            count: usize::MAX,
            filters: Vec::new(),
            rls_filters: Vec::new(),
            projection: Vec::new(),
            computed_columns: Vec::new(),
            match_pattern: None,
            sort_keys: Vec::new(),
            surrogate_ceiling: None,
            system_time: nodedb_types::SystemTimeScope::Current,
            sync_envelopes: false,
            include_cursor: false,
        });
    assert!(!super::join_side_takes_bitmap(&sub_plan));
}
