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
