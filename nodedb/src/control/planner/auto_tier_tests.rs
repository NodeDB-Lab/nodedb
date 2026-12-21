use super::*;
use crate::engine::timeseries::retention_policy::types::TierDef;

fn make_policy() -> RetentionPolicyDef {
    RetentionPolicyDef {
        database_id: 0,
        tenant_id: 1,
        name: "sensor_policy".into(),
        collection: "sensor_data".into(),
        tiers: vec![
            TierDef {
                tier_index: 0,
                resolution_ms: 0,
                aggregates: Vec::new(),
                retain_ms: 604_800_000, // 7 days
                archive: None,
            },
            TierDef {
                tier_index: 1,
                resolution_ms: 60_000, // 1 minute
                aggregates: Vec::new(),
                retain_ms: 7_776_000_000, // 90 days
                archive: None,
            },
            TierDef {
                tier_index: 2,
                resolution_ms: 3_600_000, // 1 hour
                aggregates: Vec::new(),
                retain_ms: 63_072_000_000, // 2 years
                archive: None,
            },
        ],
        auto_tier: true,
        enabled: true,
        eval_interval_ms: 3_600_000,
        owner: "admin".into(),
        created_at: 0,
    }
}

#[test]
fn plan_names_each_tier_aggregate() {
    let plan = tiering_plan(&make_policy());
    assert_eq!(plan.raw_retain_ms, 604_800_000);
    assert_eq!(plan.tiers.len(), 2);
    assert_eq!(plan.tiers[0].aggregate, "_policy_sensor_policy_tier1");
    assert_eq!(plan.tiers[1].resolution_ms, 3_600_000);
}

#[test]
fn range_spanning_raw_and_tier1_gives_two_segments() {
    let plan = tiering_plan(&make_policy());
    let now = 100_000_000_000i64;
    let segments = plan
        .segments((now - 30 * 86_400_000, now), now)
        .expect("split");
    assert_eq!(segments.len(), 2);
    assert_eq!(segments[0].source, TierSource::Raw);
    assert_eq!(segments[1].source, TierSource::Tier(0));
}

#[test]
fn old_range_reads_the_coarsest_tier_only() {
    let plan = tiering_plan(&make_policy());
    let now = 100_000_000_000i64;
    let segments = plan
        .segments((now - 365 * 86_400_000, now - 180 * 86_400_000), now)
        .expect("split");
    assert_eq!(segments.len(), 1);
    assert_eq!(segments[0].source, TierSource::Tier(1));
}

#[test]
fn explain_lists_segments_oldest_first() {
    let text = explain_tier_selection(&make_policy(), (0, i64::MAX)).expect("explain");
    let lines: Vec<&str> = text.lines().collect();
    assert!(lines[0].starts_with("AUTO_TIER plan for 'sensor_data'"));
    assert!(lines.last().is_some_and(|l| l.contains("RAW")));
}
