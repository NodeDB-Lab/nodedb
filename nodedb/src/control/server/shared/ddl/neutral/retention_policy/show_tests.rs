use super::*;

#[test]
fn format_duration() {
    assert_eq!(format_duration_ms(60_000), "1m");
    assert_eq!(format_duration_ms(3_600_000), "1h");
    assert_eq!(format_duration_ms(86_400_000), "1d");
    assert_eq!(format_duration_ms(604_800_000), "7d");
    assert_eq!(format_duration_ms(31_536_000_000), "1y");
    assert_eq!(format_duration_ms(1_500), "1500ms");
    assert_eq!(format_duration_ms(5_000), "5s");
}

#[test]
fn format_tiers_display() {
    use crate::engine::timeseries::retention_policy::types::{ArchiveTarget, TierDef};

    let tiers = vec![
        TierDef {
            tier_index: 0,
            resolution_ms: 0,
            aggregates: Vec::new(),
            retain_ms: 604_800_000,
            archive: None,
        },
        TierDef {
            tier_index: 1,
            resolution_ms: 60_000,
            aggregates: Vec::new(),
            retain_ms: 7_776_000_000,
            archive: None,
        },
        TierDef {
            tier_index: 2,
            resolution_ms: 3_600_000,
            aggregates: Vec::new(),
            retain_ms: 63_072_000_000,
            archive: Some(ArchiveTarget::S3 {
                url: "s3://bucket/data/".into(),
            }),
        },
    ];
    let desc = format_tiers(&tiers);
    assert_eq!(desc, "RAW (7d) → 1m (90d) → 1h (2y) → s3://bucket/data/");
}
