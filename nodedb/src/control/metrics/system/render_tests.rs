use std::collections::HashMap;

use super::*;
use crate::storage::quarantine::{CollectionScope, QuarantineCountKey, QuarantineEngine};

#[test]
fn a_collection_name_cannot_break_out_of_its_label() {
    let mut counts = HashMap::new();
    counts.insert(
        QuarantineCountKey {
            engine: QuarantineEngine::Columnar,
            scope: Some(CollectionScope::new(1, 2, "a\"b\\c\nd")),
        },
        1u64,
    );
    let mut out = String::new();
    SystemMetrics::prometheus_segment_quarantine_active(&mut out, &counts);
    assert!(
        out.contains(r#"collection="a\"b\\c\nd""#),
        "the label must be escaped: {out}"
    );
}
