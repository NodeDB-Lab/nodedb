// SPDX-License-Identifier: BUSL-1.1

use super::*;

#[test]
fn an_empty_tag_or_count_payload_adds_no_row() {
    for kind in [
        PlanKind::Execution,
        PlanKind::DmlResult("UPDATE"),
        PlanKind::DmlResultByOp,
    ] {
        assert!(adds_no_row(&[], kind), "{kind:?}");
        assert!(!adds_no_row(b"{\"affected\":1}", kind), "{kind:?}");
    }
}

/// An empty row payload is shaped: a found KV row can hold an empty value,
/// and an empty result keeps its column headers.
#[test]
fn an_empty_row_payload_is_shaped() {
    for kind in [
        PlanKind::SingleDocument,
        PlanKind::MultiRow,
        PlanKind::ReturningRows,
        PlanKind::ArraySlice,
        PlanKind::GraphRag,
    ] {
        assert!(!adds_no_row(&[], kind), "{kind:?}");
    }
}
