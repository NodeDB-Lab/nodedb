use super::*;
use crate::engine::timeseries::columnar_memtable::{ColumnType, TimeKind};

fn batch(now_ms: i64) -> ResolvedTsBatch {
    ResolvedTsBatch {
        measurement: "metrics".into(),
        columns: vec![("timestamp".into(), ColumnType::Timestamp(TimeKind::Millis))],
        timestamp_idx: 0,
        drift: TsDriftPolicy::Refuse,
        now_ms,
        resolved_bytes: 0,
        emits_events: true,
        rows: Vec::new(),
        rejected: 0,
        first_rejection: None,
        carried_system: false,
    }
}

fn outcome(batch: &ResolvedTsBatch) -> TsInstallOutcome {
    TsInstallOutcome {
        collection: "metrics".into(),
        digest: batch_digest(batch).expect("digest"),
        landed: vec![1],
        images: vec![vec![0x80]],
    }
}

#[test]
fn an_outcome_is_found_by_record_collection_and_batch() {
    let dir = tempfile::tempdir().expect("tempdir");
    let first = batch(1_000);
    let second = batch(2_000);
    write_install_outcome(dir.path(), 7, outcome(&first)).expect("write");
    write_install_outcome(dir.path(), 7, outcome(&second)).expect("write");

    let index = TsOutcomeIndex::load(dir.path()).expect("load");
    let logged = first.clone().with_drift(TsDriftPolicy::ApplyByName);
    assert_eq!(
        index.lookup(7, "metrics", &logged).expect("lookup"),
        Some(outcome(&first)),
        "the drift policy does not change a batch's identity"
    );
    assert!(index.lookup(7, "other", &first).expect("lookup").is_none());
    assert!(
        index
            .lookup(8, "metrics", &first)
            .expect("lookup")
            .is_none()
    );
}

#[test]
fn pruning_removes_outcomes_at_or_below_the_watermark() {
    let dir = tempfile::tempdir().expect("tempdir");
    let held = batch(1_000);
    for lsn in [3, 5, 9] {
        write_install_outcome(dir.path(), lsn, outcome(&held)).expect("write");
    }
    prune_outcomes_through(dir.path(), 5).expect("prune");
    let index = TsOutcomeIndex::load(dir.path()).expect("load");
    assert!(index.lookup(5, "metrics", &held).expect("lookup").is_none());
    assert!(index.lookup(9, "metrics", &held).expect("lookup").is_some());
}

#[test]
fn a_missing_store_holds_no_outcome() {
    let dir = tempfile::tempdir().expect("tempdir");
    let index = TsOutcomeIndex::load(&dir.path().join("absent")).expect("load");
    assert!(
        index
            .lookup(1, "metrics", &batch(0))
            .expect("lookup")
            .is_none()
    );
}
