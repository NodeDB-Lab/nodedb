// SPDX-License-Identifier: BUSL-1.1

use std::sync::Arc;

use nodedb_types::TenantId;

use super::*;
use crate::data::executor::handlers::join::FrameStreamReader;
use crate::data::executor::handlers::spill::{SpillError, SpillQuotaTracker};
use crate::wal::redo::frame::{RedoFrames, decode_frame};

fn op(byte: u8) -> RedoSubRecord {
    RedoSubRecord {
        record_type: 1,
        payload: vec![byte; 100],
    }
}

/// A spill sink writes one file row per part, each within the bound,
/// and the rows join to every record in push order.
#[test]
fn a_spill_sink_writes_bounded_parts_that_join_to_every_record() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("resolve");
    let mut sink = RedoSink::spill(&path, 512, None);
    for byte in 0..50 {
        OpSink::push(&mut sink, op(byte));
    }
    let finished = sink.finish().expect("finish");
    assert_eq!(finished.op_count, 50);
    let SinkOutput::Spill {
        source: PartSource::File(path),
        len,
        parts,
        ..
    } = finished.output
    else {
        panic!("a spill sink of many parts finishes into its file");
    };
    let mut reader = FrameStreamReader::open(&path).expect("open");
    let mut joined = Vec::new();
    let mut rows = 0u64;
    while let Some(part) = reader.next_row().expect("row") {
        assert!(part.len() <= 512);
        joined.extend_from_slice(&part);
        rows += 1;
    }
    assert_eq!(rows, parts);
    assert_eq!(joined.len() as u64, len);
    let decoded: Vec<RedoSubRecord> = RedoFrames::new(&joined)
        .map(|frame| {
            let (tag, body) = frame.expect("frame");
            decode_frame(tag, body).expect("op")
        })
        .collect();
    assert_eq!(decoded, (0..50).map(op).collect::<Vec<_>>());
}

/// A resolve of one part keeps it in memory and creates no file.
#[test]
fn a_one_part_resolve_creates_no_file() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("txn").join("resolve");
    let mut sink = RedoSink::spill(&path, 4096, None);
    OpSink::push(&mut sink, op(1));
    let finished = sink.finish().expect("finish");
    let SinkOutput::Spill {
        source: PartSource::Memory(Some(part)),
        len,
        parts: 1,
        ..
    } = finished.output
    else {
        panic!("a one-part resolve finishes in memory");
    };
    assert_eq!(part.len() as u64, len);
    assert!(!path.parent().expect("dir").exists(), "no spill directory");
}

#[test]
fn sub_record_budget_tracks_spill_bound_within_frame_limit() {
    assert_eq!(RedoSink::memory().sub_record_budget(), None);

    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("resolve");
    let mut sink = RedoSink::spill(&path, 512, None);
    let budget = sink.sub_record_budget().expect("spill sink has budget");
    assert_eq!(budget, 512 - FRAME_OVERHEAD);

    OpSink::push(
        &mut sink,
        RedoSubRecord {
            record_type: u32::MAX,
            payload: vec![0xab; budget],
        },
    );
    let SinkOutput::Spill {
        source: PartSource::Memory(Some(part)),
        parts: 1,
        ..
    } = sink.finish().expect("finish").output
    else {
        panic!("a budget-sized sub-record fits in one part");
    };
    assert!(part.len() <= 512, "framed part was {} bytes", part.len());
}

#[test]
fn array_budget_accounts_for_array_header_growth() {
    let mut budget = MsgpackArrayBudget::new(10, 29);
    for count in 0..15 {
        assert!(budget.fits_next(count, 1));
        budget.add(1);
    }
    // Item 16 grows array header from 1 byte to 3 bytes: 9 + 3 + 15 + 1 = 28 <= 29.
    assert!(budget.fits_next(15, 1));
    assert!(!budget.fits_next(15, 3));
}

#[test]
fn spill_sink_enforces_quota_and_releases_on_drop() {
    let tid = TenantId::new(11);
    let tracker = Arc::new(SpillQuotaTracker::new(1024, None));
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("resolve");
    let mut sink = RedoSink::spill(&path, 512, Some(tracker.lease(tid, true)));
    for byte in 0..40 {
        OpSink::push(&mut sink, op(byte));
    }
    let err = sink.finish().err().expect("exceeds 1024B spill quota");
    assert!(
        matches!(err, crate::Error::ExecutionLimitExceeded { .. }),
        "expected QuotaExceeded, got {err:?}"
    );
    assert_eq!(tracker.active_bytes(tid), 0);
}
