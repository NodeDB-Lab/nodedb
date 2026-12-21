use super::super::undo::SpillableUndo;
use super::*;
use crate::data::executor::handlers::spill::tiered::SpillSpace;
use crate::wal::redo::replay_arm::RedoArm;

fn stats(label: &str) -> UndoEntry {
    UndoEntry::StatsRestore {
        key: label.to_string(),
        prior: None,
    }
}

fn at(arm: RedoArm, batch: u32) -> BatchAt {
    BatchAt { arm, batch }
}

/// Each drain hands over one batch, newest first, and stops at the
/// first entry of the batch before it, which the next drain hands over
/// first.
#[test]
fn a_drain_stops_at_each_batch_boundary() {
    let dir = tempfile::tempdir().expect("tempdir");
    let mut space = SpillSpace::new(dir.path().join("undo"), "test", 0);
    let mut undo = SpillableUndo::default();
    for batch in [0u32, 2, 3] {
        undo.enter(at(RedoArm::Document, batch));
        undo.record([stats(&format!("{batch}-a")), stats(&format!("{batch}-b"))]);
        if batch == 2 {
            undo.spill(&mut space).expect("spill");
        }
    }
    let mut drain = undo.into_drain();
    let mut batches = Vec::new();
    loop {
        let mut entries = Vec::new();
        let drained = drain
            .drain_batch(|index, at, _| {
                entries.push((index, at.batch));
                Ok(())
            })
            .unwrap_or_else(|_| panic!("drain"));
        batches.push(entries);
        match drained {
            BatchDrained::Boundary { kept } => {
                let reversed = batches
                    .last()
                    .and_then(|entries| entries.last())
                    .map(|(_, batch)| *batch);
                assert!(reversed.is_some_and(|reversed| kept.batch < reversed));
            }
            BatchDrained::Empty => break,
        }
    }
    assert_eq!(
        batches,
        vec![
            vec![(5, 3), (4, 3)],
            vec![(3, 2), (2, 2)],
            vec![(1, 0), (0, 0)],
        ]
    );
    assert_eq!(drain.held_bytes(), 0, "an empty drain holds no RAM");
}
