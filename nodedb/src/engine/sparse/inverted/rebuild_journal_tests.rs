use super::*;

fn journal(max_docs: usize) -> FtsJournal {
    FtsJournal {
        token: 1,
        database_id: 0,
        tid: 1,
        collection: "docs".to_string(),
        bounds: FtsRebuildBounds {
            max_docs,
            max_rounds: 1,
        },
        touched: RoaringBitmap::new(),
        state: JournalState::Recording,
        purged_below: None,
        rounds: 0,
        pinned_at: Instant::now(),
    }
}

#[test]
fn a_repeat_write_does_not_count_twice() {
    let mut j = journal(2);
    j.note(1);
    j.note(1);
    j.note(2);
    assert_eq!(j.state, JournalState::Recording);
    assert_eq!(j.touched.len(), 2);
}

#[test]
fn a_write_past_the_bound_overflows_and_keeps_the_set() {
    let mut j = journal(2);
    j.note(1);
    j.note(2);
    j.note(3);
    assert_eq!(j.state, JournalState::Overflowed);
    assert_eq!(j.touched.iter().collect::<Vec<_>>(), vec![1, 2, 3]);
}
