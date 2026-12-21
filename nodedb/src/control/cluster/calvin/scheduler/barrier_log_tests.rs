use nodedb_types::QualifiedCollection;

use super::*;

fn read(passive_vshard: u32, value: i64) -> BarrierEvent {
    BarrierEvent::Read {
        passive_vshard,
        values: vec![(
            PassiveReadKeyId::surrogate(
                QualifiedCollection::from_stored(
                    nodedb_types::DatabaseId::DEFAULT,
                    format!("c{passive_vshard}"),
                )
                .expect("bare name"),
                1,
            ),
            Value::Integer(value),
        )],
    }
}

fn passive(vshards: &[u32]) -> BTreeSet<u32> {
    vshards.iter().copied().collect()
}

/// Every result before the timeout completes the barrier: the timeout
/// that follows changes nothing.
#[test]
fn results_before_the_timeout_complete_the_barrier() {
    let mut log = BarrierLog::default();
    log.note(read(1, 10));
    log.note(read(2, 20));
    log.note(BarrierEvent::Timeout);
    assert_eq!(log.outcome(&passive(&[1, 2])), BarrierOutcome::Complete);
    assert_eq!(log.injected_reads().len(), 2);
}

/// A result above the timeout does not count, so the barrier times out.
#[test]
fn a_result_after_the_timeout_does_not_count() {
    let mut log = BarrierLog::default();
    log.note(read(1, 10));
    log.note(BarrierEvent::Timeout);
    log.note(read(2, 20));
    assert_eq!(log.outcome(&passive(&[1, 2])), BarrierOutcome::TimedOut);
    assert_eq!(log.missing(&passive(&[1, 2])), vec![2]);
}

/// A refused read before the timeout refuses the barrier at once, and
/// a later result of the same vShard does not replace it. A refusal
/// after the timeout does not count.
#[test]
fn a_refused_read_refuses_the_barrier_once() {
    let refused = |passive_vshard| BarrierEvent::ReadRefused { passive_vshard };
    let mut log = BarrierLog::default();
    log.note(read(1, 10));
    log.note(refused(2));
    assert!(!log.accepts(&read(2, 20)));
    log.note(read(2, 20));
    assert_eq!(log.outcome(&passive(&[1, 2])), BarrierOutcome::Refused);
    assert!(log.missing(&passive(&[1, 2])).is_empty());
    assert_eq!(log.event_count(), 2);
    let bytes = log.to_bytes().expect("encode");
    assert_eq!(BarrierLog::from_bytes(&bytes).expect("decode"), log);

    let mut late = BarrierLog::default();
    late.note(BarrierEvent::Timeout);
    late.note(refused(2));
    assert_eq!(late.outcome(&passive(&[2])), BarrierOutcome::TimedOut);
}

/// A barrier missing a result with no timeout waits.
#[test]
fn a_missing_result_waits() {
    let mut log = BarrierLog::default();
    log.note(read(1, 10));
    assert_eq!(log.outcome(&passive(&[1, 2])), BarrierOutcome::Waiting);
}

/// The first copy of a passive vShard's result counts. A re-proposed
/// copy does not replace it.
#[test]
fn the_first_copy_of_a_result_counts() {
    let mut log = BarrierLog::default();
    log.note(read(1, 10));
    assert!(!log.accepts(&read(1, 99)));
    log.note(read(1, 99));
    let values: Vec<Value> = log.injected_reads().into_values().collect();
    assert_eq!(values, vec![Value::Integer(10)]);
}

/// Two logs folded one after the other give the outcome one log of
/// every event gives.
#[test]
fn extending_with_later_events_keeps_log_order() {
    let mut earlier = BarrierLog::default();
    earlier.note(read(1, 10));
    let mut later = BarrierLog::default();
    later.note(BarrierEvent::Timeout);
    later.note(read(2, 20));
    earlier.extend(later);
    assert_eq!(earlier.outcome(&passive(&[1, 2])), BarrierOutcome::TimedOut);

    let mut timed_out = BarrierLog::default();
    timed_out.note(BarrierEvent::Timeout);
    let mut late_reads = BarrierLog::default();
    late_reads.note(read(1, 10));
    timed_out.extend(late_reads);
    assert_eq!(timed_out.outcome(&passive(&[1])), BarrierOutcome::TimedOut);
}

fn sequences(source_vshard: u32, plan_index: u32, value: i64) -> BarrierEvent {
    BarrierEvent::Sequences {
        source_vshard,
        plans: vec![PlanSequenceEffects {
            plan_index,
            effects: vec![FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value,
            }],
            refused: false,
        }],
    }
}

/// The first changes of a `(plan, vShard)` count. A later copy does
/// not replace them, and none counts after the timeout.
#[test]
fn the_first_sequence_changes_of_a_plan_count_before_the_timeout() {
    let mut log = BarrierLog::default();
    log.note(sequences(3, 0, 7));
    assert!(!log.accepts(&sequences(3, 0, 9)));
    log.note(sequences(3, 0, 9));
    assert!(log.accepts(&sequences(4, 0, 9)), "another source vShard");
    assert_eq!(
        log.sequence_effects(0, 3),
        Some(
            [FrozenSequenceEffect::Nextval {
                name: "s".into(),
                value: 7,
            }]
            .as_slice()
        )
    );
    log.note(BarrierEvent::Timeout);
    log.note(sequences(3, 1, 8));
    assert!(log.timed_out());
    assert_eq!(log.sequence_effects(1, 3), None);
    assert_eq!(log.event_count(), 2);
}

/// A plan's refusal counts like its changes: the first of the two
/// stays, and the log stores it.
#[test]
fn a_refusal_counts_once_and_round_trips() {
    let refusal = BarrierEvent::Sequences {
        source_vshard: 3,
        plans: vec![PlanSequenceEffects {
            plan_index: 0,
            effects: Vec::new(),
            refused: true,
        }],
    };
    let mut log = BarrierLog::default();
    log.note(refusal.clone());
    assert!(!log.accepts(&refusal));
    assert!(!log.accepts(&sequences(3, 0, 7)), "the refusal came first");
    assert!(log.sequence_refused(0, 3));
    assert_eq!(log.sequence_effects(0, 3), None);
    let bytes = log.to_bytes().expect("encode");
    assert_eq!(BarrierLog::from_bytes(&bytes).expect("decode"), log);
}

/// A stored log decodes to the log it was encoded from.
#[test]
fn a_stored_log_round_trips() {
    let mut log = BarrierLog::default();
    log.note(read(2, 20));
    log.note(sequences(5, 1, 3));
    log.note(read(1, 10));
    log.note(BarrierEvent::Timeout);
    let bytes = log.to_bytes().expect("encode");
    assert_eq!(BarrierLog::from_bytes(&bytes).expect("decode"), log);
}

/// The event count is what the log holds: counted results and a timeout.
#[test]
fn event_count_counts_held_events() {
    let mut log = BarrierLog::default();
    assert_eq!(log.event_count(), 0);
    log.note(read(1, 10));
    log.note(read(1, 11));
    assert_eq!(log.event_count(), 1);
    log.note(BarrierEvent::Timeout);
    assert_eq!(log.event_count(), 2);
}
