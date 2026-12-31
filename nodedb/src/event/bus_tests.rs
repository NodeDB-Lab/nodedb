use super::*;
use crate::event::types::{EventSource, RowId, WriteOp};
use crate::types::{DatabaseId, Lsn, TenantId, VShardId};
use std::sync::Arc;

fn make_event(seq: u64) -> WriteEvent {
    WriteEvent {
        sequence: seq,
        collection: Arc::from("test"),
        op: WriteOp::Insert,
        row_id: RowId::row(nodedb_types::RowIdentity::from_user_key("row-1")),
        lsn: Lsn::new(seq),
        record: None,
        database_id: DatabaseId::new(7),
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        source: EventSource::User,
        new_value: Some(Arc::from(b"data".as_slice())),
        old_value: None,
        system_time_ms: None,
        valid_time_ms: None,
        valid_interval: None,
        user_id: None,
        statement_digest: None,
        commit_hlc: Some(crate::event::test_utils::test_commit_hlc()),
        image_fault: None,
        crdt_bytes: Vec::new(),
    }
}

#[test]
fn single_core_roundtrip() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(1, 16);
    let producer = &mut producers[0];
    let consumer = &mut consumers[0];

    assert!(producer.emit(make_event(1)));
    assert!(producer.emit(make_event(2)));

    let e1 = consumer.try_recv().expect("should have event");
    assert_eq!(e1.sequence, 1);

    let e2 = consumer.try_recv().expect("should have event");
    assert_eq!(e2.sequence, 2);

    assert!(consumer.try_recv().is_none());
}

#[test]
fn multi_core_isolation() {
    let (mut producers, mut consumers) = create_event_bus_with_capacity(4, 16);

    // Each core emits to its own buffer.
    for (i, p) in producers.iter_mut().enumerate() {
        assert!(p.emit(make_event(i as u64)));
    }

    // Each consumer sees only its core's event.
    for (i, c) in consumers.iter_mut().enumerate() {
        let event = c.try_recv().expect("should have event");
        assert_eq!(event.sequence, i as u64);
        assert!(c.try_recv().is_none());
    }
}

#[test]
fn full_buffer_drops_event() {
    // Capacity 4 → rounded to 4 (already power of two).
    let (mut producers, _consumers) = create_event_bus_with_capacity(1, 4);
    let producer = &mut producers[0];

    // Fill the buffer.
    for i in 0..4 {
        assert!(producer.emit(make_event(i)));
    }

    // Next emit should fail (buffer full).
    assert!(!producer.emit(make_event(99)));
}

/// A dropped event still counts as emitted, so a barrier waits for it.
#[test]
fn a_dropped_event_counts_as_emitted() {
    let (mut producers, consumers) = create_event_bus_with_capacity(1, 4);
    let producer = &mut producers[0];
    for i in 1..=4 {
        assert!(producer.emit(make_event(i)));
    }
    assert!(!producer.emit(make_event(5)));
    assert_eq!(consumers[0].progress().emitted(), 5);
}

#[test]
fn core_id_propagated() {
    let (producers, consumers) = create_event_bus(2);
    assert_eq!(producers[0].core_id(), 0);
    assert_eq!(producers[1].core_id(), 1);
    assert_eq!(consumers[0].core_id(), 0);
    assert_eq!(consumers[1].core_id(), 1);
}

// ─────────────────────────────────────────────────────────────────────
// Consumer-disconnect classification.
//
// When the consumer half is dropped (e.g. the EventPlane handle that
// owns the consumer tasks is itself dropped), the producer must
// distinguish the resulting failure from a "buffer full" failure.
// Conflating the two — by way of an `Err(_)` catch-all on `try_push` —
// surfaces as a misleading "event bus full, utilization=0" warning at
// boot and silently loses every subsequent emit on that core. The
// post-fix code latches a single clear "consumer disconnected" warning
// and exposes the latched state for runtime inspection.
// ─────────────────────────────────────────────────────────────────────

#[test]
fn emit_after_consumer_drop_is_classified_as_disconnect_not_full() {
    let (mut producers, consumers) = create_event_bus_with_capacity(1, 16);
    let producer = &mut producers[0];

    // Sanity check: a fresh bus is not in disconnected state.
    assert!(
        !producer.is_consumer_disconnected(),
        "fresh producer must not report disconnect before consumer drop"
    );

    // Simulate the lifecycle bug: the EventPlane handle (which owns
    // the consumer side) is dropped while producers are still live.
    drop(consumers);

    // The first emit detects the disconnect.
    assert!(
        !producer.emit(make_event(1)),
        "emit must report failure when consumer is gone"
    );
    assert!(
        producer.is_consumer_disconnected(),
        "producer must classify a dropped-consumer failure as disconnect, \
         not as a generic push failure or a full buffer"
    );

    // Regression guard against the specific failure mode: utilization
    // must read 0 (the buffer is empty — the consumer was never there
    // to drain it). A non-zero utilization paired with a failing emit
    // would mean the producer is misclassifying disconnect as Full.
    assert_eq!(
        producer.utilization(),
        0,
        "utilization must be 0 after consumer drop; a non-zero reading \
         means the producer is mistaking disconnect for buffer-full"
    );
}

#[test]
fn emit_after_consumer_drop_continues_to_fail_silently() {
    // Once the consumer is gone, every subsequent emit on that core
    // must return false. The producer must not silently start
    // succeeding (e.g. by re-creating an internal queue) — recovery
    // requires a full restart and WAL replay on the Event Plane side.
    let (mut producers, consumers) = create_event_bus_with_capacity(1, 16);
    let producer = &mut producers[0];
    drop(consumers);

    for seq in 1..=10 {
        assert!(
            !producer.emit(make_event(seq)),
            "emit #{seq} after consumer drop must fail"
        );
    }
    assert!(producer.is_consumer_disconnected());
}

#[test]
fn full_buffer_does_not_set_disconnected_flag() {
    // Regression guard against the inverse misclassification: a
    // legitimately-full buffer (consumer is alive but slow) must NOT
    // be reported as a consumer disconnect. Conflating the two would
    // make every backpressure event look like a fatal lifecycle bug
    // and trigger the latched "disconnected" log + metric.
    let (mut producers, _consumers) = create_event_bus_with_capacity(1, 4);
    let producer = &mut producers[0];

    // Fill the buffer (consumer is held by `_consumers` and never drains).
    for i in 0..4 {
        assert!(producer.emit(make_event(i)));
    }
    // Next push fails because buffer is full, not because consumer is gone.
    assert!(!producer.emit(make_event(99)));
    assert!(
        !producer.is_consumer_disconnected(),
        "a full buffer must not be classified as a consumer disconnect; \
         the consumer half is alive and will eventually drain"
    );
}

#[test]
fn consumer_drop_is_isolated_to_its_own_core() {
    // The bus is per-core. Dropping one core's consumer must not
    // affect any other core's producer. This protects against a
    // refactor that shares disconnect state across cores (e.g. via a
    // single global `AtomicBool`), which would surface as one slow
    // consumer poisoning every core's bus.
    let (mut producers, mut consumers) = create_event_bus_with_capacity(3, 16);

    // Drop only core 0's consumer. Cores 1 and 2 stay alive.
    let core0_consumer = consumers.remove(0);
    drop(core0_consumer);

    // Core 0 producer detects disconnect.
    assert!(!producers[0].emit(make_event(1)));
    assert!(producers[0].is_consumer_disconnected());

    // Core 1 and core 2 producers continue to operate normally.
    assert!(producers[1].emit(make_event(1)));
    assert!(!producers[1].is_consumer_disconnected());
    assert!(producers[2].emit(make_event(1)));
    assert!(!producers[2].is_consumer_disconnected());

    // Verify the events landed in the correct (still-alive) consumers.
    // (consumers[0] in the original index 1 is now consumers[0] after remove.)
    assert_eq!(
        consumers[0]
            .try_recv()
            .expect("core 1 should have event")
            .sequence,
        1
    );
    assert_eq!(
        consumers[1]
            .try_recv()
            .expect("core 2 should have event")
            .sequence,
        1
    );
}
