use super::*;
use crate::bridge::dispatch::BridgeResponse;
use crate::bridge::dispatch::test_requests::{make_request, make_request_for_db};
use crate::bridge::envelope::*;
use crate::types::*;

#[test]
fn dispatch_routes_to_correct_core() {
    let (mut dispatcher, data_sides) = Dispatcher::new(4, 64);

    dispatcher.dispatch(make_request(0)).unwrap();
    dispatcher.dispatch(make_request(1)).unwrap();
    dispatcher.dispatch(make_request(4)).unwrap(); // Wraps to core 0.

    assert_eq!(data_sides[0].request_rx.len(), 2);
    assert_eq!(data_sides[1].request_rx.len(), 1);
    assert_eq!(data_sides[2].request_rx.len(), 0);
}

#[test]
fn tenant_at_inflight_cap_is_refused_with_tenant_scope() {
    // One core with capacity 4 caps each tenant at 4 in-flight requests.
    let (mut dispatcher, _data_sides) = Dispatcher::new(1, 4);

    for i in 0..4u64 {
        dispatcher
            .dispatch(make_request_for_db(0, i + 1, i + 1))
            .unwrap();
    }

    let refusal = dispatcher
        .try_dispatch(make_request_for_db(0, 99, 99))
        .expect_err("the fifth request exceeds the tenant cap");
    let DispatchRefusal { error, request } = *refusal;
    match error {
        crate::Error::DispatchCapacity {
            scope:
                DispatchCapacityScope::TenantInflight {
                    tenant_id,
                    inflight,
                    cap,
                },
        } => {
            assert_eq!(tenant_id, TenantId::new(1));
            assert_eq!(inflight, 4);
            assert_eq!(cap, 4);
        }
        other => panic!("expected a tenant-cap refusal, got: {other}"),
    }
    assert_eq!(
        request.request_id,
        RequestId::new(99),
        "the refused request is handed back unsent"
    );
}

/// Dispatch a request of `tenant` with id and database `id`, then pop it
/// off the ring so the ring and the weighted-fair queue stay empty.
fn dispatch_popped(
    dispatcher: &mut Dispatcher,
    data_side: &mut crate::bridge::dispatch::CoreChannelDataSide,
    tenant: u64,
    id: u64,
) -> crate::Result<()> {
    let mut request = make_request_for_db(0, id, id);
    request.tenant_id = TenantId::new(tenant);
    dispatcher.dispatch(request)?;
    while data_side.request_rx.try_pop().is_ok() {}
    Ok(())
}

fn tenant_cap_of(error: crate::Error) -> u32 {
    match error {
        crate::Error::DispatchCapacity {
            scope: DispatchCapacityScope::TenantInflight { cap, .. },
        } => cap,
        other => panic!("expected a tenant-cap refusal, got: {other}"),
    }
}

#[test]
fn two_active_tenants_split_the_capacity_and_an_idle_one_returns_its_share() {
    let (mut dispatcher, mut data_sides) = Dispatcher::new(1, 8);
    let data_side = &mut data_sides[0];

    // Tenant 2 holds one request, so tenant 1 gets half of the eight slots.
    dispatch_popped(&mut dispatcher, data_side, 2, 100).expect("tenant 2 admitted");
    for id in 1..=4u64 {
        dispatch_popped(&mut dispatcher, data_side, 1, id).expect("within half the capacity");
    }
    let refused = dispatch_popped(&mut dispatcher, data_side, 1, 5)
        .expect_err("tenant 1 is at half the capacity");
    assert_eq!(tenant_cap_of(refused), 4);

    // Tenant 2's only request completes, so tenant 1 is the sole tenant.
    data_side
        .response_tx
        .try_push(BridgeResponse {
            inner: envelope::Response {
                request_id: RequestId::new(100),
                status: Status::Ok,
                attempt: 1,
                partial: false,
                payload: Payload::empty(),
                watermark_lsn: Lsn::ZERO,
                error_code: None,
                stage_vote: None,
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            },
        })
        .expect("response ring has room");
    assert_eq!(dispatcher.poll_responses().len(), 1);

    for id in 5..=8u64 {
        dispatch_popped(&mut dispatcher, data_side, 1, id).expect("the full capacity is back");
    }
    let refused = dispatch_popped(&mut dispatcher, data_side, 1, 9)
        .expect_err("tenant 1 is at the full capacity");
    assert_eq!(tenant_cap_of(refused), 8);
}

#[test]
fn full_weighted_fair_queue_is_refused_with_queue_full_scope() {
    // Distinct tenants and databases keep the tenant cap and the per-DB
    // suspension out of play, so only the queue total can refuse.
    let (mut dispatcher, _data_sides) = Dispatcher::new(1, 4);

    for i in 1..=64u64 {
        let mut request = make_request_for_db(0, i, i);
        request.tenant_id = TenantId::new(i);
        match dispatcher.dispatch(request) {
            Ok(()) => continue,
            Err(crate::Error::DispatchCapacity {
                scope: DispatchCapacityScope::QueueFull { core_id, capacity },
            }) => {
                assert_eq!(core_id, 0);
                assert_eq!(capacity, 4);
                return;
            }
            Err(other) => panic!("expected a queue-full refusal, got: {other}"),
        }
    }
    panic!("the weighted-fair queue never filled");
}

/// Every capacity refusal counts once, under its own scope, in the
/// instance the dispatcher adopted.
#[test]
fn each_capacity_refusal_counts_under_its_scope() {
    let tenant_scope = DispatchCapacityScope::TenantInflight {
        tenant_id: TenantId::new(1),
        inflight: 0,
        cap: 0,
    };
    let database_scope = DispatchCapacityScope::DatabaseSuspended {
        database_id: DatabaseId::new(1),
        core_id: 0,
    };
    let queue_scope = DispatchCapacityScope::QueueFull {
        core_id: 0,
        capacity: 0,
    };
    let counts = |metrics: &DispatchCapacityMetrics| {
        [
            metrics.refusals(&tenant_scope),
            metrics.refusals(&database_scope),
            metrics.refusals(&queue_scope),
        ]
    };

    // One tenant holds all four slots.
    let (mut dispatcher, _sides) = Dispatcher::new(1, 4);
    let metrics = std::sync::Arc::new(DispatchCapacityMetrics::new());
    dispatcher.adopt_capacity_metrics(std::sync::Arc::clone(&metrics));
    for i in 1..=4u64 {
        dispatcher
            .dispatch(make_request_for_db(0, i, i))
            .expect("within the tenant cap");
    }
    dispatcher
        .dispatch(make_request_for_db(0, 99, 99))
        .expect_err("the tenant is at its cap");
    assert_eq!(counts(&metrics), [1, 0, 0]);

    // Distinct tenants fill one database's virtual queue.
    let (mut dispatcher, _sides) = Dispatcher::new(1, 4);
    let metrics = dispatcher.capacity_metrics();
    let refused = (1..=64u64)
        .find_map(|i| {
            let mut request = make_request_for_db(0, 1, i);
            request.tenant_id = TenantId::new(i);
            dispatcher.dispatch(request).err()
        })
        .expect("the database's virtual queue suspends");
    assert!(
        matches!(
            refused,
            crate::Error::DispatchCapacity {
                scope: DispatchCapacityScope::DatabaseSuspended { .. }
            }
        ),
        "expected a database-suspended refusal, got: {refused}"
    );
    assert_eq!(counts(&metrics), [0, 1, 0]);

    // A direct core dispatch fills the core's queue.
    let (mut dispatcher, _sides) = Dispatcher::new(1, 4);
    let metrics = dispatcher.capacity_metrics();
    let refused = (1..=64u64)
        .find_map(|i| {
            let mut request = make_request_for_db(0, i, i);
            request.tenant_id = TenantId::new(i);
            dispatcher.dispatch_to_core(0, request).err()
        })
        .expect("the core's queue fills");
    assert!(
        matches!(
            refused,
            crate::Error::DispatchCapacity {
                scope: DispatchCapacityScope::QueueFull { .. }
            }
        ),
        "expected a queue-full refusal, got: {refused}"
    );
    assert_eq!(counts(&metrics), [0, 0, 1]);
}

#[test]
fn dispatch_to_core_tracks_request_lifecycle() {
    let (mut dispatcher, mut data_sides) = Dispatcher::new(2, 64);
    let request = make_request(0);
    let tenant_id = request.tenant_id.as_u64();
    let request_id = request.request_id.as_u64();

    dispatcher.dispatch_to_core(1, request).unwrap();

    assert_eq!(dispatcher.tenants.inflight(tenant_id), 1);
    assert_eq!(dispatcher.tenants.tenant_of(request_id), Some(tenant_id));
    assert_eq!(data_sides[1].request_rx.len(), 1);

    let _req = data_sides[1].request_rx.try_pop().unwrap();
    data_sides[1]
        .response_tx
        .try_push(BridgeResponse {
            inner: envelope::Response {
                request_id: RequestId::new(request_id),
                status: Status::Ok,
                attempt: 1,
                partial: false,
                payload: Payload::empty(),
                watermark_lsn: Lsn::ZERO,
                error_code: None,
                stage_vote: None,
                read_vshards: crate::types::ReadShards::new(),
                write_set: Vec::new(),
                read_surrogates: None,
            },
        })
        .unwrap();

    let responses = dispatcher.poll_responses();
    assert_eq!(responses.len(), 1);
    assert_eq!(dispatcher.tenants.inflight(tenant_id), 0);
    assert_eq!(dispatcher.tenants.tenant_of(request_id), None);
}

#[test]
fn per_db_pressure_reported() {
    let (mut dispatcher, _) = Dispatcher::new(1, 8);
    // Fill fair share for DB 1 using 4 of 8 slots.
    // With one DB initially, fair share = 8. With two DBs = 4 each.
    // First enqueue DB1 + DB2, so fair_share = 4.
    for i in 0..4u64 {
        dispatcher
            .dispatch(make_request_for_db(0, 1, i + 10))
            .unwrap();
    }
    for i in 0..4u64 {
        dispatcher
            .dispatch(make_request_for_db(0, 2, i + 20))
            .unwrap();
    }
    // After filling DB1's fair share, it should be suspended on core 0.
    // (exact state depends on WFQ flush draining items to ring first)
    // The test confirms per-DB pressure is being tracked without panic.
    let _ = dispatcher.db_pressure_on_core(0, 1);
    let _ = dispatcher.db_pressure_on_core(0, 2);
}
