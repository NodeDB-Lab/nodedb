use nodedb_physical::physical_plan::{
    ColumnarInsertIntent, ColumnarOp, SpatialOp, TimeseriesOp, UpdateValue,
};

use super::super::plan::test_support::{
    assert_write_refused, inject, inject_without_policy, store_with_read_policy,
    store_with_write_policy,
};
use crate::bridge::envelope::PhysicalPlan;

/// `alice` in the shared fixture has user id 42, so a row carrying
/// `owner_id = "42"` satisfies `owner_id = $auth.id` and any other does not.
fn rows(owner_ids: &[&str]) -> Vec<u8> {
    let rows: Vec<serde_json::Value> = owner_ids
        .iter()
        .map(|owner| serde_json::json!({ "owner_id": owner, "amount": 100 }))
        .collect();
    nodedb_types::json_to_msgpack_or_empty(&serde_json::Value::Array(rows))
}

fn columnar_insert(collection: &str, owner_ids: &[&str]) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        payload: rows(owner_ids),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

fn columnar_update(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Update {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        filters: Vec::new(),
        updates: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        assigns_key: false,
    })
}

fn columnar_truncate(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Columnar(ColumnarOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        restart_identity: false,
        system_from: None,
        erase_history: false,
        provenance: None,
    })
}

fn timeseries_truncate(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Timeseries(TimeseriesOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        restart_identity: false,
    })
}

/// A truncate reads no row, so nothing exists for the write policy to
/// decide against; it is refused like `KvOp::Truncate`.
#[test]
fn columnar_family_truncate_is_refused_under_a_write_policy() {
    let store = store_with_write_policy("docs");
    for mut plan in [columnar_truncate("docs"), timeseries_truncate("docs")] {
        assert_write_refused(inject(&mut plan, &store), "docs");
    }
}

#[test]
fn columnar_family_truncate_without_a_policy_is_untouched() {
    for mut plan in [columnar_truncate("docs"), timeseries_truncate("docs")] {
        let before = plan.clone();
        assert!(inject_without_policy(&mut plan).is_ok());
        assert_eq!(plan, before);
    }
}

fn ingest(collection: &str, format: &str) -> PhysicalPlan {
    PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        payload: Vec::new(),
        format: format.into(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    })
}

/// The compiled write predicate a plan carries into the Data Plane.
fn write_check(plan: &PhysicalPlan) -> &nodedb_types::RlsWriteCheck {
    match plan {
        PhysicalPlan::Columnar(ColumnarOp::Insert {
            rls_write_check, ..
        })
        | PhysicalPlan::Columnar(ColumnarOp::Update {
            rls_write_check, ..
        })
        | PhysicalPlan::Columnar(ColumnarOp::Delete {
            rls_write_check, ..
        })
        | PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
            rls_write_check, ..
        })
        | PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
            rls_write_check, ..
        }) => rls_write_check,
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A plain columnar insert (`Insert`, `Put`, `InsertIfAbsent`,
/// `InsertUnique`) admits conforming incoming rows upfront and ships the
/// compiled write predicate to the Data Plane so the gate also checks any
/// existing row replaced at the key, while rejecting violating rows
/// immediately.
#[test]
fn columnar_insert_carries_the_write_predicate() {
    let store = store_with_write_policy("events");

    for intent in [
        ColumnarInsertIntent::Insert,
        ColumnarInsertIntent::Put,
        ColumnarInsertIntent::InsertIfAbsent,
        ColumnarInsertIntent::InsertUnique,
    ] {
        let mut plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "events",
            ),
            payload: rows(&["42", "42"]),
            format: "msgpack".into(),
            intent,
            on_conflict_updates: Vec::new(),
            surrogates: Vec::new(),
            schema_bytes: Vec::new(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert!(inject(&mut plan, &store).is_ok());
        assert!(
            write_check(&plan).has_predicate(),
            "{intent:?} must carry the write predicate to the Data Plane"
        );

        let mut violating = PhysicalPlan::Columnar(ColumnarOp::Insert {
            collection: nodedb_types::QualifiedCollection::new(
                nodedb_types::DatabaseId::DEFAULT,
                "events",
            ),
            payload: rows(&["42", "99"]),
            format: "msgpack".into(),
            intent,
            on_conflict_updates: Vec::new(),
            surrogates: Vec::new(),
            schema_bytes: Vec::new(),
            provenance: None,
            wal_lsn: None,
            system_from: None,
            restored_versions: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
        });
        assert!(
            matches!(
                inject(&mut violating, &store),
                Err(crate::Error::RejectedAuthz { .. })
            ),
            "{intent:?} with a violating row must fail upfront"
        );
    }
}

/// A payload that is not a decodable row batch fails closed rather than
/// being waved through as "not rows".
#[test]
fn an_undecodable_insert_payload_is_rejected_under_a_write_policy() {
    let store = store_with_write_policy("events");
    let mut plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "events",
        ),
        payload: vec![0xC1],
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Insert,
        on_conflict_updates: Vec::new(),
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// …and with no policy the slot says so, rather than staying un-injected.
#[test]
fn a_plain_insert_without_a_policy_records_that_injection_ran() {
    let mut plan = columnar_insert("events", &["42"]);
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());

    assert_eq!(
        write_check(&before),
        &nodedb_types::RlsWriteCheck::PendingInjection
    );
    assert_eq!(
        write_check(&plan),
        &nodedb_types::RlsWriteCheck::NoPolicyApplies
    );

    let mut normalized = plan.clone();
    super::super::plan::test_support::reset_write_check(&mut normalized);
    assert_eq!(normalized, before, "nothing else may change");
}

/// The merged row an ON CONFLICT DO UPDATE stores exists only in the
/// handler, so the predicate travels with the plan instead of the incoming
/// body being admitted in its place.
#[test]
fn on_conflict_update_carries_the_write_predicate() {
    let store = store_with_write_policy("events");
    let mut plan = PhysicalPlan::Columnar(ColumnarOp::Insert {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "events",
        ),
        payload: rows(&["42"]),
        format: "msgpack".into(),
        intent: ColumnarInsertIntent::Put,
        on_conflict_updates: vec![("amount".into(), UpdateValue::Literal(Vec::new()))],
        surrogates: Vec::new(),
        schema_bytes: Vec::new(),
        provenance: None,
        wal_lsn: None,
        system_from: None,
        restored_versions: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    assert!(
        write_check(&plan).has_predicate(),
        "write policy must reach the Data-Plane gate"
    );
}

/// An update's post-image and a delete's pre-image both exist only inside
/// the handler, so both ship the compiled predicate.
#[test]
fn columnar_update_and_delete_carry_the_write_predicate() {
    let store = store_with_write_policy("events");

    let mut update = columnar_update("events");
    assert!(inject(&mut update, &store).is_ok());
    assert!(write_check(&update).has_predicate());

    let mut delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "events",
        ),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });
    assert!(inject(&mut delete, &store).is_ok());
    assert!(write_check(&delete).has_predicate());
}

/// Not decided here even though the plan carries its rows: the ingest
/// handler retypes values before storing, so the predicate ships and
/// the one post-normalization gate decides the stored rows.
#[test]
fn timeseries_msgpack_ingest_carries_the_write_predicate_rather_than_deciding_here() {
    let store = store_with_write_policy("metrics");
    let mut plan = PhysicalPlan::Timeseries(TimeseriesOp::Ingest {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "metrics",
        ),
        payload: rows(&["99"]),
        format: "msgpack".into(),
        wal_lsn: None,
        surrogates: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(
        inject(&mut plan, &store).is_ok(),
        "the violating row must be left for the Data-Plane gate, not refused here"
    );
    assert!(
        write_check(&plan).has_predicate(),
        "the predicate must reach the gate that sees the stored image"
    );
}

/// Every payload shape carries the predicate to the handler's per-row gate.
#[test]
fn timeseries_ilp_ingest_carries_the_write_predicate() {
    let store = store_with_write_policy("metrics");
    for format in ["ilp", "ilp-msgpack", "json"] {
        let mut plan = ingest("metrics", format);
        assert!(inject(&mut plan, &store).is_ok());
        assert!(
            write_check(&plan).has_predicate(),
            "{format} ingest must carry the predicate to the gate"
        );
    }
}

/// …and runs untouched when no policy applies.
#[test]
fn timeseries_ingest_without_a_policy_records_that_injection_ran() {
    let mut plan = ingest("metrics", "ilp");
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());

    // Stamps `NoPolicyApplies` so the gate can tell the pass ran.
    assert_eq!(
        write_check(&before),
        &nodedb_types::RlsWriteCheck::PendingInjection
    );
    assert_eq!(
        write_check(&plan),
        &nodedb_types::RlsWriteCheck::NoPolicyApplies
    );

    let mut normalized = plan.clone();
    super::super::plan::test_support::reset_write_check(&mut normalized);
    assert_eq!(normalized, before, "nothing else may change");
}

/// A read policy alone must not start rejecting or gating writes, while still
/// populating `rls_filters` on `Update` and `Delete` for `RETURNING`.
#[test]
fn a_read_policy_alone_leaves_the_columnar_write_gate_empty() {
    let store = store_with_read_policy("events");

    let mut insert = columnar_insert("events", &["99"]);
    assert!(inject(&mut insert, &store).is_ok());

    let mut update = columnar_update("events");
    assert!(inject(&mut update, &store).is_ok());
    assert!(!write_check(&update).has_predicate());
    assert!(
        matches!(&update, PhysicalPlan::Columnar(ColumnarOp::Update { rls_filters, .. }) if !rls_filters.is_empty()),
        "read policy must populate rls_filters on ColumnarOp::Update"
    );

    let mut delete = PhysicalPlan::Columnar(ColumnarOp::Delete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "events",
        ),
        filters: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        system_time: nodedb_types::SystemTimeScope::Current,
        returning: None,
        rls_filters: Vec::new(),
        limit: None,
    });
    assert!(inject(&mut delete, &store).is_ok());
    assert!(!write_check(&delete).has_predicate());
    assert!(
        matches!(&delete, PhysicalPlan::Columnar(ColumnarOp::Delete { rls_filters, .. }) if !rls_filters.is_empty()),
        "read policy must populate rls_filters on ColumnarOp::Delete"
    );
}

/// A spatial write carries geometry and a surrogate, not the row body the
/// policy names.
#[test]
fn spatial_delete_is_refused_under_a_write_policy() {
    let store = store_with_write_policy("places");
    let mut plan = PhysicalPlan::Spatial(SpatialOp::Delete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "places",
        ),
        field: "geom".into(),
        surrogate: Some(nodedb_types::Surrogate::new(1)),
        provenance: None,
    });
    assert_write_refused(inject(&mut plan, &store), "places");
}

#[test]
fn sync_resolved_delete_receives_write_predicate_while_internal_delete_stays_untouched() {
    let store = store_with_write_policy("events");
    let mut sync_plan = PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "events",
        ),
        pks: vec![nodedb_types::Value::Integer(1)],
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        provenance: Some(nodedb_types::sync::wire::SyncProvenance {
            producer_id: 7,
            epoch: 1,
            stream_id: 2,
            seq: 1,
        }),
        returning: None,
        rls_filters: Vec::new(),
    });
    inject(&mut sync_plan, &store).expect("sync resolved delete injection");
    assert!(write_check(&sync_plan).has_predicate());

    let mut internal_plan = PhysicalPlan::Columnar(ColumnarOp::ResolvedDelete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "events",
        ),
        pks: vec![nodedb_types::Value::Integer(1)],
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: nodedb_types::RlsWriteCheck::decided_earlier_in_request(),
        provenance: None,
        returning: None,
        rls_filters: Vec::new(),
    });
    let before = internal_plan.clone();
    inject(&mut internal_plan, &store).expect("internal resolved delete untouched");
    assert_eq!(internal_plan, before);
}
