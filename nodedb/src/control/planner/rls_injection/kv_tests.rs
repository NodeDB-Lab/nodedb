use nodedb_physical::physical_plan::KvOp;

use super::super::plan::inject_rls_for_single_plan;
use super::super::plan::test_support::{
    TENANT, assert_refused, assert_write_refused, inject, inject_without_policy, regular_auth,
    store_with_predicate, store_with_read_policy, store_with_write_policy,
};
use crate::bridge::envelope::PhysicalPlan;
use crate::control::security::catalog::{StoredCollection, SystemCatalog};
use crate::control::security::predicate::{CompareOp, PredicateValue, RlsPredicate};
use crate::control::security::rls::PolicyType;

/// `alice` in the shared fixture has user id 42, so a row carrying
/// `owner_id = "42"` satisfies `owner_id = $auth.id` and any other does not.
fn body(owner_id: &str) -> Vec<u8> {
    nodedb_types::json_to_msgpack_or_empty(&serde_json::json!({
        "owner_id": owner_id,
        "amount": 100,
    }))
}

fn kv_put_row(collection: &str, owner_id: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        key: b"k1".to_vec(),
        value: body(owner_id),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    })
}

fn kv_delete(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Kv(KvOp::Delete {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        keys: vec![b"k1".to_vec()],
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    })
}

/// The compiled write predicate a plan carries into the Data Plane.
fn write_check(plan: &PhysicalPlan) -> &nodedb_types::RlsWriteCheck {
    match plan {
        PhysicalPlan::Kv(KvOp::Put {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::Insert {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::BatchPut {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::Delete {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::Expire {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::FieldSet {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::Incr {
            rls_write_check, ..
        })
        | PhysicalPlan::Kv(KvOp::GetSet {
            rls_write_check, ..
        }) => rls_write_check,
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A multi-column KV row is a MessagePack map, so the incoming write image
/// is checked at plan time AND the compiled write predicate ships on the
/// plan so the Data Plane can also check any existing stored row at `key`.
#[test]
fn kv_put_is_admitted_or_rejected_and_ships_write_predicate() {
    let store = store_with_write_policy("sessions");

    let mut conforming = kv_put_row("sessions", "42");
    assert!(inject(&mut conforming, &store).is_ok());
    assert!(
        write_check(&conforming).has_predicate(),
        "conforming KvOp::Put must carry the write predicate to check replaced rows"
    );

    let mut violating = kv_put_row("sessions", "99");
    assert!(matches!(
        inject(&mut violating, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// `KvOp::Insert` and `KvOp::BatchPut` also populate `rls_write_check`.
#[test]
fn kv_insert_and_batch_put_carry_write_predicate() {
    let store = store_with_write_policy("sessions");
    let mut insert_plan = PhysicalPlan::Kv(KvOp::Insert {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
        value: body("42"),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(inject(&mut insert_plan, &store).is_ok());
    assert!(write_check(&insert_plan).has_predicate());

    let mut batch_plan = PhysicalPlan::Kv(KvOp::BatchPut {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        entries: vec![(b"k1".to_vec(), body("42"))],
        entry_ttls_ms: vec![0],
        intent: nodedb_physical::physical_plan::KvBatchIntent::Upsert,
        surrogates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(inject(&mut batch_plan, &store).is_ok());
    assert!(write_check(&batch_plan).has_predicate());
}

/// A bare scalar of an undeclared collection reads as the field `value`. The
/// predicate names another field, so the write fails closed rather than being
/// waved through as "not a document".
#[test]
fn an_opaque_scalar_value_is_rejected_under_a_write_policy() {
    let store = store_with_write_policy("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
        value: b"v1".to_vec(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// A `RETURNING` on a KV write ships rows back, so a read-only policy must
/// land in the write's post-filter slot. Leaving it empty will return rows
/// the same principal's `SELECT` hides.
#[test]
fn a_kv_write_receives_the_read_policy_filter() {
    let store = store_with_read_policy("sessions");
    let mut plan = kv_put_row("sessions", "42");
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Kv(KvOp::Put { rls_filters, .. }) => assert!(
            !rls_filters.is_empty(),
            "the read policy must gate RETURNING output"
        ),
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A batch fails whole when any one of its rows violates the policy.
#[test]
fn batch_put_is_rejected_when_any_row_violates_the_policy() {
    let store = store_with_write_policy("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::BatchPut {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        entries: vec![(b"k1".to_vec(), body("42")), (b"k2".to_vec(), body("99"))],
        entry_ttls_ms: vec![0, 0],
        intent: nodedb_physical::physical_plan::KvBatchIntent::Put,
        surrogates: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(matches!(
        inject(&mut plan, &store),
        Err(crate::Error::RejectedAuthz { .. })
    ));
}

/// The row a delete removes is only known once the handler reads it, so
/// the compiled predicate travels with the plan instead of refusing it.
#[test]
fn kv_delete_carries_the_write_predicate() {
    let store = store_with_write_policy("sessions");
    let mut plan = kv_delete("sessions");
    assert!(inject(&mut plan, &store).is_ok());
    assert!(
        write_check(&plan).has_predicate(),
        "write policy must reach the Data-Plane gate"
    );
}

/// A TTL mutation leaves the body untouched, so the stored row is the image
/// the policy decides — shipped, not refused.
#[test]
fn expire_carries_the_write_predicate() {
    let store = store_with_write_policy("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::Expire {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
        ttl_ms: 1_000,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    assert!(write_check(&plan).has_predicate());
}

/// A field merge exists only after the stored row is read.
#[test]
fn field_set_carries_the_write_predicate() {
    let store = store_with_write_policy("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::FieldSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
        updates: Vec::new(),
        surrogate: nodedb_types::Surrogate::new(1),
        if_present: false,
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    assert!(write_check(&plan).has_predicate());
}

/// `RETURNING` on a keyed or predicate UPDATE / DELETE ships rows back,
/// so a read policy lands in each op's post-filter slot the same way it
/// does for the KV insert ops.
#[test]
fn kv_update_and_delete_receive_the_read_policy_filter() {
    let store = store_with_read_policy("sessions");
    let collection =
        || nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "sessions");
    let ops = [
        KvOp::Delete {
            collection: collection(),
            keys: vec![b"k1".to_vec()],
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            provenance: None,
        },
        KvOp::FieldSet {
            collection: collection(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            key: b"k1".to_vec(),
            updates: Vec::new(),
            surrogate: nodedb_types::Surrogate::new(1),
            if_present: false,
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
        },
        KvOp::PredicateUpdate {
            collection: collection(),
            declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
            filters: Vec::new(),
            updates: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        },
        KvOp::PredicateDelete {
            collection: collection(),
            filters: Vec::new(),
            rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
            returning: None,
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            limit: None,
        },
    ];
    for op in ops {
        let mut plan = PhysicalPlan::Kv(op);
        assert!(inject(&mut plan, &store).is_ok());
        match &plan {
            PhysicalPlan::Kv(
                KvOp::Delete { rls_filters, .. }
                | KvOp::FieldSet { rls_filters, .. }
                | KvOp::PredicateUpdate { rls_filters, .. }
                | KvOp::PredicateDelete { rls_filters, .. },
            ) => assert!(
                !rls_filters.is_empty(),
                "the read policy must gate RETURNING output for {plan:?}"
            ),
            other => panic!("plan shape changed: {other:?}"),
        }
    }
}

/// The incremented value is computed inside the engine, so the predicate
/// rides along for the engine to decide the computed image against.
#[test]
fn incr_carries_the_write_predicate() {
    let store = store_with_write_policy("counters");
    let mut plan = PhysicalPlan::Kv(KvOp::Incr {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "counters",
        ),
        key: b"k1".to_vec(),
        delta: 1,
        ttl_ms: 0,
        ttl_mode: nodedb_physical::physical_plan::KvTtlMode::Preserve,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        shape: nodedb_physical::physical_plan::KvCounterShape::Raw,
    });
    assert!(inject(&mut plan, &store).is_ok());
    assert!(write_check(&plan).has_predicate());
}

/// `GETSET` needs both halves: the read filter bounds the old value it
/// hands back, the write predicate bounds the value it stores. They are two
/// distinct slots, never the same bytes reused.
#[test]
fn getset_carries_both_halves_in_separate_slots() {
    let store = store_with_predicate(
        "sessions",
        PolicyType::All,
        RlsPredicate::Compare {
            field: "owner_id".into(),
            op: CompareOp::Eq,
            value: PredicateValue::AuthRef("id".into()),
        },
    );
    let mut plan = PhysicalPlan::Kv(KvOp::GetSet {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
        new_value: body("42"),
        surrogate: nodedb_types::Surrogate::new(1),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Kv(KvOp::GetSet {
            rls_filters,
            rls_write_check,
            ..
        }) => {
            assert!(
                !rls_filters.is_empty(),
                "read half must gate the returned old value"
            );
            assert!(
                rls_write_check.has_predicate(),
                "write half must gate the write"
            );
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A cross-collection move carries one predicate per side, so a policy on
/// either end reaches the gate that decides that end's row.
#[test]
fn transfer_item_carries_a_predicate_for_each_side() {
    let store = store_with_write_policy("vault");
    let mut plan = PhysicalPlan::Kv(KvOp::TransferItem {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        source_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "vault",
        ),
        dest_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "inbox",
        ),
        item_key: b"i1".to_vec(),
        dest_key: b"d1".to_vec(),
        surrogate: nodedb_types::Surrogate::new(1),
        source_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        dest_rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
    });
    assert!(inject(&mut plan, &store).is_ok());
    match &plan {
        PhysicalPlan::Kv(KvOp::TransferItem {
            source_rls_write_check,
            dest_rls_write_check,
            ..
        }) => {
            assert!(
                source_rls_write_check.has_predicate(),
                "the policed source must reach its own gate"
            );
            assert!(
                !dest_rls_write_check.has_predicate(),
                "an unpoliced destination must not inherit the source's predicate"
            );
        }
        other => panic!("plan shape changed: {other:?}"),
    }
}

/// A truncate removes every row without reading one, so there is no image
/// the policy can decide.
#[test]
fn truncate_is_refused_under_a_write_policy() {
    let store = store_with_write_policy("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::Truncate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        restart_identity: false,
    });
    assert_write_refused(inject(&mut plan, &store), "sessions");
}

/// A read policy alone must not start rejecting writes: the write half is
/// keyed on write policies only.
#[test]
fn a_read_policy_alone_leaves_the_write_gate_empty() {
    let store = store_with_read_policy("sessions");
    let mut put = kv_put_row("sessions", "99");
    assert!(inject(&mut put, &store).is_ok());

    let mut delete = kv_delete("sessions");
    assert!(inject(&mut delete, &store).is_ok());
    assert!(!write_check(&delete).has_predicate());
}

/// A policy on a different collection must not restrict this one.
#[test]
fn kv_put_on_an_unpoliced_collection_runs() {
    let store = store_with_write_policy("other");
    let mut plan = kv_put_row("sessions", "99");
    assert!(inject(&mut plan, &store).is_ok());
}

/// With no policy the slot records `NoPolicyApplies` and nothing else changes.
#[test]
fn kv_put_without_a_policy_records_no_policy_applies() {
    let mut plan = kv_put_row("sessions", "99");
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
    super::super::plan::test_support::reset_write_check(&mut plan);
    assert_eq!(plan, before);
}

/// A TTL probe on a policed collection discloses that a hidden key exists.
#[test]
fn get_ttl_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("sessions");
    let mut plan = PhysicalPlan::Kv(KvOp::GetTtl {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "sessions",
        ),
        key: b"k1".to_vec(),
    });
    assert_refused(inject(&mut plan, &store), "sessions");
}

/// A sorted-index read names no collection, so a read policy anywhere in
/// the tenant refuses it: its ranked keys come from stored rows and carry
/// no filter slot the policy can be applied through.
#[test]
fn sorted_index_read_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("scores");
    let mut plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
        index_name: "leaderboard".into(),
        k: 10,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    match inject(&mut plan, &store) {
        Err(crate::Error::PlanError { detail }) => {
            assert!(detail.contains("sorted-index"), "got {detail}")
        }
        other => panic!("expected PlanError refusal, got {other:?}"),
    }
}

/// …and every other sorted-index shape is refused for the same reason.
#[test]
fn every_sorted_index_shape_is_refused_under_a_read_policy() {
    let store = store_with_read_policy("scores");
    for op in [
        KvOp::SortedIndexRank {
            index_name: "leaderboard".into(),
            primary_key: b"p1".to_vec(),
            system_time: nodedb_types::SystemTimeScope::Current,
        },
        KvOp::SortedIndexRange {
            index_name: "leaderboard".into(),
            score_min: None,
            score_max: None,
            system_time: nodedb_types::SystemTimeScope::Current,
        },
        KvOp::SortedIndexCount {
            index_name: "leaderboard".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        },
    ] {
        let mut plan = PhysicalPlan::Kv(op);
        assert!(
            inject(&mut plan, &store).is_err(),
            "expected refusal for {plan:?}"
        );
    }
}

/// With no policy in the tenant the read is untouched, so an authorized
/// caller sees exactly what it saw before.
#[test]
fn sorted_index_read_without_a_policy_is_untouched() {
    let mut plan = PhysicalPlan::Kv(KvOp::SortedIndexTopK {
        index_name: "leaderboard".into(),
        k: 10,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    let before = plan.clone();
    assert!(inject_without_policy(&mut plan).is_ok());
    assert_eq!(plan, before);
}

/// A bare value is judged under the one value column the collection declares.
///
/// Wrong value: a refusal of `42`, whose row satisfies the policy. Mutation
/// that turns it red: judge the raw bytes, or name them `value`.
#[test]
fn a_bare_value_is_judged_under_its_declared_column() {
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    let store = store_with_write_policy("sessions");
    let catalog = SystemCatalog::open_in_memory().expect("in-memory catalog");
    let mut stored = StoredCollection::stamped_for_test(TENANT, "sessions", "owner");
    stored.collection_type = nodedb_types::CollectionType::kv(
        StrictSchema::new(vec![
            ColumnDef::required("key", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("owner_id", ColumnType::String),
        ])
        .expect("schema"),
    );
    catalog
        .put_collection(nodedb_types::DatabaseId::DEFAULT, &stored)
        .expect("put collection");

    for (value, admitted) in [("42", true), ("7", false)] {
        let mut plan = kv_put_row("sessions", "42");
        let PhysicalPlan::Kv(KvOp::Put { value: body, .. }) = &mut plan else {
            panic!("a KV put");
        };
        *body = value.as_bytes().to_vec();
        let result = inject_rls_for_single_plan(
            TENANT,
            nodedb_types::DatabaseId::DEFAULT,
            &mut plan,
            &store,
            &catalog,
            &regular_auth(),
        );
        assert_eq!(result.is_ok(), admitted, "{value}: {result:?}");
    }
}
