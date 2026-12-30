use crate::types::VShardId;
use nodedb_physical::physical_plan::{DocumentOp, ResolvedSumTarget, ValidTimeBounds};
use nodedb_physical::physical_task::{PhysicalTask, PostSetOp};
use nodedb_types::{DatabaseId, RlsWriteCheck, Surrogate, TenantId, Value};

use super::*;

fn def() -> PeriodLockDef {
    PeriodLockDef {
        period_column: "fiscal_period".into(),
        ref_table: "periods".into(),
        ref_pk: "period_key".into(),
        status_column: "status".into(),
        allowed_statuses: vec!["OPEN".into()],
    }
}

fn body_with_period(period: Option<&str>) -> Vec<u8> {
    let mut map = std::collections::HashMap::from([("id".into(), Value::String("e1".into()))]);
    if let Some(p) = period {
        map.insert("fiscal_period".into(), Value::String(p.into()));
    } else {
        map.insert("fiscal_period".into(), Value::Null);
    }
    nodedb_types::value_to_msgpack(&Value::Object(map)).expect("encode body")
}

fn gated_for(op: DocumentOp) -> (PhysicalTask, DocumentOp) {
    let task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: VShardId::new(0),
        database_id: DatabaseId::new(7),
        plan: PhysicalPlan::Document(op.clone()),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    (task, op)
}

#[test]
fn refuse_unknown_periods_checks_singular_and_batch_and_skips_null() {
    let resolved = ResolvedSumTarget::new("periods", "2026-01", Surrogate::new(4));
    let sum_only = ResolvedSumTarget::new("accounts", "a1", Surrogate::new(9));

    let batch_op = DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::new(7), "entries"),
        documents: vec![
            ("e1".into(), body_with_period(Some("2026-01"))),
            ("e2".into(), body_with_period(None)),
        ],
        if_absent: false,
        surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: vec![resolved.clone(), sum_only],
        deferred_sum_targets: Vec::new(),
        valid_times: vec![ValidTimeBounds::default(); 2],
    };
    let crs = nodedb_crs::CrsContext::builtin_only();
    let (task, op) = gated_for(batch_op);
    let write = GatedWrite {
        task: &task,
        op: &op,
        collection: "entries".into(),
        reference: QualifiedCollection::new(DatabaseId::new(7), "periods"),
        def: def(),
        coercer: SourceCoercer::none(),
        targets: period_lock_targets(&op).expect("targets").1,
    };
    assert!(write.refuse_unknown_periods(&crs).is_ok());
    assert_eq!(
        write.reference_targets().collect::<Vec<_>>(),
        vec![&resolved]
    );
    assert_eq!(write.reference_read(&resolved).collection, "7/periods");

    let unknown_op = DocumentOp::BatchInsert {
        collection: QualifiedCollection::new(DatabaseId::new(7), "entries"),
        documents: vec![
            ("e1".into(), body_with_period(Some("2026-01"))),
            ("e2".into(), body_with_period(Some("2099-01"))),
        ],
        if_absent: false,
        surrogates: vec![Surrogate::new(1), Surrogate::new(2)],
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: vec![resolved],
        deferred_sum_targets: Vec::new(),
        valid_times: vec![ValidTimeBounds::default(); 2],
    };
    let (task, op) = gated_for(unknown_op);
    let bad_write = GatedWrite {
        task: &task,
        op: &op,
        collection: "entries".into(),
        reference: QualifiedCollection::new(DatabaseId::new(7), "periods"),
        def: def(),
        coercer: SourceCoercer::none(),
        targets: period_lock_targets(&op).expect("targets").1,
    };
    assert!(matches!(
        bad_write.refuse_unknown_periods(&crs),
        Err(crate::Error::PeriodLocked { .. })
    ));
}

#[test]
fn has_cross_shard_period_lock_distinguishes_same_and_foreign_vshards() {
    let db = DatabaseId::new(7);
    let ref_vshard = CollectionKey::from_bare(db, "periods").vshard();
    let other_vshard = VShardId::new(ref_vshard.as_u32().wrapping_add(1));

    let make_insert = |vshard: VShardId| PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: vshard,
        database_id: db,
        plan: PhysicalPlan::Document(DocumentOp::PointInsert {
            collection: QualifiedCollection::new(db, "entries"),
            document_id: "e1".into(),
            value: body_with_period(Some("2026-01")),
            if_absent: false,
            surrogate: Surrogate::new(1),
            returning: None,
            rls_filters: Vec::new(),
            rls_write_check: RlsWriteCheck::NoPolicyApplies,
            resolved_sum_targets: Vec::new(),
            deferred_sum_targets: Vec::new(),
            valid_time: ValidTimeBounds::default(),
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };

    // Same vShard as `periods` → local Data-Plane read suffices.
    assert!(
        !has_cross_shard_period_lock_with(&[make_insert(ref_vshard)], |_, _, _| Ok(Some(def())))
            .expect("same vshard")
    );

    // Different vShard from `periods` → must route through Calvin.
    assert!(
        has_cross_shard_period_lock_with(&[make_insert(other_vshard)], |_, _, _| Ok(Some(def())))
            .expect("foreign vshard")
    );

    // Collection with no period lock → false on any vShard.
    assert!(
        !has_cross_shard_period_lock_with(&[make_insert(other_vshard)], |_, _, _| Ok(None))
            .expect("unlocked collection")
    );

    // Non-gated read op → false without even requiring Calvin.
    let read_task = PhysicalTask {
        tenant_id: TenantId::new(1),
        vshard_id: other_vshard,
        database_id: db,
        plan: PhysicalPlan::Document(DocumentOp::PointGet {
            collection: QualifiedCollection::new(db, "entries"),
            document_id: "e1".into(),
            surrogate: Some(Surrogate::new(1)),
            pk_bytes: b"e1".to_vec(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
            valid_at_ms: None,
            include_version: false,
        }),
        post_set_op: PostSetOp::None,
        txn_id: None,
    };
    assert!(
        !has_cross_shard_period_lock_with(&[read_task], |_, _, _| Ok(Some(def())))
            .expect("read op")
    );

    // Catalog errors propagate rather than silently falling back.
    assert!(
        has_cross_shard_period_lock_with(&[make_insert(other_vshard)], |_, _, _| {
            Err(crate::Error::Internal {
                detail: "catalog unavailable".into(),
            })
        })
        .is_err()
    );
}
