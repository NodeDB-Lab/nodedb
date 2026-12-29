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
