use nodedb_physical::physical_plan::{DocumentOp, KvOp};

use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection};

#[test]
fn a_read_never_folds_to_a_tag() {
    let plan = PhysicalPlan::Kv(KvOp::Get {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        key: Vec::new(),
        rls_filters: Vec::new(),
        surrogate_ceiling: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    });
    assert!(calvin_tag_for_plan(&plan).is_none());
}

#[test]
fn an_upsert_folds_without_a_round_trip() {
    let plan = PhysicalPlan::Kv(KvOp::Put {
        declared_columns: nodedb_physical::physical_plan::KvDeclaredColumns::none(),
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        key: Vec::new(),
        value: Vec::new(),
        ttl_ms: 0,
        surrogate: nodedb_types::Surrogate::new(1),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert_eq!(
        calvin_tag_for_plan(&plan),
        Some(DmlOutcome {
            verb: "UPSERT",
            affected: 1
        })
    );
}

/// A write that can legitimately touch nothing never folds: its count
/// is only knowable from the mutation's own response. Folding a delete
/// let a re-delete of an already-deleted key report a removed row.
#[test]
fn no_op_capable_writes_never_fold() {
    let delete = PhysicalPlan::Kv(KvOp::Delete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        keys: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        returning: None,
        rls_filters: Vec::new(),
        provenance: None,
    });
    assert!(calvin_tag_for_plan(&delete).is_none());

    let point_delete = PhysicalPlan::Document(DocumentOp::PointDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        document_id: "a".into(),
        surrogate: None,
        pk_bytes: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::pending_injection(),
        resolved_sum_targets: Vec::new(),
    });
    assert!(calvin_tag_for_plan(&point_delete).is_none());
}

/// Counts every `nextval` call, and keeps every value recorded into the
/// session.
#[derive(Default)]
struct CountingAccess {
    nextvals: std::sync::atomic::AtomicI64,
    recorded: std::sync::Mutex<Vec<(String, i64)>>,
}

impl crate::control::sequence::SequenceAccess for CountingAccess {
    fn nextval(&self, _name: &str) -> crate::Result<i64> {
        Ok(self
            .nextvals
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1)
    }
    fn currval(&self, _name: &str) -> crate::Result<i64> {
        Ok(self.nextvals.load(std::sync::atomic::Ordering::SeqCst))
    }
    fn setval(&self, _name: &str, value: i64) -> crate::Result<i64> {
        Ok(value)
    }
}

impl SequenceRecorder for CountingAccess {
    fn record_obtained(&self, name: &str, value: i64) {
        self.recorded
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .push((name.to_owned(), value));
    }
    fn obtained(&self, name: &str) -> Option<i64> {
        self.recorded
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .rev()
            .find(|(recorded, _)| recorded == name)
            .map(|(_, value)| *value)
    }
}

/// A `RETURNING *` insert of `id`. `contract` stamps the full list the
/// coordinator fixes a contract from.
fn returning_insert(id: &str, contract: bool) -> PhysicalPlan {
    use nodedb_physical::physical_plan::{ReturningColumns, ReturningSpec};
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        document_id: id.into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: nodedb_types::Surrogate::new(1),
        returning: Some(ReturningSpec {
            columns: ReturningColumns::Star,
            precommit: contract.then_some(ReturningColumns::Star),
        }),
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// The frozen plan `plan_index` answering `RETURNING id, n` over one row.
fn frozen_plan(
    plan_index: u32,
    id: &str,
    n: i64,
    sequence_effects: Vec<crate::control::wal_replication::types::FrozenSequenceEffect>,
) -> crate::control::wal_replication::types::FrozenPlanReply {
    use crate::data::executor::response_codec::RowsPayload;
    use nodedb_types::{NativeCell, Value};
    crate::control::wal_replication::types::FrozenPlanReply {
        plan_index,
        payload: zerompk::to_msgpack_vec(&RowsPayload {
            columns: vec!["id".into(), "n".into()],
            rows: vec![vec![
                NativeCell(Value::String(id.into())),
                NativeCell(Value::Integer(n)),
            ]],
        })
        .expect("encode rows"),
        column_types: vec!["text".into(), "int8".into()],
        sequence_effects,
        rejected: None,
    }
}

fn response(payload: Vec<u8>) -> Response {
    Response {
        request_id: crate::types::RequestId::new(0),
        status: crate::bridge::envelope::Status::Ok,
        attempt: 1,
        partial: false,
        payload: crate::bridge::envelope::Payload::from_vec(payload),
        watermark_lsn: crate::types::Lsn::ZERO,
        error_code: None,
        stage_vote: None,
        read_vshards: crate::types::ReadShards::new(),
        write_set: Vec::new(),
        read_surrogates: None,
    }
}

/// Two RETURNING tasks over one frozen union answer every plan's rows
/// once, one result set per plan, in plan order, as they are. The fold draws no sequence value:
/// the session takes the `nextval` and `setval` results the participants
/// froze, in plan order.
#[test]
fn frozen_rows_fold_without_sequence_access() {
    use crate::control::wal_replication::types::{CalvinFrozenReply, FrozenSequenceEffect};
    use nodedb_types::Value;

    let union = CalvinFrozenReply {
        epoch: 3,
        position: 1,
        vshard: 0,
        plans: vec![
            frozen_plan(
                0,
                "a",
                7,
                vec![FrozenSequenceEffect::Nextval {
                    name: "s".into(),
                    value: 7,
                }],
            ),
            frozen_plan(
                1,
                "b",
                40,
                vec![FrozenSequenceEffect::Setval {
                    name: "s".into(),
                    value: 40,
                }],
            ),
        ],
    };
    let resp = response(union.to_bytes().expect("encode union"));
    let access = CountingAccess::default();
    let ctx = CalvinFoldCtx {
        session: &access,
        no_op: false,
    };
    let (first, second) = (returning_insert("a", true), returning_insert("b", true));

    let fold = fold_calvin_batch(&[&first, &second], Some(&resp), &ctx)
        .unwrap_or_else(|e| panic!("fold: {e:?}"));

    assert_eq!(
        access.nextvals.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the fold draws no sequence value"
    );
    assert_eq!(fold.rows.len(), 2, "one result set per plan");
    let rows = CalvinBatchFold::one_result_set(fold.rows).expect("RETURNING rows");
    assert_eq!(rows.columns, ["id", "n"]);
    let keys = rows.cell_keys();
    let cells: Vec<(Value, Value)> = rows
        .rows
        .iter()
        .map(|row| (row[&keys[0]].clone(), row[&keys[1]].clone()))
        .collect();
    assert_eq!(
        cells,
        vec![
            (Value::String("a".into()), Value::Integer(7)),
            (Value::String("b".into()), Value::Integer(40)),
        ]
    );
    assert_eq!(
        *access.recorded.lock().unwrap_or_else(|p| p.into_inner()),
        vec![("s".to_owned(), 7), ("s".to_owned(), 40)],
        "currval ends at the setval value"
    );
}

/// A RETURNING plan with no contract has no frozen rows, and the fold
/// refuses to evaluate its list.
#[test]
fn a_returning_plan_without_a_contract_fails() {
    let access = CountingAccess::default();
    let ctx = CalvinFoldCtx {
        session: &access,
        no_op: false,
    };
    let plan = returning_insert("a", false);
    assert!(matches!(
        fold_calvin_batch(&[&plan], Some(&response(vec![0x90])), &ctx),
        Err(CalvinFoldError::Shape(crate::Error::Internal { .. }))
    ));
    assert_eq!(access.nextvals.load(std::sync::atomic::Ordering::SeqCst), 0);
}

#[test]
fn a_returning_calvin_batch_with_derived_write_emits_no_opaque_ok_tag() {
    use crate::control::wal_replication::types::CalvinFrozenReply;

    let union = CalvinFrozenReply {
        epoch: 3,
        position: 1,
        vshard: 0,
        plans: vec![frozen_plan(0, "a", 7, Vec::new())],
    };
    let resp = response(union.to_bytes().expect("encode union"));
    let access = CountingAccess::default();
    let ctx = CalvinFoldCtx {
        session: &access,
        no_op: false,
    };
    let insert = returning_insert("a", true);
    let delta = PhysicalPlan::Document(DocumentOp::ApplyBalanceDelta {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "accts"),
        document_id: "acc-0".into(),
        surrogate: nodedb_types::Surrogate::new(7),
        column: "balance".into(),
        delta: "7".into(),
        join_column: "account_id".into(),
        join_value: "acc-0".into(),
        declared_primary_key: None,
    });

    let fold = fold_calvin_batch(&[&insert, &delta], Some(&resp), &ctx).expect("fold");
    assert_eq!(fold.rows.len(), 1);
    assert_eq!(fold.tag, None);
}

#[test]
fn empty_predicate_update_returning_without_applied_reply_keeps_rows_and_columns() {
    use nodedb_physical::physical_plan::{ReturningColumns, ReturningItem, ReturningSpec};

    let named = ReturningColumns::Named(vec![
        ReturningItem::Column {
            name: "id".into(),
            alias: None,
        },
        ReturningItem::Column {
            name: "n".into(),
            alias: None,
        },
    ]);
    let bulk_update = PhysicalPlan::Document(DocumentOp::BulkUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        filters: Vec::new(),
        updates: Vec::new(),
        returning: Some(ReturningSpec {
            columns: named.clone(),
            precommit: Some(named),
        }),
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        resolved_sum_targets: Vec::new(),
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        declared_primary_key: None,
        system_time: Default::default(),
        valid_time: Default::default(),
    });
    let access = CountingAccess::default();
    let ctx = CalvinFoldCtx {
        session: &access,
        no_op: false,
    };

    let fold = fold_calvin_batch(&[&bulk_update], None, &ctx).expect("fold 0-row predicate");
    assert_eq!(fold.rows.len(), 1);
    assert_eq!(fold.rows[0].columns, ["id", "n"]);
    assert!(fold.rows[0].rows.is_empty());
    assert_eq!(fold.tag, None);
}

#[test]
fn no_op_dml_result_folds_to_zero_affected_while_committed_missing_response_errors() {
    let bulk_delete = PhysicalPlan::Document(DocumentOp::BulkDelete {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        filters: Vec::new(),
        returning: None,
        rls_filters: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        ollp_predicted_surrogates: None,
        ollp_predicted_edges: None,
        resolved_sum_targets: Vec::new(),
        declared_primary_key: None,
        system_time: Default::default(),
        limit: None,
    });
    let access = CountingAccess::default();

    let no_op_ctx = CalvinFoldCtx {
        session: &access,
        no_op: true,
    };
    let fold = fold_calvin_batch(&[&bulk_delete], None, &no_op_ctx)
        .expect("0-row NoOp BulkDelete must fold to affected=0");
    assert_eq!(
        fold.tag,
        Some(FoldedTag::Dml(DmlOutcome {
            verb: "DELETE",
            affected: 0,
        }))
    );
    assert!(fold.rows.is_empty());

    let committed_ctx = CalvinFoldCtx {
        session: &access,
        no_op: false,
    };
    let res = fold_calvin_batch(&[&bulk_delete], None, &committed_ctx);
    assert!(matches!(
        res,
        Err(CalvinFoldError::Shape(crate::Error::Internal { .. }))
    ));
}
