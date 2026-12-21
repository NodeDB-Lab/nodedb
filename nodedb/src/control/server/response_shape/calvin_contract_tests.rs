use nodedb_types::{NativeCell, Value};

use super::*;
use crate::control::wal_replication::types::FrozenSequenceEffect;
use crate::data::executor::response_codec::RowsPayload;

fn plan(rows: Vec<Vec<Value>>) -> FrozenPlanReply {
    FrozenPlanReply {
        plan_index: 0,
        payload: zerompk::to_msgpack_vec(&RowsPayload {
            columns: vec!["id".into(), "n".into()],
            rows: rows
                .into_iter()
                .map(|row| row.into_iter().map(NativeCell).collect())
                .collect(),
        })
        .expect("encode rows"),
        column_types: vec!["text".into(), "int8".into()],
        sequence_effects: Vec::new(),
        rejected: None,
    }
}

/// The frozen cells answer as they are, under their frozen types.
#[test]
fn frozen_rows_keep_their_cells_and_types() {
    let shaped = frozen_rows(&plan(vec![
        vec![Value::String("a".into()), Value::Integer(1)],
        vec![Value::String("b".into()), Value::Integer(2)],
    ]))
    .expect("shape");
    assert_eq!(shaped.columns, ["id", "n"]);
    assert_eq!(shaped.column_types, [DdlColType::Text, DdlColType::Int8]);
    let keys = shaped.cell_keys();
    assert_eq!(shaped.rows[1][&keys[1]], Value::Integer(2));
}

/// A frozen ingest reply that rejected lines raises the rejected-lines
/// notice beside its rows. One that rejected none raises nothing.
#[tokio::test]
async fn frozen_rejected_lines_raise_the_notice() {
    use crate::control::server::shared::session::conn_scope;
    use crate::control::wal_replication::types::FrozenRejection;
    conn_scope::scoped(async {
        let mut rejecting = plan(vec![vec![Value::String("a".into()), Value::Integer(1)]]);
        rejecting.rejected = Some(FrozenRejection {
            collection: "metrics".into(),
            lines: 2,
        });
        let shaped = frozen_rows(&rejecting).expect("shape");
        assert_eq!(shaped.rows.len(), 1);
        let notices = statement_notice::take();
        assert_eq!(notices.len(), 1);
        assert!(
            notices[0].contains("2 line(s)") && notices[0].contains("metrics"),
            "{notices:?}"
        );

        frozen_rows(&plan(Vec::new())).expect("shape");
        assert!(statement_notice::take().is_empty());
    })
    .await;
}

fn ctx(session: &(dyn SequenceRecorder + Sync)) -> CalvinFoldCtx<'_> {
    CalvinFoldCtx {
        session,
        no_op: false,
    }
}

/// A `RETURNING id, n` insert with a contract.
fn star_insert() -> PhysicalPlan {
    use nodedb_physical::physical_plan::{DocumentOp, ReturningSpec};
    use nodedb_types::{DatabaseId, QualifiedCollection};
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
    PhysicalPlan::Document(DocumentOp::PointInsert {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "items"),
        document_id: "a".into(),
        value: Vec::new(),
        if_absent: false,
        surrogate: nodedb_types::Surrogate::new(1),
        returning: Some(ReturningSpec {
            columns: named.clone(),
            precommit: Some(named),
        }),
        rls_filters: Vec::new(),
        resolved_sum_targets: Vec::new(),
        deferred_sum_targets: Vec::new(),
        rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
        valid_time: Default::default(),
    })
}

/// A reply with no plan answers one empty set under the list's names.
#[test]
fn no_plan_answers_no_row() {
    let none = CalvinFrozenReply {
        epoch: 1,
        position: 0,
        vshard: 0,
        plans: Vec::new(),
    };
    let sets = contract_rows(
        Some(&star_insert()),
        &none.to_bytes().expect("encode"),
        &ctx(&Recorder),
    )
    .expect("no row");
    assert_eq!(sets.len(), 1);
    assert_eq!(sets[0].columns, ["id", "n"]);
    assert!(sets[0].rows.is_empty());
}

/// A recorder with no session.
struct Recorder;

impl SequenceRecorder for Recorder {
    fn record_obtained(&self, _name: &str, _value: i64) {}
    fn obtained(&self, _name: &str) -> Option<i64> {
        None
    }
}

/// A union answers one result set per plan index. A plan that spans
/// vShards answers each one's rows in its one set.
#[test]
fn a_union_answers_one_set_per_plan() {
    #[derive(Default)]
    struct Recorded(std::sync::Mutex<Vec<(String, i64)>>);
    impl SequenceRecorder for Recorded {
        fn record_obtained(&self, name: &str, value: i64) {
            self.0
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .push((name.to_owned(), value));
        }
        fn obtained(&self, _name: &str) -> Option<i64> {
            None
        }
    }
    let at = |index: u32, id: &str| FrozenPlanReply {
        plan_index: index,
        ..plan(vec![vec![Value::String(id.into()), Value::Integer(1)]])
    };
    let mut setval = at(1, "c");
    setval.sequence_effects = vec![FrozenSequenceEffect::Setval {
        name: "s".into(),
        value: 9,
    }];
    let reply = CalvinFrozenReply {
        epoch: 1,
        position: 0,
        vshard: 0,
        plans: vec![at(0, "a"), at(0, "b"), setval],
    };
    let recorded = Recorded::default();
    let sets = contract_rows(
        Some(&star_insert()),
        &reply.to_bytes().expect("encode"),
        &ctx(&recorded),
    )
    .expect("rows");
    let ids: Vec<Vec<Value>> = sets
        .iter()
        .map(|set| {
            let key = &set.cell_keys()[0];
            set.rows.iter().map(|row| row[key].clone()).collect()
        })
        .collect();
    assert_eq!(
        ids,
        vec![
            vec![Value::String("a".into()), Value::String("b".into())],
            vec![Value::String("c".into())],
        ]
    );
    assert_eq!(
        *recorded.0.lock().unwrap_or_else(|p| p.into_inner()),
        vec![("s".to_owned(), 9)]
    );
}

#[test]
fn a_type_list_that_does_not_fit_the_columns_fails() {
    let mut short = plan(Vec::new());
    short.column_types.pop();
    assert!(frozen_rows(&short).is_err());
}
