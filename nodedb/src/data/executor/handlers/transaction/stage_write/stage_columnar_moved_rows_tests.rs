// SPDX-License-Identifier: BUSL-1.1

use nodedb_physical::physical_plan::{ColumnarOp, PhysicalPlan, UpdateValue};
use nodedb_types::columnar::{ColumnDef, ColumnType, ColumnarSchema};
use nodedb_types::{
    DatabaseId, QualifiedCollection, RlsWriteCheck, Surrogate, SystemTimeScope, Value,
};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::handlers::columnar_resolve_dml::ResolvedUpdateEntry;
use crate::data::executor::handlers::transaction::overlay::Staged;
use crate::data::executor::task::ExecutionTask;
use crate::types::{TenantId, TxnId};

const TID: u64 = 1;
const COLLECTION: &str = "moved";

type CollKey = (DatabaseId, TenantId, String);

fn coll_key() -> CollKey {
    (
        DatabaseId::DEFAULT,
        TenantId::new(TID),
        COLLECTION.to_string(),
    )
}

/// Committed rows `a` to `c`, under surrogates 1 to 3, with `v` 10 to 30.
fn seed(core: &mut CoreLoop) {
    let schema = ColumnarSchema::new(vec![
        ColumnDef::required("id", ColumnType::String).with_primary_key(),
        ColumnDef::required("v", ColumnType::Int64),
    ])
    .expect("valid schema");
    let mut engine = nodedb_columnar::MutationEngine::new(COLLECTION.to_string(), schema);
    for (surrogate, id) in [(1u32, "a"), (2, "b"), (3, "c")] {
        engine
            .insert_with_surrogate(
                &row(id, i64::from(surrogate) * 10),
                Surrogate::new(surrogate),
                1,
            )
            .expect("seed");
    }
    core.columnar_engines.insert(coll_key(), engine);
}

fn row(id: &str, v: i64) -> Vec<Value> {
    vec![Value::String(id.into()), Value::Integer(v)]
}

/// One moved row: its key, its new key, its `v`, and the new key's surrogate.
type Move<'a> = (&'a str, &'a str, i64, Option<u32>);

fn stage(core: &mut CoreLoop, txn: TxnId, moves: &[Move<'_>]) -> Response {
    let mut task = make_default_task();
    task.request.txn_id = Some(txn);
    let plan = PhysicalPlan::Columnar(ColumnarOp::ResolvedUpdate {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        rows: moves
            .iter()
            .map(|(pk, new_pk, v, _)| (Value::String((*pk).into()), row(new_pk, *v)))
            .collect(),
        expected_versions: Vec::new(),
        system_from: None,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        returning: None,
        rls_filters: Vec::new(),
        new_surrogates: moves
            .iter()
            .map(|(_, _, _, surrogate)| surrogate.map(Surrogate::new))
            .collect(),
    });
    core.execute_stage_write(&ExecutionTask::new(task.request), TID, &plan)
}

/// The staged puts of the block as `(durable surrogate, id)`, ascending.
fn staged_puts(core: &CoreLoop, txn: TxnId) -> Vec<(u32, String)> {
    let Some(overlay) = core.txn_overlays.get(&txn) else {
        return Vec::new();
    };
    let mut puts = Vec::new();
    for item in overlay.iter_for_collection(&coll_key()) {
        let (slot, staged) = item.expect("read slot");
        let Staged::Put(body) = &*staged else {
            continue;
        };
        let Value::Array(values) = nodedb_types::value_from_msgpack(body).expect("decode") else {
            panic!("a staged row is an array");
        };
        let Value::String(id) = &values[0] else {
            panic!("a staged key is text");
        };
        let surrogate = overlay
            .wal_surrogate(&coll_key(), slot)
            .expect("read surrogate");
        puts.push((surrogate, id.clone()));
    }
    puts.sort();
    puts
}

fn is_duplicate_key(response: &Response) -> bool {
    matches!(
        response.error_code.as_deref(),
        Some(ErrorCode::RejectedConstraint { constraint, .. }) if constraint == "unique"
    )
}

/// Rejects a block UPDATE that answers 1 and leaves two rows `c`. Mutation:
/// drop the `held` test in `stage_columnar_resolved_rows`.
#[test]
fn a_move_onto_a_committed_key_answers_the_duplicate_key_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    let txn = TxnId::new(1);

    let refused = stage(&mut core, txn, &[("a", "c", 10, Some(3))]);
    assert_eq!(refused.status, Status::Error);
    assert!(is_duplicate_key(&refused), "{:?}", refused.error_code);
    assert!(staged_puts(&core, txn).is_empty());
}

/// Rejects two rows of one statement on one key. Mutation: drop the
/// `final_keys` test in `stage_columnar_resolved_rows`.
#[test]
fn two_rows_moved_onto_one_key_answer_the_duplicate_key_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    let txn = TxnId::new(1);

    let refused = stage(
        &mut core,
        txn,
        &[("a", "z", 10, Some(9)), ("b", "z", 20, Some(9))],
    );
    assert!(is_duplicate_key(&refused), "{:?}", refused.error_code);
    assert!(staged_puts(&core, txn).is_empty());
}

/// Rejects `[(1, "b"), (2, "c"), (3, "d")]`: surrogates that follow the rows.
/// Mutation: stage a moved row under `row.matched_surrogate`.
#[test]
fn a_key_shift_stages_each_row_under_the_surrogate_of_its_new_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    let txn = TxnId::new(1);

    let staged = stage(
        &mut core,
        txn,
        &[
            ("a", "b", 10, Some(2)),
            ("b", "c", 20, Some(3)),
            ("c", "d", 30, Some(4)),
        ],
    );
    assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);
    assert_eq!(
        staged_puts(&core, txn),
        vec![(2, "b".into()), (3, "c".into()), (4, "d".into())]
    );
}

/// Rejects a move that stages under the old surrogate when the write carries
/// none for the new key. Mutation: replace `unbound_new_key` with the
/// matched surrogate.
#[test]
fn a_moved_row_without_a_new_surrogate_stages_nothing() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    let txn = TxnId::new(1);

    let refused = stage(&mut core, txn, &[("a", "z", 10, None)]);
    assert!(
        matches!(
            refused.error_code.as_deref(),
            Some(ErrorCode::Internal { .. })
        ),
        "{:?}",
        refused.error_code
    );
    assert!(staged_puts(&core, txn).is_empty());
}

/// Rejects a resolve that reads the committed rows alone: it reports key `a`,
/// which the block no longer holds. Mutation: route a block's `ResolveDml` to
/// `execute_columnar_resolve_dml`.
#[test]
fn a_block_resolve_reads_the_staged_rows_and_reports_the_new_key() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx) = make_core_with_dir(dir.path());
    seed(&mut core);
    let txn = TxnId::new(1);
    let staged = stage(&mut core, txn, &[("a", "z", 10, Some(9))]);
    assert_eq!(staged.status, Status::Ok, "{:?}", staged.error_code);

    let filters = zerompk::to_msgpack_vec(&vec![crate::bridge::scan_filter::ScanFilter {
        field: "v".to_string(),
        op: crate::bridge::scan_filter::FilterOp::Eq,
        value: Value::Integer(10),
        clauses: Vec::new(),
        expr: None,
    }])
    .expect("encode filter");
    let mut request = make_default_task().request;
    request.txn_id = Some(txn);
    request.plan = PhysicalPlan::Columnar(ColumnarOp::ResolveDml {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, COLLECTION),
        filters,
        updates: vec![(
            "id".to_string(),
            UpdateValue::Literal(
                nodedb_types::value_to_msgpack(&Value::String("y".into())).expect("literal"),
            ),
        )],
        is_update: true,
        rls_write_check: RlsWriteCheck::NoPolicyApplies,
        system_time: SystemTimeScope::Current,
    });
    let resolved = core.execute(&ExecutionTask::new(request));
    assert_eq!(resolved.status, Status::Ok, "{:?}", resolved.error_code);
    let entries: Vec<ResolvedUpdateEntry> =
        zerompk::from_msgpack(resolved.payload.as_bytes()).expect("decode entries");
    assert_eq!(
        entries,
        vec![(
            Value::String("z".into()),
            row("y", 10),
            None,
            Some(Value::String("y".into())),
        )]
    );
}
