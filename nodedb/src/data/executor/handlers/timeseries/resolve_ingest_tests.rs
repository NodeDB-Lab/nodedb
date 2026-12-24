use nodedb_physical::physical_plan::{
    CheckConstraintWire, CheckMembershipWire, TimeseriesOp, TimeseriesResolve,
};
use nodedb_types::{DatabaseId, QualifiedCollection, ReturningColumns, ReturningSpec};

use super::StampedIngest;
use crate::bridge::envelope::Status;
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::core_loop::tests::{make_core_with_dir, make_default_task};
use crate::data::executor::enforcement::check_constraint::CompiledCheckConstraint;
use crate::engine::document::store::CollectionConfig;
use crate::engine::timeseries::resolved_ingest::ResolvedTsBatch;

/// Two rows among two comment lines and a blank line.
const COMMENTED: &[u8] = b"# first note\n\
    metrics,host=a value=1 1000000000\n\
    \n  # second note\n\
    metrics,host=b value=2 2000000000\n";

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "metrics")
}

fn commented_ingest(returning: Option<ReturningSpec>) -> TimeseriesResolve {
    TimeseriesResolve {
        ingest: TimeseriesOp::Ingest {
            collection: collection(),
            payload: COMMENTED.to_vec(),
            format: "ilp".to_owned(),
            wal_lsn: None,
            surrogates: Vec::new(),
            provenance: None,
            rls_write_check: nodedb_types::RlsWriteCheck::NoPolicyApplies,
            returning,
            rls_filters: Vec::new(),
        },
        base: None,
        subquery_checks_judged: false,
    }
}

/// The resolved rows of `resolve`, which must succeed.
fn resolved_rows(core: &mut CoreLoop, resolve: &TimeseriesResolve) -> ResolvedTsBatch {
    let task = make_default_task();
    let response = core.execute_timeseries_resolve_ingest(&task, resolve);
    assert_eq!(response.status, Status::Ok, "{:?}", response.error_code);
    ResolvedTsBatch::from_bytes(response.payload.as_bytes()).expect("resolved batch")
}

/// A comment line is not a row: the stamped lines and the resolved rows
/// count the two rows only.
#[test]
fn a_batch_with_comment_lines_ingests_its_rows_only() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let task = make_default_task();
    let collection = collection();
    let lines = core
        .stamped_ingest_lines(StampedIngest {
            database_id: task.request.database_id,
            tid: task.request.tenant_id,
            collection: collection.as_str(),
            payload: COMMENTED,
            format: "ilp",
            now_ms: 1_000,
        })
        .expect("stamped lines");
    assert_eq!(
        lines,
        vec![
            "metrics,host=a value=1 1000000000".to_string(),
            "metrics,host=b value=2 2000000000".to_string(),
        ]
    );
    let batch = resolved_rows(&mut core, &commented_ingest(None));
    assert_eq!((batch.rows.len(), batch.rejected), (2, 0));
}

/// A `RETURNING` ingest takes every row or none. Its comment lines are
/// not rows, so they never count as rejected rows.
#[test]
fn a_returning_ingest_with_comment_lines_is_not_rejected() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    let returning = ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    };
    let batch = resolved_rows(&mut core, &commented_ingest(Some(returning)));
    assert_eq!((batch.rows.len(), batch.rejected), (2, 0));
}

/// A subquery `CHECK` that no value of `metrics.value` passes.
fn add_subquery_check(core: &mut CoreLoop) {
    let mut config = CollectionConfig::new("metrics");
    config.check_constraints = CompiledCheckConstraint::compile_all(&[CheckConstraintWire {
        name: "known_value".into(),
        check_sql: "NEW.value IN (SELECT q FROM allowed)".into(),
        membership: Some(CheckMembershipWire {
            operand_sql: "value".into(),
            negated: false,
        }),
    }]);
    let tenant_id = make_default_task().request.tenant_id;
    let key = (DatabaseId::DEFAULT, tenant_id, "metrics".to_string());
    core.doc_configs.insert(key, config);
}

/// The resolve of a commit meets rows their stage judged. Wrong outcome: the
/// commit refuses every row. Mutation that turns it red: ignore
/// `subquery_checks_judged`.
#[test]
fn a_judged_batch_resolves_against_a_subquery_check() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    add_subquery_check(&mut core);
    let mut resolve = commented_ingest(None);
    resolve.subquery_checks_judged = true;
    assert_eq!(resolved_rows(&mut core, &resolve).rows.len(), 2);
}

/// Wrong outcome: rows no stage judged are stored. Also holds after a judged
/// resolve, which must not leave its mode behind.
#[test]
fn an_unjudged_batch_is_refused_by_a_subquery_check() {
    let dir = tempfile::tempdir().expect("tempdir");
    let (mut core, _tx, _rx): (CoreLoop, _, _) = make_core_with_dir(dir.path());
    add_subquery_check(&mut core);
    let mut judged = commented_ingest(None);
    judged.subquery_checks_judged = true;
    resolved_rows(&mut core, &judged);
    let task = make_default_task();
    let refused = core.execute_timeseries_resolve_ingest(&task, &commented_ingest(None));
    assert_eq!(refused.status, Status::Error);
}
