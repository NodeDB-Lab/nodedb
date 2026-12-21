use nodedb_physical::physical_plan::RedoOrigin;

use super::super::super::super::install_refusal_tests as refusal;
use super::super::super::super::stream_validate::tests::{
    LSN, TID, default_task, framed, hold, plain_core,
};
use super::super::super::super::stream_validate::{StreamLimits, StreamValidateInput};
use super::super::super::equivalence_tests::{
    BATCH_BYTES, FILL, digest, install_batched_at, resolved, spread,
};
use super::*;
use crate::bridge::envelope::Status;
use crate::data::executor::enforcement::retention::judged_instant_ms;
use crate::types::Lsn;

#[test]
fn a_job_run_slice_by_slice_matches_run_to_end() {
    let plans = [refusal::kv_predicate_delete()];
    let mut redo = resolved(&plans, refusal::seed_kv);
    redo.ops = spread(std::mem::take(&mut redo.ops));
    let mut collections = nodedb_physical::physical_plan::written_collections(&plans);
    collections.push(FILL.to_string());

    let mut whole = hold(plain_core);
    refusal::seed_kv(&mut whole.core);
    let ran = install_batched_at(&mut whole, &redo, &[], &collections, usize::MAX);
    assert_eq!(ran.status, Status::Ok, "{:?}", ran.error_code);

    let mut stepped = hold(plain_core);
    refusal::seed_kv(&mut stepped.core);
    let reference = stepped.wal.write(&framed(&redo, &[], &[]));
    let marker = reference.marker(None, None, Vec::new()).expect("marker");
    let task = default_task();
    let limits = StreamLimits {
        batch_bytes: BATCH_BYTES,
        spill_threshold: usize::MAX,
    };
    let lsn = Lsn::new(LSN);
    let validated = stepped
        .core
        .validate_redo_stream(&StreamValidateInput {
            task: &task,
            tid: TID,
            marker: &marker,
            reference: &reference,
            origin: RedoOrigin::Commit,
            snapshot: None,
            judged_at_ms: judged_instant_ms(None, task.request.system_ordinal),
            read_period_row: true,
            lsn,
            limits,
        })
        .expect("validate");
    let mut job = StreamInstallJob::open(
        &mut stepped.core,
        StreamInstallInput {
            task: &task,
            tid: TID,
            marker: &marker,
            reference: &reference,
            origin: RedoOrigin::Commit,
            lsn,
            limits,
            permit: None,
            collections: &collections,
        },
        validated,
    )
    .expect("open the job");
    let mut slices = 0_usize;
    let response = loop {
        match job.step(&mut stepped.core, &task).expect("step") {
            StepOutcome::Ran => slices += 1,
            StepOutcome::Done(response) => break response,
        }
    };

    assert_eq!(response.status, ran.status, "{:?}", response.error_code);
    assert!(
        slices > job.arms.len(),
        "the record spans several batches of each arm: {slices} slices"
    );
    assert_eq!(digest(&stepped.core), digest(&whole.core));
    assert!(
        job.step(&mut stepped.core, &task).is_err(),
        "a job that answered runs no later step"
    );
}
