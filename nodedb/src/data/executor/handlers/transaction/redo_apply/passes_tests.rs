use nodedb_physical::physical_plan::RedoOrigin;

use super::*;

fn refusal(arm: RedoArm, batch: u32, reason: &str) -> ArmError {
    ArmError {
        arm,
        batch,
        code: ErrorCode::RejectedPrevalidation {
            reason: reason.into(),
        },
    }
}

fn refused_reason(batches: ValidateBatches) -> String {
    match batches.finish(0) {
        Err(PassRefusal::Invalid(ErrorCode::RejectedPrevalidation { reason })) => reason,
        Err(other) => panic!("expected a validate refusal, got {:?}", other.into_code()),
        Ok(_) => panic!("expected a validate refusal"),
    }
}

/// A later batch's error of an earlier arm ranks first: a whole-record
/// pass runs that arm over every sub-record before the next arm runs.
#[test]
fn an_earlier_arm_ranks_before_an_earlier_batch() {
    let mut batches = ValidateBatches::open(&[], RedoOrigin::Commit);
    batches.rank(refusal(RedoArm::Kv, 0, "kv in batch one"));
    batches.rank(refusal(RedoArm::Document, 1, "document in batch two"));
    batches.rank(refusal(RedoArm::Timeseries, 2, "timeseries in batch three"));
    assert_eq!(refused_reason(batches), "document in batch two");
}

/// Within one arm, the earlier batch holds the earlier sub-record.
#[test]
fn a_tie_keeps_the_earlier_batch() {
    let mut batches = ValidateBatches::open(&[], RedoOrigin::Commit);
    batches.rank(refusal(RedoArm::Document, 0, "batch one"));
    batches.rank(refusal(RedoArm::Document, 1, "batch two"));
    assert_eq!(refused_reason(batches), "batch one");
}

/// The batch index decides between two errors of one arm, whatever
/// order they reach the ranking in.
#[test]
fn an_earlier_batch_ranks_first_in_one_arm() {
    let mut batches = ValidateBatches::open(&[], RedoOrigin::Commit);
    batches.rank(refusal(RedoArm::Document, 3, "batch four"));
    batches.rank(refusal(RedoArm::Document, 1, "batch two"));
    assert_eq!(refused_reason(batches), "batch two");
}

/// A pass with no error refuses a record its arms did not claim whole.
#[test]
fn an_unclaimed_sub_record_refuses_the_record() {
    let batches = ValidateBatches::open(&[], RedoOrigin::Commit);
    assert!(batches.finish(0).is_ok());
    let batches = ValidateBatches::open(&[], RedoOrigin::Commit);
    assert!(matches!(
        batches.finish(1),
        Err(PassRefusal::Invalid(
            ErrorCode::RejectedPrevalidation { .. }
        ))
    ));
}
