use super::*;

#[test]
fn each_plan_keeps_one_transcript() {
    let transcripts = TxnTranscripts::default();
    assert!(Arc::ptr_eq(&transcripts.plan(2), &transcripts.plan(2)));
    assert!(!Arc::ptr_eq(&transcripts.plan(2), &transcripts.plan(3)));
}
