use super::*;

fn code(reason: &str) -> ErrorCode {
    ErrorCode::RejectedPrevalidation {
        reason: reason.into(),
    }
}

fn reason(verdict: Verdict) -> String {
    match verdict.into_result() {
        Err(ErrorCode::RejectedPrevalidation { reason }) => reason,
        other => panic!("expected a refusal, got {other:?}"),
    }
}

#[test]
fn collections_rank_by_name_then_phase_then_op() {
    let mut verdict = Verdict::default();
    verdict.offer(Rank::Collection("b".into(), Phase::Stateless, 1), code("b"));
    verdict.offer(Rank::Collection("a".into(), Phase::Fold, 0), code("a fold"));
    verdict.offer(
        Rank::Collection("a".into(), Phase::Unique, 9),
        code("a unique"),
    );
    assert!(!verdict.admits_collection("a", Phase::Fold, 3));
    assert!(verdict.admits_collection("a", Phase::Balanced, 7));
    assert!(!verdict.admits_collection("b", Phase::Stateless, 0));
    assert_eq!(reason(verdict), "a unique");
}

#[test]
fn an_earlier_check_outranks_a_later_op_order() {
    let mut verdict = Verdict::default();
    verdict.offer(Rank::KvCheck(0), code("kv-check"));
    verdict.offer(Rank::KvRowImage(0), code("kv"));
    verdict.offer(Rank::DocRowImage(5), code("doc"));
    verdict.offer(Rank::CloneProbe(9), code("probe"));
    verdict.offer(Rank::SnapshotWindow, code("window"));
    assert!(!verdict.admits_collection("a", Phase::Stateless, 0));
    assert_eq!(reason(verdict), "probe");
}

#[test]
fn kv_row_image_outranks_kv_check_which_outranks_arms() {
    let mut check_vs_arms = Verdict::default();
    check_vs_arms.offer(Rank::Arms, code("arms"));
    check_vs_arms.offer(Rank::KvCheck(4), code("kv-check"));
    assert!(check_vs_arms.admits_collection("a", Phase::Stateless, 0));
    assert!(!check_vs_arms.admits(&Rank::Record(0)));
    assert_eq!(reason(check_vs_arms), "kv-check");

    let mut img_vs_check = Verdict::default();
    img_vs_check.offer(Rank::KvCheck(0), code("kv-check"));
    img_vs_check.offer(Rank::KvRowImage(9), code("kv-image"));
    assert_eq!(reason(img_vs_check), "kv-image");
}

#[test]
fn a_tie_keeps_the_first_offer() {
    let mut verdict = Verdict::default();
    verdict.offer(Rank::Arms, code("first"));
    verdict.offer(Rank::Arms, code("second"));
    assert_eq!(reason(verdict), "first");
}
