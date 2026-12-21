use super::*;

#[test]
fn active_arms_follow_dispatch_order() {
    let mut arms = ActiveArms::default();
    assert!(arms.claim(RedoArm::Graph, 2).is_ok());
    assert!(arms.claim(RedoArm::Document, 1).is_ok());
    assert!(arms.claim(RedoArm::Document, 3).is_ok());
    assert_eq!(arms.claimed(RedoArm::Document), 4);
    assert_eq!(arms.claimed(RedoArm::Kv), 0);
    assert_eq!(
        arms.active().collect::<Vec<_>>(),
        vec![RedoArm::Document, RedoArm::Graph]
    );
}

#[test]
fn reconstitution_claims_no_op() {
    let mut arms = ActiveArms::default();
    assert!(arms.claim(RedoArm::Reconstitute, 1).is_err());
    assert_eq!(arms.claimed(RedoArm::Reconstitute), 0);
    assert_eq!(arms.active().count(), 0);
}
