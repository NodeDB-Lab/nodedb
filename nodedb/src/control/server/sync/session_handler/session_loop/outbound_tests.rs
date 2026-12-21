use super::*;

#[test]
fn deltas_queued_after_the_fence_survive_a_resync() {
    let fences = HashMap::from([("orders".to_string(), 10)]);

    assert!(before_fence(&fences, "orders", 9));
    assert!(
        !before_fence(&fences, "orders", 10),
        "queued as the read began"
    );
    assert!(!before_fence(&fences, "orders", 11));
    assert!(
        !before_fence(&fences, "users", 1),
        "another collection has no fence"
    );
}
