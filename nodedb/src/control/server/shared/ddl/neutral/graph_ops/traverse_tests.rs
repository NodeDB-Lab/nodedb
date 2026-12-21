use super::check_graph_depth_against_limit;

#[test]
fn tenant_graph_depth_under_bound_succeeds() {
    assert!(check_graph_depth_against_limit(5, 10, "DEPTH").is_ok());
    assert!(check_graph_depth_against_limit(10, 10, "DEPTH").is_ok());
}

#[test]
fn tenant_graph_depth_exceeded_rejected() {
    let err = check_graph_depth_against_limit(11, 10, "DEPTH")
        .expect_err("depth > limit must be rejected");
    assert!(
        err.message.contains("11"),
        "error must include the requested depth"
    );
    assert!(err.message.contains("10"), "error must include the limit");
}

#[test]
fn tenant_graph_depth_zero_means_unlimited() {
    assert!(check_graph_depth_against_limit(usize::MAX, 0, "DEPTH").is_ok());
    assert!(check_graph_depth_against_limit(99999, 0, "MAX_DEPTH").is_ok());
}
