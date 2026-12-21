use super::StatementRoute;

#[test]
fn a_remote_placement_names_one_vshard() {
    let a = StatementRoute::Remote {
        node_id: 2,
        vshard_id: 1,
    };
    let b = StatementRoute::Remote {
        node_id: 2,
        vshard_id: 5,
    };
    let c = StatementRoute::Remote {
        node_id: 3,
        vshard_id: 1,
    };
    assert!(a.same_target(a));
    assert!(
        !a.same_target(b),
        "two vShards on one node are two requests"
    );
    assert!(!a.same_target(c));
    assert!(!a.same_target(StatementRoute::Local));
    assert!(StatementRoute::Local.same_target(StatementRoute::Local));
}
