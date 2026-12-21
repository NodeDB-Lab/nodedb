use super::*;

fn labels(names: &[&str]) -> Vec<String> {
    names.iter().map(|n| n.to_string()).collect()
}

#[test]
fn each_node_restores_on_its_home_with_its_history() {
    let homed = label_units(
        7,
        vec![(1, 7, "alice".into(), labels(&["Admin"]))],
        vec![
            (1, 7, "alice".into(), 200, labels(&["Admin"])),
            (1, 7, "alice".into(), 100, labels(&["Person"])),
            (1, 7, "bob".into(), 150, labels(&[])),
        ],
    )
    .expect("units");
    let alice = &homed[&VShardId::from_key(b"alice")]
        .iter()
        .find(|n| n.node_id == "alice")
        .expect("alice restores on her home");
    assert_eq!(
        alice.versions,
        vec![(100, labels(&["Person"])), (200, labels(&["Admin"]))]
    );
    assert_eq!(alice.current, labels(&["Admin"]));
    let bob = &homed[&VShardId::from_key(b"bob")]
        .iter()
        .find(|n| n.node_id == "bob")
        .expect("bob restores on his home");
    assert!(bob.current.is_empty());
    assert!(
        label_units(7, vec![(1, 8, "x".into(), labels(&["L"]))], Vec::new()).is_err(),
        "another tenant's labels are refused"
    );
}
