use super::*;

#[test]
fn the_lone_payload_is_returned() {
    let picked = pick_single_blob(
        vec![Vec::new(), b"redo".to_vec(), Vec::new()],
        "CalvinResolve",
    )
    .unwrap();
    assert_eq!(picked, b"redo".to_vec());
}

#[test]
fn no_payload_is_empty() {
    let picked = pick_single_blob(vec![Vec::new(), Vec::new()], "CalvinResolve").unwrap();
    assert!(picked.is_empty());
}

#[test]
fn a_second_payload_breaks_the_one_owner_invariant() {
    match pick_single_blob(
        vec![b"a".to_vec(), Vec::new(), b"b".to_vec()],
        "RestoreTenantSnapshot",
    ) {
        Err(crate::Error::Internal { detail }) => {
            assert!(detail.contains("RestoreTenantSnapshot"), "{detail}");
            assert!(detail.contains("2 local cores"), "{detail}");
        }
        other => panic!("expected an invariant error, got {other:?}"),
    }
}

#[test]
fn a_fanned_scoped_plan_names_the_op() {
    match fanned_scoped_plan("StageWrite") {
        crate::Error::Internal { detail } => assert!(detail.contains("StageWrite")),
        other => panic!("expected an internal error, got {other:?}"),
    }
}
