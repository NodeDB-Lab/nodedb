use super::*;

#[test]
fn sets_the_reserved_marker_bit() {
    let id = calvin_synthetic_txn_id(1, 2, 3).unwrap();
    assert_eq!(id.as_u64() & RESERVED_MARKER, RESERVED_MARKER);
}

#[test]
fn distinct_triples_map_to_distinct_ids() {
    let cases: &[(u64, u32, u32)] = &[
        (0, 0, 0),
        (1, 0, 0),
        (0, 1, 0),
        (0, 0, 1),
        (42, 7, 3),
        (42, 3, 7),
        (7, 42, 3),
        (EPOCH_MAX - 1, POSITION_MAX - 1, VSHARD_MAX - 1),
    ];
    let mut ids = Vec::with_capacity(cases.len());
    for &(epoch, position, vshard) in cases {
        ids.push(calvin_synthetic_txn_id(epoch, position, vshard).unwrap());
    }
    for i in 0..ids.len() {
        for j in (i + 1)..ids.len() {
            assert_ne!(
                ids[i], ids[j],
                "triples {:?} and {:?} collided on {:?}",
                cases[i], cases[j], ids[i]
            );
        }
    }
}

#[test]
fn out_of_range_epoch_is_rejected() {
    assert!(calvin_synthetic_txn_id(EPOCH_MAX, 0, 0).is_err());
}

#[test]
fn out_of_range_position_is_rejected() {
    assert!(calvin_synthetic_txn_id(0, POSITION_MAX, 0).is_err());
}

#[test]
fn out_of_range_vshard_is_rejected() {
    assert!(calvin_synthetic_txn_id(0, 0, VSHARD_MAX).is_err());
}

#[test]
fn boundary_values_are_accepted() {
    assert!(calvin_synthetic_txn_id(EPOCH_MAX - 1, POSITION_MAX - 1, VSHARD_MAX - 1).is_ok());
}
