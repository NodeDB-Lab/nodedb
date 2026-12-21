use super::*;

fn row(key: &str, value: u64) -> (Vec<u8>, Vec<u8>) {
    (key.as_bytes().to_vec(), value.to_le_bytes().to_vec())
}

#[test]
fn a_counter_never_moves_down() {
    let merged = max_u64_rows(&vec![row("global", 9)], &vec![row("global", 4)]).unwrap();
    assert_eq!(merged, vec![row("global", 9)]);
    let merged = max_u64_rows(&vec![row("global", 2)], &vec![row("global", 4)]).unwrap();
    assert_eq!(merged, vec![row("global", 4)]);
}

#[test]
fn next_user_id_keeps_the_higher_and_other_rows_follow_the_image() {
    let local = vec![row("next_user_id", 12), row("stale", 1)];
    let image = vec![row("next_user_id", 7), row("fresh", 2)];
    let merged = merge_metadata(&local, &image).unwrap();
    assert_eq!(merged, vec![row("fresh", 2), row("next_user_id", 12)]);
}

#[test]
fn a_fencing_epoch_never_moves_down() {
    let reg = |epoch: u64| StoredProducerRegistration {
        producer_id: 3,
        current_epoch: epoch,
        tenant_id: 1,
        user_id: 1,
        created_ms: 0,
    };
    let enc = |r: &StoredProducerRegistration| zerompk::to_msgpack_vec(r).unwrap();
    let key = b"lite-a".to_vec();
    let merged = merge_producers(
        &vec![(key.clone(), enc(&reg(5)))],
        &vec![(key.clone(), enc(&reg(2)))],
    )
    .unwrap();
    let kept: StoredProducerRegistration = zerompk::from_msgpack(&merged[0].1).unwrap();
    assert_eq!(kept.current_epoch, 5);
}

#[test]
fn a_peer_binding_keeps_the_lower_producer() {
    let enc = |producer_id: u64| {
        zerompk::to_msgpack_vec(&StoredPeerBinding {
            producer_id,
            bound_ms: 0,
        })
        .unwrap()
    };
    let key = b"peer".to_vec();
    let pending = b"pending".to_vec();
    let merged = merge_peer_bindings(
        &vec![(key.clone(), enc(4)), (pending.clone(), enc(9))],
        &vec![(key.clone(), enc(7))],
    )
    .unwrap();
    assert_eq!(merged, vec![(key, enc(4)), (pending, enc(9))]);
}

#[test]
fn sequence_log_rows_stay_node_local() {
    let local = vec![row("2:1:log:s:10:committed", 1), row("2:1:s", 50)];
    let image = vec![row("2:1:log:s:11:committed", 2), row("2:1:s", 40)];
    let merged = merge_sequence_state(&local, &image).unwrap();
    assert_eq!(
        merged,
        vec![row("2:1:log:s:10:committed", 1), row("2:1:s", 40)]
    );
}
