use super::*;

#[test]
fn slots_are_dense_and_bounded_by_core_count() {
    let beats = CoreHeartbeats::new(3);
    assert_eq!(beats.len(), 3);
    assert!(beats.slot(2).is_some());
    assert!(beats.slot(3).is_none());
}

#[test]
fn sampling_reads_back_what_cores_incremented() {
    let beats = CoreHeartbeats::new(2);
    if let Some(slot) = beats.slot(1) {
        slot.fetch_add(5, Ordering::Relaxed);
    }
    let mut sample = vec![99u64; 7];
    beats.sample_into(&mut sample);
    assert_eq!(sample, vec![0, 5]);
}
