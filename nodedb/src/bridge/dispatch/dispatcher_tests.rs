use super::*;
use crate::bridge::dispatch::test_requests::make_request_for_db;

fn stage(dispatcher: &mut Dispatcher, core: usize, db: u64, req_id: u64) {
    dispatcher.cores[core]
        .wfq
        .try_enqueue(db, make_request_for_db(0, db, req_id))
        .unwrap();
}

#[test]
fn queue_depths_sum_across_cores_and_clear_when_drained() {
    let (mut dispatcher, _data_sides) = Dispatcher::new(2, 64);
    assert!(dispatcher.database_queue_depths().is_empty());

    stage(&mut dispatcher, 0, 1, 1);
    stage(&mut dispatcher, 0, 1, 2);
    stage(&mut dispatcher, 1, 1, 3);
    stage(&mut dispatcher, 1, 2, 4);

    let depths = dispatcher.database_queue_depths();
    assert_eq!(depths.len(), 2);
    assert_eq!(depths[&DatabaseId::new(1)], 3);
    assert_eq!(depths[&DatabaseId::new(2)], 1);

    for channel in &mut dispatcher.cores {
        channel.wfq.drain();
    }
    assert!(dispatcher.database_queue_depths().is_empty());
}
