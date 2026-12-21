use super::*;

#[tokio::test]
async fn every_core_answers_in_core_order() {
    let captures = std::sync::Arc::new(RetryStoreCaptures::for_cores(2));
    let serving = std::sync::Arc::clone(&captures);
    let consumers = tokio::spawn(async move {
        loop {
            for core_id in 0..2 {
                for reply in serving.take_for_core(core_id) {
                    let image = (core_id == 1).then(|| vec![core_id as u8]);
                    let _ = reply.send(Ok(image));
                }
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    });
    let images = captures.capture_all(Duration::from_secs(5)).await.unwrap();
    consumers.abort();
    assert_eq!(images, vec![(0, None), (1, Some(vec![1]))]);
}

#[tokio::test]
async fn a_silent_consumer_times_out() {
    let captures = RetryStoreCaptures::for_cores(1);
    assert!(
        captures
            .capture_all(Duration::from_millis(20))
            .await
            .is_err()
    );
}
