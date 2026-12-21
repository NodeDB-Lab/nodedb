use super::*;

#[tokio::test]
async fn the_stamp_holds_inside_the_scope_only() {
    assert_eq!(effect_stamp(), None);
    let inner = with_effect_stamp(Some(9), async {
        with_effect_stamp(Some(4), async { effect_stamp() }).await;
        tokio::task::yield_now().await;
        effect_stamp()
    })
    .await;
    assert_eq!(inner, Some(9), "a nested scope restores the outer stamp");
    assert_eq!(effect_stamp(), None);
}
