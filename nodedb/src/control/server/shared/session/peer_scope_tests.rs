use super::*;

#[tokio::test]
async fn the_scope_names_its_client_and_ends_with_it() {
    assert_eq!(current(), None);
    let addr: IpAddr = "10.1.2.3".parse().expect("ip");
    scoped(addr, async {
        tokio::task::yield_now().await;
        assert_eq!(current(), Some(addr));
    })
    .await;
    assert_eq!(current(), None);
}

#[tokio::test]
async fn a_mapped_v4_address_reads_back_as_v4() {
    let mapped: IpAddr = "::ffff:10.1.2.3".parse().expect("ip");
    scoped(mapped, async {
        assert_eq!(current(), Some("10.1.2.3".parse().expect("ip")));
    })
    .await;
}
