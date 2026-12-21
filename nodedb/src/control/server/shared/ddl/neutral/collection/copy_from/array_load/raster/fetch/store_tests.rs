use std::sync::atomic::Ordering;

use nodedb_raster::ObjectId;

use super::super::test_server::{Mode, serve};
use super::*;
use crate::control::security::egress::resolver::tests::table;
use crate::control::security::egress::{EgressClientOptions, egress_client};

const OBJECT: &[u8] = b"0123456789abcdefghij";

fn http_policy() -> Arc<EgressPolicy> {
    Arc::new(
        EgressPolicy::from_parts(true, &["s3.test".into()], &["127.0.0.0/8".into()])
            .expect("valid policy"),
    )
}

fn client(policy: Arc<EgressPolicy>) -> reqwest::Client {
    egress_client(
        policy,
        table(&[("s3.test", "127.0.0.1")]),
        EgressClientOptions {
            timeout: Some(std::time::Duration::from_secs(10)),
            connect_timeout: std::time::Duration::from_secs(5),
            read_timeout: std::time::Duration::from_secs(5),
            max_redirects: 0,
        },
    )
    .expect("client")
}

fn target(endpoint: String) -> S3Target {
    S3Target {
        bucket: "bucket".into(),
        key: "scene.tif".into(),
        region: "us-east-1".into(),
        endpoint: Some(endpoint),
        keys: None,
        requester_pays: false,
    }
}

fn range(start: u64, end: u64) -> ByteRange {
    ByteRange::new(ObjectId(0), start, end)
}

#[tokio::test]
async fn an_allow_listed_http_endpoint_reads_and_pins_the_object() {
    let (addr, served) = serve(OBJECT.to_vec(), Mode::Ranges).await;
    let policy = http_policy();
    let store = ObjectStoreRange::new(
        client(Arc::clone(&policy)),
        target(format!("http://s3.test:{}", addr.port())),
        &policy,
    )
    .expect("an allow-listed http endpoint");
    let got = store.fetch(&[range(0, 4)]).await.expect("reads");
    assert_eq!(got, vec![Some(b"0123".to_vec())]);
    let past = store.fetch(&[range(25, 30)]).await.expect("past the end");
    assert_eq!(past, vec![Some(Vec::new())]);
    served.replace(b"another version of it".to_vec(), "\"v2\"");
    let err = store
        .fetch(&[range(4, 8)])
        .await
        .expect_err("v2 is refused");
    assert_eq!(err.sqlstate(), "55000", "{err}");
    assert!(served.if_match_seen.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn an_endpoint_the_policy_refuses_at_copy_time_sends_nothing() {
    let (addr, served) = serve(OBJECT.to_vec(), Mode::Ranges).await;
    // The credential's endpoint passed a policy that allowed http; the
    // policy at COPY time does not.
    let strict = Arc::new(EgressPolicy::strict());
    for endpoint in [
        format!("http://s3.test:{}", addr.port()),
        format!("https://127.0.0.1:{}", addr.port()),
        "not a url".to_string(),
    ] {
        let err = ObjectStoreRange::new(client(Arc::clone(&strict)), target(endpoint), &strict)
            .err()
            .expect("refused");
        assert_eq!(err.sqlstate(), "42501", "{err}");
    }
    assert_eq!(served.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn bucket_region_preserves_egress_refusal_sqlstate() {
    let strict = Arc::new(EgressPolicy::strict());
    let client = egress_client(
        strict,
        table(&[("private-bucket.s3.amazonaws.com", "127.0.0.1")]),
        EgressClientOptions {
            timeout: Some(std::time::Duration::from_secs(10)),
            connect_timeout: std::time::Duration::from_secs(5),
            read_timeout: std::time::Duration::from_secs(5),
            max_redirects: 0,
        },
    )
    .expect("client");
    let err = bucket_region(&client, "private-bucket")
        .await
        .expect_err("strict policy refuses loopback s3 HEAD");
    assert_eq!(err.sqlstate(), "42501", "{err}");
}
