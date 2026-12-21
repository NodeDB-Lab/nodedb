use std::sync::Arc;
use std::sync::atomic::Ordering;

use nodedb_raster::ObjectId;

use super::super::test_server::{Mode, serve};
use super::*;
use crate::control::security::egress::resolver::tests::table;
use crate::control::security::egress::{EgressClientOptions, EgressPolicy, egress_client};

const OBJECT: &[u8] = b"0123456789abcdefghij";

fn policy(hosts: &[&str], cidrs: &[&str]) -> Arc<EgressPolicy> {
    let hosts: Vec<String> = hosts.iter().map(|h| (*h).to_string()).collect();
    let cidrs: Vec<String> = cidrs.iter().map(|c| (*c).to_string()).collect();
    Arc::new(EgressPolicy::from_parts(true, &hosts, &cidrs).expect("valid policy"))
}

fn client(policy: Arc<EgressPolicy>, entries: &[(&str, &str)]) -> reqwest::Client {
    egress_client(
        policy,
        table(entries),
        EgressClientOptions {
            timeout: Some(std::time::Duration::from_secs(10)),
            connect_timeout: std::time::Duration::from_secs(5),
            read_timeout: std::time::Duration::from_secs(5),
            max_redirects: 3,
        },
    )
    .expect("client")
}

fn range(start: u64, end: u64) -> ByteRange {
    ByteRange::new(ObjectId(0), start, end)
}

fn local(host: &str, port: u16) -> HttpRange {
    let url: reqwest::Url = format!("http://{host}:{port}/scene.tif?sig=secret")
        .parse()
        .expect("url");
    let client = client(policy(&[host], &["127.0.0.0/8"]), &[(host, "127.0.0.1")]);
    HttpRange::new(client, url, HttpAuth::None)
}

#[tokio::test]
async fn ranges_read_with_the_first_etag_pinned() {
    let (addr, served) = serve(OBJECT.to_vec(), Mode::Ranges).await;
    let http = local("raster.test", addr.port());
    let got = http
        .fetch(&[range(0, 4), range(18, 40)])
        .await
        .expect("reads");
    assert_eq!(got, vec![Some(b"0123".to_vec()), Some(b"ij".to_vec())]);
    let got = http.fetch(&[range(25, 30)]).await.expect("past the end");
    assert_eq!(got, vec![Some(Vec::new())]);
    let again = http.fetch(&[range(4, 6)]).await.expect("pinned read");
    assert_eq!(again, vec![Some(b"45".to_vec())]);
    assert!(served.if_match_seen.load(Ordering::SeqCst) >= 1);
}

#[tokio::test]
async fn an_object_that_changes_mid_load_fails_55000() {
    let (addr, served) = serve(OBJECT.to_vec(), Mode::Ranges).await;
    let http = local("raster.test", addr.port());
    http.fetch(&[range(0, 4)])
        .await
        .expect("first read pins v1");
    served.replace(b"another version of it".to_vec(), "\"v2\"");
    let err = http.fetch(&[range(4, 8)]).await.expect_err("v2 is refused");
    assert_eq!(err.sqlstate(), "55000", "{err}");
    assert!(!err.to_string().contains("secret"), "{err}");
}

#[tokio::test]
async fn a_server_that_ignores_ranges_is_refused() {
    let (addr, _served) = serve(OBJECT.to_vec(), Mode::IgnoreRange).await;
    let http = local("raster.test", addr.port());
    let err = http
        .fetch(&[range(0, 4)])
        .await
        .expect_err("200 is refused");
    assert_eq!(err.sqlstate(), "0A000", "{err}");
}

#[tokio::test]
async fn a_rebound_name_never_reaches_the_private_address() {
    let (addr, served) = serve(OBJECT.to_vec(), Mode::Ranges).await;
    // http is allowed for the host, but no CIDR admits loopback.
    let client = client(
        policy(&["rebind.test"], &[]),
        &[("rebind.test", "127.0.0.1")],
    );
    let url = format!("http://rebind.test:{}/scene.tif", addr.port())
        .parse()
        .expect("url");
    let http = HttpRange::new(client, url, HttpAuth::None);
    let err = http.fetch(&[range(0, 4)]).await.expect_err("refused");
    assert_eq!(err.sqlstate(), "42501", "{err}");
    assert_eq!(served.requests.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_redirect_to_an_ip_literal_is_refused() {
    let (addr, served) = serve(OBJECT.to_vec(), Mode::Redirect).await;
    *served.location.lock().unwrap_or_else(|p| p.into_inner()) =
        format!("http://127.0.0.1:{}/scene.tif", addr.port());
    let http = local("raster.test", addr.port());
    let err = http.fetch(&[range(0, 4)]).await.expect_err("hop refused");
    assert_eq!(err.sqlstate(), "42501", "{err}");
    assert_eq!(served.requests.load(Ordering::SeqCst), 1);
}

#[test]
fn a_sas_signature_joins_the_query_and_never_the_name() {
    let url: reqwest::Url = "https://acct.blob.example/c/a.tif?x=1"
        .parse()
        .expect("url");
    assert_eq!(display_name(&url), "https://acct.blob.example/c/a.tif");
    let signed = with_sas(url, "?sv=1&sig=abc");
    assert_eq!(signed.query(), Some("x=1&sv=1&sig=abc"));
    assert_eq!(parse_content_range("bytes 0-3/20"), Some((0, 3, 20)));
    assert_eq!(parse_content_range("bytes 0-3/*"), None);
}
