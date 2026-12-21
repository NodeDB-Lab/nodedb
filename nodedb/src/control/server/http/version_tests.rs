use super::*;
use axum::body::Body;
use axum::http::Response as HttpResponse;

#[tokio::test]
async fn stamp_inserts_vendor_content_type() {
    let response = HttpResponse::builder()
        .body(Body::empty())
        .expect("valid response");
    let stamped = stamp_content_type(response).await;
    let ct = stamped
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .expect("Content-Type header must be present after stamp");
    assert_eq!(
        ct.to_str().unwrap(),
        CONTENT_TYPE_V1,
        "stamped Content-Type must match the v1 vendor constant"
    );
}

#[tokio::test]
async fn stamp_overwrites_existing_content_type() {
    let response = HttpResponse::builder()
        .header(axum::http::header::CONTENT_TYPE, "application/json")
        .body(Body::empty())
        .expect("valid response");
    let stamped = stamp_content_type(response).await;
    let ct = stamped
        .headers()
        .get(axum::http::header::CONTENT_TYPE)
        .expect("Content-Type header must be present");
    assert_eq!(ct.to_str().unwrap(), CONTENT_TYPE_V1);
}
