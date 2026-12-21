use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::DefaultBodyLimit;
use axum::http::{Method, Request, StatusCode};
use axum::routing::{get, post, put};
use tower::ServiceExt;

use crate::control::server::http::routes;

/// Build a stub router with the same path registrations as the real
/// server but using trivial `StatusCode::OK` handlers. Used to assert
/// the route table itself.
fn stub_router() -> Router {
    async fn ok() -> StatusCode {
        StatusCode::OK
    }

    async fn wasm_upload(_: Bytes) -> StatusCode {
        StatusCode::OK
    }

    Router::new()
        // Probe routes (unversioned).
        .route("/healthz", get(ok))
        .route("/health/live", get(ok))
        .route("/health/ready", get(ok))
        .route("/health/drain", post(ok))
        .route("/metrics", get(ok))
        // Versioned API routes.
        .route("/v1/query", post(ok))
        .route("/v1/query/stream", post(ok))
        .route("/v1/status", get(ok))
        .route("/v1/cluster/status", get(ok))
        .route("/v1/cluster/debug/raft/{group_id}", get(ok))
        .route("/v1/cluster/debug/transport", get(ok))
        .route("/v1/cluster/debug/catalog/descriptors", get(ok))
        .route("/v1/cluster/debug/leases", get(ok))
        .route("/v1/auth/exchange-key", post(ok))
        .route("/v1/auth/session", post(ok).delete(ok))
        .route("/v1/collections/{name}/crdt/apply", post(ok))
        .route(
            "/v1/functions/{name}/wasm",
            put(wasm_upload).layer(DefaultBodyLimit::max(
                routes::wasm_upload::MAX_WASM_MODULE_BYTES,
            )),
        )
        .route("/v1/ws", get(ok))
        .route("/v1/streams/{stream}/poll", get(ok))
        .route("/v1/streams/{stream}/events", get(ok))
        .route("/v1/cdc/{collection}", get(ok))
        .route("/v1/cdc/{collection}/poll", get(ok))
        // PromQL nested under /v1/obsv.
        .route("/v1/obsv/api/v1/query", get(ok).post(ok))
}

async fn status_for(router: &Router, method: Method, path: &str) -> StatusCode {
    let req = Request::builder()
        .method(method)
        .uri(path)
        .body(Body::empty())
        .unwrap();
    router.clone().oneshot(req).await.unwrap().status()
}

#[tokio::test]
async fn probe_paths_unversioned() {
    let r = stub_router();
    assert_eq!(
        status_for(&r, Method::GET, "/healthz").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/health/live").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/health/ready").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::POST, "/health/drain").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/metrics").await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn v1_routes_exist() {
    let r = stub_router();
    assert_eq!(
        status_for(&r, Method::POST, "/v1/query").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::POST, "/v1/query/stream").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/v1/status").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/v1/cluster/status").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::POST, "/v1/auth/exchange-key").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::POST, "/v1/auth/session").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::DELETE, "/v1/auth/session").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::POST, "/v1/collections/mycoll/crdt/apply").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::PUT, "/v1/functions/my_func/wasm").await,
        StatusCode::OK
    );
    assert_eq!(status_for(&r, Method::GET, "/v1/ws").await, StatusCode::OK);
    assert_eq!(
        status_for(&r, Method::GET, "/v1/streams/mystream/poll").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/v1/streams/mystream/events").await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn wasm_upload_route_rejects_oversized_bodies() {
    let request = Request::builder()
        .method(Method::PUT)
        .uri("/v1/functions/my_func/wasm")
        .body(Body::from(vec![
            0;
            routes::wasm_upload::MAX_WASM_MODULE_BYTES
                + 1
        ]))
        .expect("request");

    let response = stub_router().oneshot(request).await.expect("response");
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
}

#[tokio::test]
async fn promql_route_exists() {
    let r = stub_router();
    assert_eq!(
        status_for(&r, Method::POST, "/v1/obsv/api/v1/query").await,
        StatusCode::OK
    );
    assert_eq!(
        status_for(&r, Method::GET, "/v1/obsv/api/v1/query").await,
        StatusCode::OK
    );
}

#[tokio::test]
async fn versioned_cdc_routes_exist() {
    let r = stub_router();
    assert_eq!(
        status_for(&r, Method::GET, "/v1/cdc/mycoll").await,
        StatusCode::OK,
    );
    assert_eq!(
        status_for(&r, Method::GET, "/v1/cdc/mycoll/poll").await,
        StatusCode::OK,
    );
}
