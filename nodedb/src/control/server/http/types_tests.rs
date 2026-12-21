use super::*;

#[test]
fn http_query_request_deserializes() {
    let json = r#"{"sql":"SELECT 1"}"#;
    let req: HttpQueryRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.sql, "SELECT 1");
}

#[test]
fn http_query_response_shape() {
    let resp = HttpQueryResponse::ok(vec![serde_json::json!({"id": 1})]);
    let json = serde_json::to_string(&resp).unwrap();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["status"], "ok");
    assert!(v.get("columns").is_none());
    assert!(v["rows"].is_array());
    assert_eq!(v["rows"][0]["id"], 1);

    let with_cols = HttpQueryResponse::with_columns(vec![], Some(vec!["id".into(), "val".into()]));
    let v_cols: serde_json::Value = serde_json::to_value(&with_cols).unwrap();
    assert_eq!(v_cols["columns"], serde_json::json!(["id", "val"]));
    assert_eq!(v_cols["rows"], serde_json::json!([]));
}

#[test]
fn http_error_shape_no_code() {
    let e = HttpError::new("something went wrong");
    let json = serde_json::to_string(&e).unwrap();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["error"], "something went wrong");
    // `code` must be absent when None (skip_serializing_if).
    assert!(v.get("code").is_none());
}

#[test]
fn http_error_shape_with_code() {
    let e = HttpError::with_code("not found", "COLLECTION_NOT_FOUND");
    let json = serde_json::to_string(&e).unwrap();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["error"], "not found");
    assert_eq!(v["code"], "COLLECTION_NOT_FOUND");
}

#[test]
fn http_exchange_key_request_defaults() {
    // All optional fields absent.
    let json = r#"{"scopes":[]}"#;
    let req: HttpExchangeKeyRequest = serde_json::from_str(json).unwrap();
    assert!(req.scopes.is_empty());
    assert!(req.rate_limit_qps.is_none());
    assert!(req.expires_days.is_none());
}

#[test]
fn http_exchange_key_response_shape() {
    let resp = HttpExchangeKeyResponse {
        api_key: "nda_abc".into(),
        auth_user_id: "u1".into(),
        expires_in: 2_592_000,
    };
    let v: serde_json::Value = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["api_key"], "nda_abc");
    assert_eq!(v["auth_user_id"], "u1");
    assert_eq!(v["expires_in"], 2_592_000u64);
}

#[test]
fn http_session_response_shape() {
    let resp = HttpSessionResponse {
        session_id: "nds_xyz".into(),
        expires_in: 3600,
    };
    let v: serde_json::Value = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["session_id"], "nds_xyz");
    assert_eq!(v["expires_in"], 3600u64);
}

#[test]
fn http_crdt_apply_request_deserializes() {
    let json = r#"{"doc_id":"d1","delta":"deadbeef"}"#;
    let req: HttpCrdtApplyRequest = serde_json::from_str(json).unwrap();
    assert_eq!(req.doc_id, "d1");
    assert_eq!(req.delta, "deadbeef");
}

#[test]
fn http_crdt_apply_response_shape() {
    let resp = HttpCrdtApplyResponse::ok("coll".into(), "doc1".into());
    let v: serde_json::Value = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["status"], "ok");
    assert_eq!(v["collection"], "coll");
    assert_eq!(v["doc_id"], "doc1");
}

#[test]
fn http_status_ok_shape() {
    let resp = HttpStatusOk::ok();
    let v: serde_json::Value = serde_json::to_value(&resp).unwrap();
    assert_eq!(v["status"], "ok");
}
