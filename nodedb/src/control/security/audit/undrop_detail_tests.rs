use super::*;

#[test]
fn requested_stage_json_shape() {
    let d = UndropAuditDetail::new("orders", UndropStage::Requested, true);
    let json = d.to_json();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["action"].as_str(), Some("undrop_collection"));
    assert_eq!(v["collection"].as_str(), Some("orders"));
    assert_eq!(v["stage"].as_str(), Some("requested"));
    assert_eq!(v["owner_user_missing"].as_bool(), Some(true));
    assert!(v.get("log_index").is_none());
}

#[test]
fn completed_stage_includes_log_index() {
    let d = UndropAuditDetail::new("orders", UndropStage::Completed, false).with_log_index(42);
    let json = d.to_json();
    let v: serde_json::Value = serde_json::from_str(&json).unwrap();
    assert_eq!(v["stage"].as_str(), Some("completed"));
    assert_eq!(v["log_index"].as_u64(), Some(42));
    assert_eq!(v["owner_user_missing"].as_bool(), Some(false));
}

#[test]
fn roundtrip_preserves_all_fields() {
    let d = UndropAuditDetail::new("orders", UndropStage::Completed, true).with_log_index(7);
    let json = d.to_json();
    let back: UndropAuditDetail = serde_json::from_str(&json).unwrap();
    assert_eq!(back.collection, "orders");
    assert_eq!(back.stage, UndropStage::Completed);
    assert_eq!(back.log_index, Some(7));
    assert!(back.owner_user_missing);
}
