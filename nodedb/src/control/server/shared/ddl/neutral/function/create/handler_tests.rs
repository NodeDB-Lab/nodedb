use super::*;

#[test]
fn lite_gets_the_body_of_a_sql_function() {
    let mut stored = StoredFunction::wasm_for_test("f", None, None);
    stored.language = FunctionLanguage::Sql;
    stored.body_sql = "x + 1".into();
    let message = sync_message(&stored).expect("message");
    assert_eq!(message.action, "put");
    let body: serde_json::Value = sonic_rs::from_slice(&message.payload).expect("json");
    assert_eq!(body["body_sql"], "x + 1");
}

/// Lite has no body to run for a WASM function, so it keeps no function at all.
#[test]
fn lite_drops_a_function_replaced_by_wasm() {
    let stored = StoredFunction::wasm_for_test("f", Some("hash".into()), None);
    let message = sync_message(&stored).expect("message");
    assert_eq!(message.action, "delete");
    assert_eq!((message.tenant_id, message.name.as_str()), (1, "f"));
    assert!(message.payload.is_empty());
}
