use super::*;
use crate::control::server::shared::session::{SessionId, SessionStore};

#[test]
fn sorted_index_range_is_routed_on_its_leading_words() {
    assert!(is_sorted_index_range(
        "SELECT * FROM RANGE('scores', 10, 20)"
    ));
    assert!(is_sorted_index_range(
        "select * from range ('scores', 10, 20)"
    ));
    // `BETWEEN` inside a literal argument is data.
    assert!(is_sorted_index_range(
        "SELECT * FROM RANGE('between_scores', 10, 20)"
    ));
    assert!(!is_sorted_index_range(
        "SELECT * FROM RANGE(1, 9) WHERE x BETWEEN 2 AND 3"
    ));
    assert!(!is_sorted_index_range("SELECT * FROM ranges"));
}

#[test]
fn sorted_index_rank_does_not_hijack_window_rank() {
    assert!(is_sorted_index_rank("SELECT RANK('scores', 'alice')"));
    assert!(is_sorted_index_rank("select rank ('scores', 'alice')"));
    // `OVER` / `FROM` inside string literals are data.
    assert!(is_sorted_index_rank("SELECT RANK('from_over', 'over')"));
    assert!(!is_sorted_index_rank(
        "SELECT RANK() OVER (ORDER BY score DESC) FROM players"
    ));
    assert!(!is_sorted_index_rank("SELECT RANK() OVER ()"));
}

#[test]
fn chunk_text_tvf_does_not_hijack_scalar_calls() {
    assert!(is_chunk_text_tvf(
        "SELECT * FROM NDB_CHUNK_TEXT('hello world', 5)"
    ));
    assert!(is_chunk_text_tvf(
        "select *\nfrom ndb_chunk_text ('hello world', 5)"
    ));
    assert!(!is_chunk_text_tvf(
        "SELECT ndb_chunk_text(body, 5) FROM docs"
    ));
    assert!(!is_chunk_text_tvf(
        "SELECT ndb_chunk_text('hello world', 5)"
    ));
}

#[test]
fn convert_is_routed_on_its_leading_words() {
    assert!(is_convert_collection(
        "CONVERT COLLECTION events TO document_strict"
    ));
    assert!(is_convert_collection("CONVERT events TO kv"));
    // `TO` inside a literal is data.
    assert!(!is_convert_collection("CONVERT 'a TO b'"));
}

#[test]
fn crdt_apply_and_merge_are_forbidden_in_active_or_failed_transactions() {
    let sessions = SessionStore::new();
    let addr = "127.0.0.1:5399".parse().expect("test address");
    sessions.ensure_session(addr);
    let ctx = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(&addr),
    };
    assert!(!crdt_apply_forbidden_in_transaction(&ctx));

    sessions.begin(addr).expect("begin");
    assert!(crdt_apply_forbidden_in_transaction(&ctx));
    sessions.fail_transaction(addr);
    assert!(crdt_apply_forbidden_in_transaction(&ctx));

    let error = crdt_transaction_error();
    assert_eq!(error.sqlstate, "25001");
    assert_eq!(
        error.code,
        nodedb_types::error::ErrorCode::ACTIVE_SQL_TRANSACTION
    );
    assert_eq!(
        error.message,
        crate::Error::CrdtApplyForbiddenInTransaction.to_string()
    );
}
