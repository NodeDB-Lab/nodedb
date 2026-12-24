// SPDX-License-Identifier: BUSL-1.1

use super::*;
use crate::control::server::shared::session::{SessionId, SessionStore};

#[test]
fn at_version_is_routed_on_the_clause_after_the_collection() {
    assert!(is_select_at_version(
        "SELECT * FROM docs AT VERSION 'ckpt' WHERE id = 'd1'"
    ));
    // The phrase inside a literal is data.
    assert!(!is_select_at_version(
        "SELECT * FROM docs WHERE note = 'AT VERSION 3'"
    ));
    // A column named `at` aliased `version` is no clause.
    assert!(!is_select_at_version("SELECT at version FROM docs"));
}

#[test]
fn analyze_is_routed_on_its_first_word() {
    for upper in ["ANALYZE", "ANALYZE;", "ANALYZE\nDOCS", "ANALYZE DOCS (V)"] {
        assert!(is_analyze(upper), "{upper:?}");
    }
    for upper in ["ANALYZER", "ANALYZE_ALL", "EXPLAIN ANALYZE SELECT 1"] {
        assert!(!is_analyze(upper), "{upper:?}");
    }
}

#[test]
fn restore_is_routed_on_the_clause_after_the_collection() {
    assert!(is_restore_set_version(
        "RESTORE docs SET VERSION = 'ckpt' WHERE id = 'd1'"
    ));
    assert!(!is_restore_set_version("RESTORE DATABASE 'set version'"));
}

#[test]
fn set_vector_metadata_is_routed_on_the_clause_after_the_collection() {
    assert!(is_set_vector_metadata(
        "ALTER COLLECTION docs SET VECTOR METADATA ON emb (model = 'm')"
    ));
    assert!(!is_set_vector_metadata(
        "ALTER COLLECTION docs SET (note = 'SET VECTOR METADATA ON x')"
    ));
}

#[test]
fn vector_index_clauses_are_routed_after_the_target() {
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX ON docs.emb SEAL"),
        Some(VectorIndexClause::Seal)
    );
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX ON docs.emb COMPACT"),
        Some(VectorIndexClause::Compact)
    );
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX ON docs.emb SET (ef_search = 64)"),
        Some(VectorIndexClause::Set)
    );
    // A collection named `seal` sets parameters; it does not seal.
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX ON seal.emb SET (ef_search = 64)"),
        Some(VectorIndexClause::Set)
    );
    // A named index routes on the clause after its target too.
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX idx ON docs SET (m = 32)"),
        Some(VectorIndexClause::Set)
    );
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX idx ON docs.emb SEAL"),
        Some(VectorIndexClause::Seal)
    );
    assert_eq!(
        alter_vector_index_clause("ALTER VECTOR INDEX idx SEAL"),
        None
    );
}

#[test]
fn restore_is_forbidden_in_active_or_failed_transactions() {
    let sessions = SessionStore::new();
    let addr = "127.0.0.1:5400".parse().expect("test address");
    sessions.ensure_session(addr);
    let ctx = DmlTxnCtx {
        sessions: &sessions,
        session_id: SessionId::from(&addr),
    };
    assert!(!restore_forbidden_in_transaction(&ctx));
    sessions.begin(addr).expect("begin");
    assert!(restore_forbidden_in_transaction(&ctx));
    sessions.fail_transaction(addr);
    assert!(restore_forbidden_in_transaction(&ctx));
}
