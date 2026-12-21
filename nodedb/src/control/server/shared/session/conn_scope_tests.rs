use super::super::{audit_context, ddl_buffer};
use super::*;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn both_slots_are_installed_and_survive_migration() {
    scoped(async {
        ddl_buffer::activate();
        let _audit = audit_context::AuditScope::new(AuditCtx {
            auth_user_id: "1".into(),
            auth_user_name: "alice".into(),
            sql_text: "CREATE COLLECTION x".into(),
        });
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert!(ddl_buffer::is_active());
        assert!(audit_context::current().is_some());
    })
    .await;
}

/// A system transaction inside a client transaction buffers its DDL on
/// its own. The client's buffer is untouched when the body's ends.
#[tokio::test]
async fn a_system_txn_scope_owns_its_ddl_buffer() {
    scoped(async {
        ddl_buffer::activate();
        let before = ddl_buffer::buffer_len();
        scoped_system_txn(async {
            assert!(!ddl_buffer::is_active(), "the body starts with no buffer");
            ddl_buffer::activate();
            assert!(ddl_buffer::take().is_some());
        })
        .await;
        assert!(ddl_buffer::is_active(), "the client's buffer survives");
        assert_eq!(ddl_buffer::buffer_len(), before);
    })
    .await;
}

#[tokio::test]
async fn slots_are_absent_outside_the_scope() {
    assert!(!ddl_buffer::is_active());
    assert!(audit_context::current().is_none());
}
