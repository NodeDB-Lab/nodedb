use super::super::conn_scope;
use super::*;

fn ctx(user: &str, sql: &str) -> AuditCtx {
    AuditCtx {
        auth_user_id: user.into(),
        auth_user_name: user.into(),
        sql_text: sql.into(),
    }
}

#[tokio::test]
async fn no_context_by_default() {
    conn_scope::scoped(async {
        assert!(current().is_none());
    })
    .await;
}

#[test]
fn outside_any_scope_is_inert() {
    assert!(current().is_none());
    let _g = AuditScope::new(ctx("alice", "CREATE COLLECTION x"));
    assert!(current().is_none());
}

#[tokio::test]
async fn scope_installs_and_clears() {
    conn_scope::scoped(async {
        {
            let _g = AuditScope::new(ctx("alice", "CREATE COLLECTION x"));
            let seen = current().expect("scope sets context");
            assert_eq!(seen.auth_user_name, "alice");
            assert_eq!(seen.sql_text, "CREATE COLLECTION x");
        }
        assert!(current().is_none());
    })
    .await;
}

#[tokio::test]
async fn inner_scope_shadows_and_restores_outer() {
    conn_scope::scoped(async {
        {
            let _outer = AuditScope::new(ctx("root", "outer"));
            {
                let _inner = AuditScope::new(ctx("bob", "inner"));
                assert_eq!(
                    current().expect("inner scope sets context").auth_user_name,
                    "bob"
                );
            }
            // `EXECUTE` runs its prepared body inside the outer
            // statement's scope, which resumes once the body ends.
            assert_eq!(current().expect("outer scope restored").sql_text, "outer");
        }
        assert!(current().is_none());
    })
    .await;
}

/// A session-less request has no connection future, so its request wrapper
/// supplies the slots the audit context lives in.
#[tokio::test]
async fn a_session_less_request_keeps_its_context() {
    super::super::read_scope::with_request_consistency(
        crate::types::ReadConsistency::Strong,
        async {
            let _g = AuditScope::new(ctx("alice", "CREATE ARRAY a"));
            tokio::task::yield_now().await;
            assert_eq!(
                current().expect("the request has slots").sql_text,
                "CREATE ARRAY a"
            );
        },
    )
    .await;
}

#[test]
fn a_secret_bearing_statement_records_redacted_text() {
    let identity = AuthenticatedIdentity::new_internal_service(
        1,
        "root",
        crate::types::TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    );
    let ctx = AuditCtx::for_statement(
        &identity,
        "CREATE CREDENTIAL c (TYPE 'bearer', TOKEN 'tok-secret')",
    );
    assert!(!ctx.sql_text.contains("tok-secret"), "{}", ctx.sql_text);
    let ctx = AuditCtx::for_statement(&identity, "ALTER USER bob SET PASSWORD 'pw-secret'");
    assert!(!ctx.sql_text.contains("pw-secret"), "{}", ctx.sql_text);
    let ctx = AuditCtx::for_statement(&identity, "CREATE COLLECTION a");
    assert_eq!(ctx.sql_text, "CREATE COLLECTION a");
}

/// The context must survive a worker-thread hop: the statement handler
/// awaits `execute_sql` between installing the scope and proposing DDL.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn context_survives_worker_thread_migration() {
    conn_scope::scoped(async {
        let _g = AuditScope::new(ctx("alice", "CREATE COLLECTION x"));
        for _ in 0..64 {
            tokio::task::yield_now().await;
        }
        assert_eq!(
            current().expect("context survives the hop").auth_user_name,
            "alice"
        );
    })
    .await;
}
