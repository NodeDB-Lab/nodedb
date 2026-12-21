use super::*;
use crate::control::server::shared::sql_split::split_statements;

fn unwrap(sql: &str, allow: bool) -> Result<StatelessWrapper<'static>, RunnerError> {
    let leaked: &'static str = Box::leak(sql.to_owned().into_boxed_str());
    let stmts: &'static [Statement] = Box::leak(split_statements(leaked).into_boxed_slice());
    unwrap_stateless_txn(leaked, stmts, allow)
}

#[test]
fn unwraps_begin_commit_and_rollback() {
    let w = unwrap(
        "BEGIN; CREATE COLLECTION c; INSERT INTO c VALUES (1); COMMIT",
        true,
    )
    .expect("valid BEGIN..COMMIT");
    assert_eq!(w.wrapper_end, Some(WrapperEnd::Commit));
    assert_eq!(w.statements.len(), 2);
    assert_eq!(w.statements[0].index, 1);
    assert_eq!(w.statements[1].index, 2);

    let rb = unwrap("START TRANSACTION READ ONLY; SELECT 1; ROLLBACK", true)
        .expect("valid START TRANSACTION..ROLLBACK");
    assert_eq!(rb.wrapper_end, Some(WrapperEnd::Rollback));
    assert_eq!(rb.access_mode, Some(AccessMode::ReadOnly));
    assert_eq!(rb.statements.len(), 1);
    assert_eq!(rb.statements[0].index, 1);
}

#[test]
fn refuses_when_policy_disables_stateless_wrapper() {
    let err = unwrap("BEGIN; SELECT 1; COMMIT", false).expect_err("disabled must refuse");
    assert_eq!(err.phase, super::super::error::ErrorPhase::Admission);
    let RunnerCause::Ddl(ddl) = err.into_parts().cause else {
        panic!("expected DdlError");
    };
    assert_eq!(ddl.sqlstate, "0A000");
}

#[test]
fn refuses_unclosed_nested_and_stray_txn_control() {
    for bad in [
        "BEGIN; INSERT INTO t VALUES (1)",
        "BEGIN; SAVEPOINT s1; INSERT INTO t VALUES (1); COMMIT",
        "BEGIN; BEGIN; SELECT 1; COMMIT",
        "INSERT INTO t VALUES (1); COMMIT",
        "INSERT INTO t VALUES (1); BEGIN; SELECT 1; COMMIT",
        "START TRANSACTION DEFERRABLE; SELECT 1; COMMIT",
    ] {
        let err = unwrap(bad, true).unwrap_err();
        let RunnerCause::Ddl(ddl) = err.into_parts().cause else {
            panic!("expected DdlError for {bad}");
        };
        assert_eq!(ddl.sqlstate, "0A000", "{bad}");
    }
}
