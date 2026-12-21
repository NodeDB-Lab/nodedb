use super::TransactionCmd;
use crate::control::server::shared::session::classify_transaction_cmd;

/// tenant_id values above u32::MAX must parse without error via u64.
#[test]
fn tenant_id_above_u32_max_parses_as_u64() {
    let big = "4294967296"; // u32::MAX + 1
    assert!(big.parse::<u64>().is_ok(), "should parse as u64");
    assert!(big.parse::<u32>().is_err(), "should NOT parse as u32");
}

fn run(sql: &str) -> TransactionCmd {
    let upper = sql.to_uppercase();
    classify_transaction_cmd(&upper, sql)
}

fn is_accept(cmd: TransactionCmd) -> bool {
    matches!(
        cmd,
        TransactionCmd::SetReadOnly
            | TransactionCmd::SetReadWrite
            | TransactionCmd::AcceptIsolation
    )
}

fn rejection_code(cmd: TransactionCmd) -> Option<String> {
    match cmd {
        TransactionCmd::RejectIsolation(msg) => Some(msg),
        _ => None,
    }
}

#[test]
fn set_transaction_read_only() {
    assert!(is_accept(run("SET TRANSACTION READ ONLY")));
    assert!(matches!(
        run("SET TRANSACTION READ ONLY"),
        TransactionCmd::SetReadOnly
    ));
}

#[test]
fn set_transaction_read_write() {
    assert!(matches!(
        run("SET TRANSACTION READ WRITE"),
        TransactionCmd::SetReadWrite
    ));
}

#[test]
fn set_transaction_accepts_every_isolation_level() {
    for level in [
        "SERIALIZABLE",
        "REPEATABLE READ",
        "READ COMMITTED",
        "READ UNCOMMITTED",
    ] {
        assert!(
            matches!(
                run(&format!("SET TRANSACTION ISOLATION LEVEL {level}")),
                TransactionCmd::AcceptIsolation
            ),
            "{level}"
        );
    }
}

#[test]
fn set_session_characteristics_serializable() {
    let sql = "SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE";
    assert!(matches!(run(sql), TransactionCmd::AcceptIsolation));
}

#[test]
fn set_transaction_unknown_isolation_level_is_rejected() {
    let msg = rejection_code(run("SET TRANSACTION ISOLATION LEVEL SNAPSHOT"))
        .expect("expected rejection");
    assert!(msg.contains("unsupported"), "{msg}");
}

#[test]
fn set_transaction_unknown_option() {
    let msg = rejection_code(run("SET TRANSACTION DEFERRABLE"))
        .expect("expected rejection for unknown option");
    assert!(
        msg.contains("unsupported"),
        "message should say unsupported: {msg}"
    );
}
