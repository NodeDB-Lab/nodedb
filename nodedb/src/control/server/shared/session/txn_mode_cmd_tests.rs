use super::*;

#[test]
fn distinguishes_transaction_from_session_characteristics() {
    assert_eq!(
        parse_transaction_cmd_sql("SET TRANSACTION READ ONLY"),
        Some((false, TransactionCmd::SetReadOnly))
    );
    assert_eq!(
        parse_transaction_cmd_sql("set session characteristics as transaction read only"),
        Some((true, TransactionCmd::SetReadOnly))
    );
    assert_eq!(
        parse_transaction_cmd_sql("SET SESSION CHARACTERISTICS AS TRANSACTION READ WRITE"),
        Some((true, TransactionCmd::SetReadWrite))
    );
    assert_eq!(
        parse_transaction_cmd_sql("SET default_transaction_read_only = on"),
        None
    );
}
