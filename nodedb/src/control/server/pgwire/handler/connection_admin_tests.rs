use super::*;

#[test]
fn parser_accepts_only_exact_decimal_ids() {
    let parsed = parse_kill("KILL CONNECTION '42'")
        .and_then(|result| result.ok())
        .map(ConnectionId::get);
    assert_eq!(parsed, Some(42));
    assert_eq!(parse_kill("KILL CONNECTION 0"), Some(Err(())));
    assert_eq!(
        parse_kill("KILL CONNECTION 18446744073709551616"),
        Some(Err(()))
    );
    assert_eq!(parse_kill("KILL CONNECTION 127.0.0.1:5432"), Some(Err(())));
    assert_eq!(parse_kill("KILL CONNECTION 2 trailing"), Some(Err(())));
    assert_eq!(parse_kill("KILL CONNECTION \"42\""), Some(Err(())));
    assert_eq!(parse_kill("KILL CONNECTION ４２"), Some(Err(())));
    assert_eq!(parse_kill("SELECT 1"), None);
}
