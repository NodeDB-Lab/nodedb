use super::*;

#[test]
fn duration_parse() {
    assert_eq!(Duration::parse("5m"), Some(Duration(300_000)));
    assert_eq!(Duration::parse("1h"), Some(Duration(3_600_000)));
    assert_eq!(Duration::parse("1h30m"), Some(Duration(5_400_000)));
    assert_eq!(Duration::parse("300s"), Some(Duration(300_000)));
    assert_eq!(Duration::parse("1d"), Some(Duration(86_400_000)));
    assert_eq!(Duration::parse("1w"), Some(Duration(604_800_000)));
}

#[test]
fn binop_precedence() {
    assert!(BinOp::Mul.precedence() > BinOp::Add.precedence());
    assert!(BinOp::Pow.precedence() > BinOp::Mul.precedence());
    assert!(BinOp::Add.precedence() > BinOp::Eq.precedence());
    assert!(BinOp::Eq.precedence() > BinOp::And.precedence());
    assert!(BinOp::And.precedence() > BinOp::Or.precedence());
}
