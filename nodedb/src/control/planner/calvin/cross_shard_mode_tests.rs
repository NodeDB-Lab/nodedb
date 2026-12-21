use super::*;

#[test]
fn default_is_strict() {
    assert_eq!(CrossShardTxnMode::default(), CrossShardTxnMode::Strict);
}
