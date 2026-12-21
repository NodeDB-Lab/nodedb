use super::super::conn_scope;
use super::*;

#[tokio::test]
async fn a_raised_notice_is_taken_once_by_the_statement() {
    conn_scope::scoped(async {
        raise("first".into());
        tokio::task::yield_now().await;
        raise("second".into());
        assert_eq!(take(), vec!["first".to_string(), "second".to_string()]);
        assert!(take().is_empty(), "a notice is delivered once");
    })
    .await;
}

#[test]
fn outside_a_connection_scope_nothing_is_taken() {
    raise("unscoped".into());
    assert!(take().is_empty());
}
