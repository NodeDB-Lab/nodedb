use super::*;

#[tokio::test]
async fn scope_returns_the_noted_database() {
    let (_, noted) = scope(async { note(DatabaseId::DEFAULT) }).await;
    assert_eq!(noted, Some(DatabaseId::DEFAULT));
}

#[tokio::test]
async fn scope_without_admission_returns_none() {
    let (_, noted) = scope(async {}).await;
    assert_eq!(noted, None);
}

#[test]
fn note_outside_a_scope_is_a_no_op() {
    note(DatabaseId::DEFAULT);
}
