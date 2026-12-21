use super::*;

fn internal() -> crate::Error {
    crate::Error::Internal { detail: "x".into() }
}

#[test]
fn an_error_of_a_request_of_one_statement_names_no_statement() {
    assert_eq!(RequestError::in_statement(internal(), 0, 1).at, None);
}

#[test]
fn an_error_in_task_names_its_mapped_statement() {
    let mut map = StatementMap::default();
    map.push(0);
    map.push(1);
    let err = RequestError::in_task(internal(), &map, 1, 2);
    assert_eq!(err.at, StatementAt::of(1, 2));
    assert_eq!(RequestError::in_task(internal(), &map, 5, 2).at, None);
    assert!(matches!(err.into_inner(), crate::Error::Internal { .. }));
}

#[test]
fn a_statement_number_and_position_count_from_one() {
    let at = StatementAt::of(1, 2).expect("two statements carry an index");
    assert_eq!(at.number(), 2);
    assert_eq!(at.position("SELECT 1; SELECT 2"), Some(11));
}
