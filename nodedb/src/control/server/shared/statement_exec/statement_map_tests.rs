use super::*;

#[test]
fn single_gives_every_task_statement_zero() {
    let map = StatementMap::single(3);
    assert_eq!(map.len(), 3);
    assert_eq!(map, StatementMap(vec![0, 0, 0]));
    assert_eq!(map.statement_count(), 1);
    assert!(StatementMap::single(0).is_empty());
    assert_eq!(StatementMap::single(0).statement_count(), 0);
}

#[test]
fn a_derived_task_takes_its_parent_statement() {
    // Statement 0 is task 0, statement 1 is task 1.
    let mut map = StatementMap::default();
    map.push(0);
    map.push(1);
    // Task 2 derives from task 1, task 3 from task 0, task 4 from task 2.
    map.push_derived(&[1, 0, 2])
        .expect("every parent precedes its child");
    assert_eq!(map, StatementMap(vec![0, 1, 1, 0, 1]));
    assert_eq!(map.statement_of(2), Some(1));
    assert_eq!(map.statement_of(5), None);
    assert_eq!(map.statement_count(), 2);
}

#[test]
fn group_gives_each_statement_its_own_tasks() {
    let map = StatementMap(vec![0, 1, 0]);
    let groups = map
        .group(["a", "b", "c"], 3)
        .expect("every task has a statement");
    assert_eq!(groups.by_statement, [vec!["a", "c"], vec!["b"], vec![]]);
    assert_eq!(groups.task_statements, [0, 1, 0]);
}

#[test]
fn group_refuses_a_task_with_no_statement() {
    let error = StatementMap::single(1)
        .group(["a", "b"], 1)
        .expect_err("task 1 has no entry");
    assert!(
        matches!(error, crate::Error::Internal { .. }),
        "unexpected error: {error:?}"
    );
}

#[test]
fn a_parent_after_its_child_is_an_error() {
    let mut map = StatementMap::single(1);
    let error = map
        .push_derived(&[1])
        .expect_err("task 1 has no entry when it is pushed");
    assert!(
        matches!(error, crate::Error::Internal { .. }),
        "unexpected error: {error:?}"
    );
}
