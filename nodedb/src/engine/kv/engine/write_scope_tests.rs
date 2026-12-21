use super::*;

fn engine() -> KvEngine {
    KvEngine::new(1_000, 16, 0.75, 4, 64, 1_000, 1_024)
}

#[test]
fn an_open_scope_stamps_one_ordinal() {
    let mut e = engine();
    let guard = e.open_write_scope(None);
    let first = e.write_ordinal();
    assert_eq!(e.write_ordinal(), first);
    e.close_write_scope(guard);
    assert!(
        e.write_ordinal() > first,
        "a write outside the scope draws a new ordinal"
    );
}

#[test]
fn a_nested_open_joins_the_enclosing_scope() {
    let mut e = engine();
    let outer = e.open_write_scope(None);
    let first = e.write_ordinal();
    let inner = e.open_write_scope(None);
    assert_eq!(e.write_ordinal(), first);
    e.close_write_scope(inner);
    assert_eq!(
        e.write_ordinal(),
        first,
        "closing the joined scope keeps the ordinal"
    );
    e.close_write_scope(outer);
}

#[test]
fn the_outermost_fixed_ordinal_wins() {
    let mut e = engine();
    let outer = e.open_write_scope(Some(7));
    let inner = e.open_write_scope(Some(9));
    assert_eq!(e.write_ordinal(), 7);
    e.close_write_scope(inner);
    e.close_write_scope(outer);
}

#[test]
fn kv_scope_suspend_keeps_the_drawn_ordinal() {
    let mut e = engine();
    let fixed = e.open_write_scope(Some(7));
    let suspended = e.suspend_write_scope();
    assert_eq!(suspended.scope, KvWriteScope::Fixed(7));
    assert_eq!(e.write_scope, KvWriteScope::Closed);
    e.resume_write_scope(suspended);
    assert_eq!(e.write_ordinal(), 7);
    e.close_write_scope(fixed);
    assert_eq!(e.write_scope, KvWriteScope::Closed);

    let drawn = e.open_write_scope(None);
    let first = e.write_ordinal();
    let suspended = e.suspend_write_scope();
    assert_eq!(suspended.scope, KvWriteScope::Drawn(Some(first)));
    let between = e.write_ordinal();
    assert!(between > first, "a write between draws its own ordinal");
    e.resume_write_scope(suspended);
    assert_eq!(e.write_ordinal(), first);
    e.close_write_scope(drawn);
    assert_eq!(e.write_scope, KvWriteScope::Closed);

    let undrawn = e.open_write_scope(None);
    let suspended = e.suspend_write_scope();
    assert_eq!(suspended.scope, KvWriteScope::Drawn(None));
    let between = e.write_ordinal();
    e.resume_write_scope(suspended);
    assert_eq!(e.write_scope, KvWriteScope::Drawn(None));
    let drawn_after = e.write_ordinal();
    assert!(
        drawn_after > between,
        "the resumed scope draws at its first write"
    );
    assert_eq!(e.write_ordinal(), drawn_after);
    e.close_write_scope(undrawn);
    assert_eq!(e.write_scope, KvWriteScope::Closed);
}

#[test]
fn a_fixed_ordinal_stamps_and_folds_into_the_clock() {
    let mut e = engine();
    let far = i64::MAX / 2;
    let guard = e.open_write_scope(Some(far));
    assert_eq!(e.write_ordinal(), far);
    e.close_write_scope(guard);
    assert!(e.write_ordinal() > far);
}
