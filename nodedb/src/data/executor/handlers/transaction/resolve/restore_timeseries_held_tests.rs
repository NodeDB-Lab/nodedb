use super::*;

fn row(host: &str, system: i64) -> Value {
    Value::Object(
        [
            ("host".to_string(), Value::String(host.into())),
            (TS_SYSTEM.to_string(), Value::Integer(system)),
        ]
        .into_iter()
        .collect(),
    )
}

/// A row the destination holds is dropped once per held copy: a second
/// RESTORE of the same rows installs nothing, and a backup holding a row
/// twice keeps its second copy against one held copy.
#[test]
fn held_rows_are_dropped_once_per_copy() {
    let rows = vec![row("a", 7), row("a", 7), row("b", 8)];
    let mut held = HeldRows::new();
    let (a, system) = restored_identity("cpu", &row("a", 7)).expect("identity");
    assert_eq!(system, Some(7));
    held.insert(a, 1);
    let kept = drop_held("cpu", rows.clone(), held).expect("drop");
    assert_eq!(kept, vec![row("a", 7), row("b", 8)]);

    let mut all = HeldRows::new();
    for r in &rows {
        let (identity, _) = restored_identity("cpu", r).expect("identity");
        *all.entry(identity).or_default() += 1;
    }
    assert!(drop_held("cpu", rows, all).expect("drop").is_empty());
}
