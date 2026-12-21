use super::*;

/// Runs + in-memory entries are folded together with the merge function;
/// duplicate keys across runs and the in-memory map combine correctly.
#[test]
fn merge_consolidates_runs_and_in_mem() {
    let dir = tempfile::tempdir().unwrap();
    let mut core: SpillCore<String, u64> = SpillCore::new(dir.path().join("sc")).unwrap();

    core.flush_run(vec![("a".to_string(), 1u64), ("b".to_string(), 2)].into_iter())
        .unwrap();
    core.flush_run(vec![("a".to_string(), 10u64), ("c".to_string(), 3)].into_iter())
        .unwrap();
    assert_eq!(core.spilled_runs, 2);

    let mut in_mem: HashMap<String, u64> = HashMap::new();
    in_mem.insert("b".to_string(), 20);
    in_mem.insert("d".to_string(), 4);

    let out = core
        .merge(&mut in_mem, 100, |dst, src| *dst += src)
        .unwrap();

    // a: 1 + 10 = 11, b: 2 + 20 = 22, c: 3, d: 4.
    assert_eq!(out.get("a"), Some(&11));
    assert_eq!(out.get("b"), Some(&22));
    assert_eq!(out.get("c"), Some(&3));
    assert_eq!(out.get("d"), Some(&4));
    assert_eq!(out.len(), 4);
}

/// An empty run is a no-op: nothing is written and no run file is created.
#[test]
fn empty_flush_is_noop() {
    let dir = tempfile::tempdir().unwrap();
    let mut core: SpillCore<String, u64> = SpillCore::new(dir.path().join("sc")).unwrap();

    core.flush_run(std::iter::empty()).unwrap();
    assert_eq!(core.spilled_runs, 0);

    let mut in_mem: HashMap<String, u64> = HashMap::new();
    in_mem.insert("x".to_string(), 1);
    let out = core
        .merge(&mut in_mem, 100, |dst, src| *dst += src)
        .unwrap();
    assert_eq!(out.get("x"), Some(&1));
    assert_eq!(out.len(), 1);
}

/// A spill-only round-trip (no in-memory residue) reads every run back.
#[test]
fn merge_with_empty_in_mem_returns_runs() {
    let dir = tempfile::tempdir().unwrap();
    let mut core: SpillCore<String, u64> = SpillCore::new(dir.path().join("sc")).unwrap();
    core.flush_run(vec![("k1".to_string(), 5u64)].into_iter())
        .unwrap();
    core.flush_run(vec![("k2".to_string(), 7u64)].into_iter())
        .unwrap();

    let mut in_mem: HashMap<String, u64> = HashMap::new();
    let out = core
        .merge(&mut in_mem, 100, |dst, src| *dst += src)
        .unwrap();
    assert_eq!(out.get("k1"), Some(&5));
    assert_eq!(out.get("k2"), Some(&7));
    assert_eq!(out.len(), 2);
}

/// Float state holding NaN and ±Infinity spills, reads back, and merges
/// with every non-finite value intact. Each value is `[sum, count]`.
#[test]
fn spill_keeps_non_finite_values() {
    fn state(v: f64) -> Vec<f64> {
        vec![v, 1.0]
    }

    let dir = tempfile::tempdir().unwrap();
    let mut core: SpillCore<String, Vec<f64>> = SpillCore::new(dir.path().join("sc")).unwrap();
    core.flush_run(
        vec![
            ("g".to_string(), state(f64::INFINITY)),
            ("n".to_string(), state(f64::NAN)),
            ("o".to_string(), state(1e308)),
            ("i".to_string(), state(f64::NEG_INFINITY)),
        ]
        .into_iter(),
    )
    .unwrap();
    core.flush_run(
        vec![
            ("g".to_string(), state(f64::NEG_INFINITY)),
            ("n".to_string(), state(1.0)),
        ]
        .into_iter(),
    )
    .unwrap();
    let mut in_mem: HashMap<String, Vec<f64>> = HashMap::new();
    in_mem.insert("o".to_string(), state(1e308));

    let out = core
        .merge(&mut in_mem, 100, |dst, src| {
            for (d, s) in dst.iter_mut().zip(src) {
                *d += s;
            }
        })
        .unwrap();

    // Infinity plus -Infinity is NaN.
    assert!(out["g"][0].is_nan());
    assert_eq!(out["g"][1], 2.0);
    // NaN survives the run.
    assert!(out["n"][0].is_nan());
    // A run total plus the in-memory total overflows to Infinity.
    assert_eq!(out["o"][0], f64::INFINITY);
    assert_eq!(out["o"][1], 2.0);
    // An unmerged -Infinity reads back exactly.
    assert_eq!(out["i"][0], f64::NEG_INFINITY);
}

/// Exceeding `cap × FINALIZE_CAP_FACTOR` distinct keys returns a
/// deterministic error rather than growing unbounded.
#[test]
fn cardinality_cap_errors() {
    let dir = tempfile::tempdir().unwrap();
    let mut core: SpillCore<String, u64> = SpillCore::new(dir.path().join("sc")).unwrap();

    // cap = 1 → output_cap = 10. Spill 11 distinct keys → must error.
    let entries: Vec<(String, u64)> = (0..11).map(|i| (format!("k{i}"), i as u64)).collect();
    core.flush_run(entries.into_iter()).unwrap();

    let mut in_mem: HashMap<String, u64> = HashMap::new();
    let res = core.merge(&mut in_mem, 1, |dst, src| *dst += src);
    assert!(res.is_err(), "expected cardinality-cap error, got {res:?}");
}
