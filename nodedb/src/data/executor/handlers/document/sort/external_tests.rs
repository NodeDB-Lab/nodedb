use super::*;

fn encode(v: &serde_json::Value) -> Vec<u8> {
    nodedb_types::json_msgpack::json_to_msgpack(v).expect("encode")
}

/// Build a framed run blob byte-identical to `external_sort`'s spill
/// layout, including the trailing evaluated-keys field.
fn frame(rows: &[(String, Vec<u8>)]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&(rows.len() as u32).to_le_bytes());
    for (id, val) in rows {
        let idb = id.as_bytes();
        out.extend_from_slice(&(idb.len() as u32).to_le_bytes());
        out.extend_from_slice(idb);
        out.extend_from_slice(&(val.len() as u32).to_le_bytes());
        out.extend_from_slice(val);
        let keys = eval_sort_values(
            val,
            &[SortKeySpec::column("val", true)],
            &nodedb_crs::CrsContext::builtin_only(),
        )
        .expect("sort keys");
        let keys = encode_sort_values(&keys).expect("encode keys");
        out.extend_from_slice(&(keys.len() as u32).to_le_bytes());
        out.extend_from_slice(&keys);
    }
    out
}

fn row(id: &str, val: i64) -> (String, Vec<u8>) {
    (
        id.to_string(),
        encode(&serde_json::json!({"id": id, "val": val})),
    )
}

/// Write several internally-sorted runs, open them via `RunReader`, drive
/// the same heap merge `external_sort` uses, and assert the output is
/// globally sorted and contains exactly every row (no drops).
#[test]
fn spill_then_kway_merge_round_trip() {
    let dir = tempfile::tempdir().unwrap();
    let sort_keys = vec![SortKeySpec::column("val", true)];

    // Three runs, each internally sorted ascending by `val`.
    let runs = [
        vec![row("a", 1), row("d", 4), row("g", 7)],
        vec![row("b", 2), row("e", 5), row("h", 8)],
        vec![row("c", 3), row("f", 6), row("i", 9)],
    ];

    let mut readers: Vec<RunReader> = Vec::new();
    for (idx, run) in runs.iter().enumerate() {
        let path = dir.path().join(format!("run-{idx}.spill"));
        write_sort_run(&path, &frame(run)).unwrap();
        readers.push(RunReader::open(&path, idx).unwrap());
    }

    let mut heap: BinaryHeap<Reverse<MergeEntry>> = BinaryHeap::new();
    for reader in &mut readers {
        if let Some(r) = reader.next_row().unwrap() {
            heap.push(Reverse(MergeEntry {
                record: r,
                run_idx: reader.run_idx,
                sort_keys: sort_keys.clone(),
                decimal_keys: Vec::new(),
            }));
        }
    }

    let mut out: Vec<String> = Vec::new();
    while let Some(Reverse(entry)) = heap.pop() {
        let run_idx = entry.run_idx;
        out.push(entry.record.id.clone());
        if let Some(next) = readers[run_idx].next_row().unwrap() {
            heap.push(Reverse(MergeEntry {
                record: next,
                run_idx,
                sort_keys: sort_keys.clone(),
                decimal_keys: Vec::new(),
            }));
        }
    }

    // Globally sorted by val: a..i, and every row present exactly once.
    assert_eq!(out, vec!["a", "b", "c", "d", "e", "f", "g", "h", "i"]);
}

/// A run whose count header claims more rows than its bytes provide must
/// surface an `Err` from `next_row` — never silently return fewer rows.
#[test]
fn truncated_run_errors_not_silent_drop() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("trunc.spill");

    // Header says 3 rows, but only 1 row of frame bytes follows.
    let one = vec![row("x", 1)];
    let mut bytes = frame(&one);
    // Overwrite the count header (first 4 bytes) with 3.
    bytes[0..4].copy_from_slice(&3u32.to_le_bytes());
    write_sort_run(&path, &bytes).unwrap();

    let mut reader = RunReader::open(&path, 0).unwrap();
    // First row reads back fine.
    assert!(reader.next_row().unwrap().is_some());
    // Second row: bytes exhausted but remaining > 0 → must error.
    assert!(
        reader.next_row().is_err(),
        "truncated run must error, not silently drop rows"
    );
}

/// Equal keys from different runs merge in run order, so the external
/// sort keeps ties in input order as the in-memory sort does.
#[test]
fn merge_breaks_ties_by_run() {
    let sort_keys = vec![SortKeySpec::column("val", true)];
    let entry = |id: &str, run_idx: usize| MergeEntry {
        record: SortRecord {
            id: id.to_owned(),
            doc: Vec::new(),
            keys: vec![nodedb_types::Value::Integer(7)],
        },
        run_idx,
        sort_keys: sort_keys.clone(),
        decimal_keys: Vec::new(),
    };
    let mut heap: BinaryHeap<Reverse<MergeEntry>> = BinaryHeap::new();
    for (id, run) in [("third", 2), ("first", 0), ("second", 1)] {
        heap.push(Reverse(entry(id, run)));
    }
    let order: Vec<String> =
        std::iter::from_fn(|| heap.pop().map(|Reverse(e)| e.record.id)).collect();
    assert_eq!(order, ["first", "second", "third"]);
}
