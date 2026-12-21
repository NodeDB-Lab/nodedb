use super::*;
use crate::bridge::scan_filter::FilterOp;

fn ne(value: &str) -> ScanFilter {
    ScanFilter {
        field: "tag".into(),
        op: FilterOp::Ne,
        value: nodedb_types::Value::String(value.into()),
        clauses: Vec::new(),
        expr: None,
    }
}

/// `ne` fails a NULL row on the sparse and the bitmask path, whether or
/// not the dictionary holds the literal.
#[test]
fn ne_fails_null_rows() {
    let dictionary: Vec<String> = vec!["x".into(), "y".into()];
    let reverse =
        std::collections::HashMap::from([("x".to_string(), 0u32), ("y".to_string(), 1u32)]);
    let ids = vec![0u32, 1, 0, 0];
    let valid = vec![true, true, false, true];
    let indices: Vec<u32> = (0..4).collect();
    let rt = nodedb_query::simd_filter::filter_runtime();
    for (literal, want) in [
        ("y", vec![true, false, false, true]),
        ("absent", vec![true, true, false, true]),
    ] {
        let filter = ne(literal);
        let mut mask = vec![true; 4];
        eval_dict_filter_sparse(
            &ids,
            &dictionary,
            &reverse,
            &valid,
            &filter,
            &indices,
            &mut mask,
        )
        .expect("ne is supported");
        assert_eq!(mask, want, "sparse ne {literal}");
        let bitmask = eval_dict_filter_bitmask(&ids, &dictionary, &reverse, &valid, &filter, 4, rt)
            .expect("ne is supported");
        let rows: Vec<bool> = (0..4).map(|i| bitmask[0] & (1u64 << i) != 0).collect();
        assert_eq!(rows, want, "bitmask ne {literal}");
    }
}
