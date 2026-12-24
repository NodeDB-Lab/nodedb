use super::super::key::{SortColumn, SortDirection, SortKeyEncoder};
use super::super::window::WindowConfig;
use super::*;

#[test]
fn windowed_top_k_caps_preallocation_for_huge_k() {
    let now_ms = 1_714_664_200_000;
    let def = SortedIndexDef {
        name: "lb".into(),
        collection: "scores".into(),
        key_column: "player".into(),
        encoder: SortKeyEncoder::new(vec![SortColumn {
            name: "ts".into(),
            direction: SortDirection::Asc,
        }]),
        window: WindowConfig::daily("ts"),
    };
    let mut tree = OrderStatTree::new();
    let sort_key = def
        .encoder
        .key_for_document(&serde_json::json!({ "ts": now_ms }))
        .expect("sort key");
    tree.insert(sort_key, b"p1".to_vec());

    let idx = SortedIndexRef {
        def: &def,
        tree: &tree,
    };
    let bounds = def.window.bounds(now_ms);
    let res = filtered_top_k(&idx, u32::MAX, bounds, None);
    assert_eq!(res.len(), 1);
    assert_eq!(res[0], (1, b"p1".to_vec()));
    assert!(res.capacity() <= 1024);
}
