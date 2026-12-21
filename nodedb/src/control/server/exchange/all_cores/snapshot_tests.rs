use super::dedup_edges;

#[test]
fn an_edge_both_homes_report_is_kept_once() {
    let mut edges = vec![
        ("g\0a\0L\0b\x007".to_string(), vec![1]),
        ("g\0a\0L\0c\x007".to_string(), vec![2]),
        ("g\0a\0L\0b\x007".to_string(), vec![1]),
    ];
    dedup_edges(&mut edges, |(key, _)| key.clone());
    assert_eq!(
        edges,
        vec![
            ("g\0a\0L\0b\x007".to_string(), vec![1]),
            ("g\0a\0L\0c\x007".to_string(), vec![2]),
        ]
    );
}
