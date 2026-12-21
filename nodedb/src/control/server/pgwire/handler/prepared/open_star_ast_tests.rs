use super::*;

#[test]
fn relax_select_probe_keeps_static_filter_and_drops_param_limit() {
    let probed = build_relaxed_select_probe_sql(
        "SELECT * FROM s WHERE kind = 'a' AND id = $1 LIMIT $2",
        &[Some(Type::TEXT), Some(Type::INT8)],
    )
    .expect("probe sql");
    let upper = probed.to_ascii_uppercase();
    assert!(
        upper.contains("KIND = 'A'") || probed.contains("kind = 'a'"),
        "{probed}"
    );
    assert!(upper.contains("TRUE"), "{probed}");
    assert!(!probed.contains("$1") && !probed.contains("$2"), "{probed}");
    assert!(!upper.contains("LIMIT"), "{probed}");
}

#[test]
fn guard_rejects_sequence_mutators_and_writable_ctes() {
    assert!(!is_safe_read_for_portal_start(
        "SELECT *, nextval('seq') FROM s",
        &[]
    ));
    let single_scan = vec![SqlPlan::Scan {
        collection: "s".into(),
        alias: None,
        engine: nodedb_sql::types::query::EngineType::DocumentSchemaless,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::TemporalScope::default(),
    }];
    assert!(is_safe_read_for_portal_start(
        "SELECT * FROM s WHERE id = $1",
        &single_scan
    ));
    assert!(!is_safe_read_for_portal_start(
        "SELECT *, nextval('seq') FROM s",
        &single_scan
    ));
    assert!(!is_safe_read_for_portal_start(
        "WITH x AS (INSERT INTO s (id) VALUES ('a')) SELECT * FROM s",
        &single_scan
    ));
}
