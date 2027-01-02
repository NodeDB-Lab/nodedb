use super::{binary_row_matches_filters, binary_row_project, merge_join_docs_binary};
use crate::bridge::scan_filter::{FilterOp, ScanFilter};

fn msgpack_row(fields: &[(&str, serde_json::Value)]) -> Vec<u8> {
    let mut map = serde_json::Map::new();
    for (k, v) in fields {
        map.insert((*k).to_string(), v.clone());
    }
    nodedb_types::json_to_msgpack(&serde_json::Value::Object(map)).unwrap()
}

#[test]
fn self_join_aliases_survive_column_filter_comparison() {
    let left = msgpack_row(&[
        ("id", serde_json::json!(1)),
        ("name", serde_json::json!("Alice")),
        ("dept", serde_json::json!("eng")),
    ]);
    let right = msgpack_row(&[
        ("id", serde_json::json!(2)),
        ("name", serde_json::json!("Bob")),
        ("dept", serde_json::json!("eng")),
    ]);

    let merged = merge_join_docs_binary(&left, Some(&right), "a", "b").unwrap();
    let filters = vec![ScanFilter {
        field: "a.id".into(),
        op: FilterOp::LtColumn,
        value: nodedb_types::Value::String("b.id".into()),
        clauses: Vec::new(),
        expr: None,
    }];

    assert!(
        binary_row_matches_filters(&merged, &filters, &nodedb_crs::CrsContext::builtin_only())
            .unwrap()
    );
}

#[test]
fn qualified_projection_keeps_distinct_join_columns() {
    let left = msgpack_row(&[("name", serde_json::json!("Alice"))]);
    let right = msgpack_row(&[("name", serde_json::json!("Bob"))]);
    let merged = merge_join_docs_binary(&left, Some(&right), "a", "b").unwrap();

    let projected = binary_row_project(
        &merged,
        &[
            nodedb_physical::physical_plan::JoinProjection {
                source: "a.name".into(),
                output: "a.name".into(),
            },
            nodedb_physical::physical_plan::JoinProjection {
                source: "b.name".into(),
                output: "b.name".into(),
            },
        ],
    )
    .unwrap();
    let json = nodedb_types::json_from_msgpack(&projected).unwrap();
    let obj = json.as_object().unwrap();

    assert_eq!(obj.get("a.name").and_then(|v| v.as_str()), Some("Alice"));
    assert_eq!(obj.get("b.name").and_then(|v| v.as_str()), Some("Bob"));
}

#[test]
fn aliased_projection_renames_join_columns() {
    let left = msgpack_row(&[
        ("name", serde_json::json!("Alice")),
        ("dept", serde_json::json!("eng")),
    ]);
    let right = msgpack_row(&[("name", serde_json::json!("Bob"))]);
    let merged = merge_join_docs_binary(&left, Some(&right), "a", "b").unwrap();

    let projected = binary_row_project(
        &merged,
        &[
            nodedb_physical::physical_plan::JoinProjection {
                source: "a.name".into(),
                output: "emp1".into(),
            },
            nodedb_physical::physical_plan::JoinProjection {
                source: "b.name".into(),
                output: "emp2".into(),
            },
            nodedb_physical::physical_plan::JoinProjection {
                source: "a.dept".into(),
                output: "a.dept".into(),
            },
        ],
    )
    .unwrap();

    let json = nodedb_types::json_from_msgpack(&projected).unwrap();
    let obj = json.as_object().unwrap();
    assert_eq!(obj.get("emp1").and_then(|v| v.as_str()), Some("Alice"));
    assert_eq!(obj.get("emp2").and_then(|v| v.as_str()), Some("Bob"));
    assert_eq!(obj.get("a.dept").and_then(|v| v.as_str()), Some("eng"));
}

#[test]
fn a_side_star_keeps_only_the_fields_of_its_side_under_bare_names() {
    let left = msgpack_row(&[
        ("name", serde_json::json!("Alice")),
        ("dept", serde_json::json!("eng")),
    ]);
    let right = msgpack_row(&[("name", serde_json::json!("Bob"))]);
    let project = |source: &str, output: &str| nodedb_physical::physical_plan::JoinProjection {
        source: source.into(),
        output: output.into(),
    };
    let projection = [project("b.*", "*"), project("a.dept", "d")];

    let matched = merge_join_docs_binary(&left, Some(&right), "a", "b").unwrap();
    let row = binary_row_project(&matched, &projection).unwrap();
    assert_eq!(
        nodedb_types::json_from_msgpack(&row).unwrap(),
        serde_json::json!({"name": "Bob", "d": "eng"})
    );

    let unmatched = merge_join_docs_binary(&left, None, "a", "b").unwrap();
    let row = binary_row_project(&unmatched, &projection).unwrap();
    assert_eq!(
        nodedb_types::json_from_msgpack(&row).unwrap(),
        serde_json::json!({"d": "eng"})
    );
}

#[test]
fn one_column_answers_every_output_name_that_reads_it() {
    let left = msgpack_row(&[("name", serde_json::json!("Alice"))]);
    let merged = merge_join_docs_binary(&left, None, "a", "b").unwrap();

    let renamed = |output: &str| nodedb_physical::physical_plan::JoinProjection {
        source: "a.name".into(),
        output: output.into(),
    };
    let projected = binary_row_project(&merged, &[renamed("s"), renamed("t")]).unwrap();
    let json = nodedb_types::json_from_msgpack(&projected).unwrap();
    let obj = json.as_object().unwrap();

    assert_eq!(obj.get("s").and_then(|v| v.as_str()), Some("Alice"));
    assert_eq!(obj.get("t").and_then(|v| v.as_str()), Some("Alice"));
}
