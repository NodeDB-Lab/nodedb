use super::*;
use crate::control::server::response_shape::schema::OutputColumn;
use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};

#[test]
fn expand_open_star_places_identity_first_then_sorted_fields() {
    let schema = OutputSchema {
        columns: vec![
            OutputColumn {
                display_name: "tag".into(),
                lookup_key: "tag".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Text,
            },
            OutputColumn {
                display_name: "title".into(),
                lookup_key: "title".into(),
                ty: DdlColType::Text,
            },
        ],
        is_star: true,
        star: StarLayout {
            expanded: false,
            spans: vec![StarSpan {
                columns: 1..3,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: vec!["tag".into()],
        },
        cp_computed: Vec::new(),
        declared_key: Some("id".into()),
    };
    let mut row = ShapedRow::new();
    row.insert("id".into(), Value::String("a".into()));
    row.insert("title".into(), Value::String("t".into()));
    row.insert("extra".into(), Value::String("e".into()));
    row.insert("tag".into(), Value::String("computed".into()));

    let cols = expand_open_star_schema(&schema, &[row]);
    let names: Vec<&str> = cols.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["tag", "id", "extra", "title"]);
}
