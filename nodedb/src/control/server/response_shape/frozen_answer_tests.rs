use super::*;

#[test]
fn a_framed_reply_reads_back_and_nothing_else_does() {
    let reply = vec![0x84, 0x01, 0x02];
    let framed = frame(&reply).expect("frame");
    assert_eq!(framed_reply(&framed), Some(reply.as_slice()));
    assert_eq!(framed_reply(&reply), None);
    assert_eq!(framed_reply(&[]), None);
    let mut short = framed.clone();
    short.pop();
    assert_eq!(framed_reply(&short), None, "a length that does not fit");
    let mut other = framed;
    other[5] = 0x01;
    assert_eq!(framed_reply(&other), None, "another extension type");
}

#[test]
fn announced_columns_name_and_type_the_set() {
    use super::super::schema::OutputColumn;
    use super::super::types::DdlColType;
    use nodedb_types::Value;
    let shaped = ShapedRows::from_rows(
        vec!["n".into()],
        vec![DdlColType::Text],
        vec![ShapedRow::from([("n".to_owned(), Value::Integer(4))])],
    );
    let schema = OutputSchema {
        columns: vec![OutputColumn {
            display_name: "next".into(),
            lookup_key: "next".into(),
            ty: DdlColType::Int8,
        }],
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    };
    let answered = apply_announced_projection(shaped, Some(&schema));
    assert_eq!(answered.columns, ["next"]);
    assert_eq!(answered.column_types, [DdlColType::Int8]);
    assert_eq!(answered.rows[0]["next"], Value::Integer(4));
}

#[test]
fn empty_returning_star_adopts_strict_and_described_columns() {
    use super::super::schema::OutputColumn;
    use super::super::star_layout::{StarLayout, StarReach, StarSpan};
    use super::super::types::DdlColType;

    let empty = ShapedRows::from_rows(Vec::new(), Vec::new(), Vec::new());
    let cols = vec![
        OutputColumn {
            display_name: "id".into(),
            lookup_key: "id".into(),
            ty: DdlColType::Text,
        },
        OutputColumn {
            display_name: "n".into(),
            lookup_key: "n".into(),
            ty: DdlColType::Int8,
        },
    ];

    // Simple query on a strict collection (`is_star: true, expanded: true`).
    let strict_star = OutputSchema {
        columns: cols.clone(),
        is_star: true,
        star: StarLayout {
            spans: vec![StarSpan {
                columns: 0..2,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            expanded: true,
            computed_keys: Vec::new(),
        },
        cp_computed: Vec::new(),
        declared_key: None,
    };
    let simple = apply_announced_projection(empty.clone(), Some(&strict_star));
    assert_eq!(simple.columns, ["id", "n"]);
    assert_eq!(simple.column_types, [DdlColType::Text, DdlColType::Int8]);
    assert!(simple.rows.is_empty());

    // Extended query where Describe fixed the column list (`is_star: false`).
    let described = OutputSchema {
        columns: cols,
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    };
    let extended = apply_announced_projection(empty, Some(&described));
    assert_eq!(extended.columns, ["id", "n"]);
    assert_eq!(extended.column_types, [DdlColType::Text, DdlColType::Int8]);
    assert!(extended.rows.is_empty());
}
