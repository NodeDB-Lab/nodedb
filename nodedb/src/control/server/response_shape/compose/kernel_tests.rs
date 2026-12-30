use super::*;
use crate::control::security::redaction::{
    RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
};
use crate::control::server::response_shape::schema::OutputColumn;
use crate::control::server::response_shape::star_layout::{StarLayout, StarReach, StarSpan};
use nodedb_types::NdbDateTime;

fn text(s: &str) -> Value {
    Value::String(s.to_string())
}

fn row_of_pairs(pairs: &[(&str, Value)]) -> ShapedRow {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect()
}

/// Two projected columns sharing the display name `id` (`SELECT w.id,
/// b.id`) must keep both values in the shaped row instead of collapsing
/// to the last table's value.
#[test]
fn project_row_keeps_both_columns_with_duplicate_display_names() {
    let row = row_of_pairs(&[("w.id", text("w1")), ("b.id", text("b1"))]);

    let lookup_keys = vec!["w.id".to_string(), "b.id".to_string()];
    let display_names = vec!["id".to_string(), "id".to_string()];
    let keys = crate::control::server::response_shape::project::cell_keys(&display_names);

    let out = project_row(&row, &lookup_keys, &display_names, &keys);
    assert_eq!(out.len(), 2, "both cells must survive the projection");
    assert_eq!(out.get("id"), Some(&text("w1")));
    assert_eq!(out.get("id_1"), Some(&text("b1")));
}

// ── Column-level redaction ──────────────────────────────────────────

fn policy(collection: &str, role: &str, field: &str, mode: RedactionMode) -> RedactionPolicy {
    RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: 1,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules: vec![RedactionRule {
            field: field.into(),
            mode,
        }],
    }
}

fn store_with(policies: Vec<RedactionPolicy>) -> RedactionStore {
    let store = RedactionStore::new();
    for p in policies {
        store.create_policy(p);
    }
    store
}

fn ctx<'a>(
    store: &'a RedactionStore,
    roles: &'a [String],
    collections: &'a [(String, String)],
) -> RedactionCtx<'a> {
    RedactionCtx {
        store,
        tenant_id: 1,
        roles,
        collections,
        renames: &[],
    }
}

fn named_projection(pairs: &[(&str, &str)]) -> OutputSchema {
    OutputSchema {
        columns: pairs
            .iter()
            .map(|(lookup, display)| OutputColumn {
                display_name: (*display).to_string(),
                lookup_key: (*lookup).to_string(),
                ty: DdlColType::Text,
            })
            .collect(),
        is_star: false,
        star: Default::default(),
        cp_computed: Vec::new(),
        declared_key: None,
    }
}

/// `schema` with one star over `span` that expands into closed relations
/// and reaches `reach`.
fn with_expanded_star(
    schema: OutputSchema,
    span: std::ops::Range<usize>,
    reach: StarReach,
) -> OutputSchema {
    OutputSchema {
        is_star: true,
        star: StarLayout {
            expanded: true,
            spans: vec![StarSpan {
                columns: span,
                reach,
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
        ..schema
    }
}

/// One decoded row: a one-element array holding the object `pairs`.
fn one_row(pairs: &[(&str, Value)]) -> Value {
    let object = pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), v.clone()))
        .collect();
    Value::Array(vec![Value::Object(object)])
}

/// A `Mask` rule redacts for the role that holds the policy.
#[test]
fn mask_rule_redacts_for_the_policy_role() {
    let store = store_with(vec![policy(
        "users",
        "support",
        "email",
        RedactionMode::Mask("***".into()),
    )]);
    let roles = vec!["support".to_string()];
    let sources = vec![(String::new(), "users".to_string())];
    let decoded = one_row(&[("email", text("a@b.c")), ("name", text("Alice"))]);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        None,
        Some(ctx(&store, &roles, &sources)),
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.rows[0]["email"], text("***"));
    assert_eq!(shaped.rows[0]["name"], text("Alice"));
}

/// A role with no policy sees the value in the clear, and the rows are
/// otherwise identical to the unredacted shaping.
#[test]
fn role_without_a_policy_passes_rows_through_unchanged() {
    let store = store_with(vec![policy(
        "users",
        "support",
        "email",
        RedactionMode::Mask("***".into()),
    )]);
    let roles = vec!["analyst".to_string()];
    let sources = vec![(String::new(), "users".to_string())];
    let decoded = one_row(&[("email", text("a@b.c")), ("name", text("Alice"))]);

    let baseline = shape_decoded_rows(
        decoded.clone(),
        RowContext::Flat,
        None,
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        None,
        Some(ctx(&store, &roles, &sources)),
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.rows, baseline.rows);
    assert_eq!(shaped.columns, baseline.columns);
}

/// `SELECT email AS contact` must still be redacted: the rule names the
/// stored field, and redaction runs before the projection renames it.
#[test]
fn select_alias_does_not_escape_the_rule() {
    let store = store_with(vec![policy(
        "users",
        "support",
        "email",
        RedactionMode::Mask("***".into()),
    )]);
    let roles = vec!["support".to_string()];
    let sources = vec![(String::new(), "users".to_string())];
    let decoded = one_row(&[("email", text("a@b.c"))]);
    let projection = named_projection(&[("email", "contact")]);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        Some(ctx(&store, &roles, &sources)),
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.columns, vec!["contact".to_string()]);
    assert_eq!(shaped.rows[0]["contact"], text("***"));
}

/// Two joined collections both carry `id`, but only the left side has a
/// rule. Matching the bare name would redact the right side too.
#[test]
fn join_redacts_only_the_side_the_rule_belongs_to() {
    let store = store_with(vec![policy(
        "workspaces",
        "support",
        "id",
        RedactionMode::Mask("***".into()),
    )]);
    let roles = vec!["support".to_string()];
    let sources = vec![
        ("w".to_string(), "workspaces".to_string()),
        ("b".to_string(), "boards".to_string()),
    ];
    let decoded = one_row(&[("w.id", text("w1")), ("b.id", text("b1"))]);
    let projection = named_projection(&[("w.id", "id"), ("b.id", "id")]);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        Some(ctx(&store, &roles, &sources)),
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    // `cell_keys` suffixes the duplicate display name.
    assert_eq!(shaped.rows[0]["id"], text("***"));
    assert_eq!(shaped.rows[0]["id_1"], text("b1"));
}

/// `RedactionMode::Null` must leave the column in a `SELECT *` result,
/// valued null — removing the key would drop it from the derived schema.
#[test]
fn star_keeps_a_null_redacted_column_in_the_schema() {
    let store = store_with(vec![policy(
        "users",
        "support",
        "email",
        RedactionMode::Null,
    )]);
    let roles = vec!["support".to_string()];
    let sources = vec![(String::new(), "users".to_string())];
    let decoded = one_row(&[("id", text("u1")), ("email", text("a@b.c"))]);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        None,
        Some(ctx(&store, &roles, &sources)),
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert!(
        shaped.columns.contains(&"email".to_string()),
        "redacted column must stay in the derived SELECT * schema"
    );
    assert_eq!(shaped.rows[0]["email"], Value::Null);
}

/// Duplicate-free projections still store cells under the display name
/// (`cell_keys` is the identity), so existing readers are unaffected.
#[test]
fn project_row_uses_display_names_when_unique() {
    let row = row_of_pairs(&[("w.id", text("w1")), ("b.title", text("t"))]);

    let lookup_keys = vec!["w.id".to_string(), "b.title".to_string()];
    let display_names = vec!["id".to_string(), "title".to_string()];
    let keys = crate::control::server::response_shape::project::cell_keys(&display_names);

    let out = project_row(&row, &lookup_keys, &display_names, &keys);
    assert_eq!(out.get("id"), Some(&text("w1")));
    assert_eq!(out.get("title"), Some(&text("t")));
}

/// A typed instant cell passes through projection as itself; its
/// ISO-8601 text is the protocol edge's rendering, not the kernel's.
#[test]
fn an_instant_cell_survives_projection_as_a_typed_value() {
    let at = NdbDateTime::from_micros(1_583_402_400_000_000);
    let decoded = one_row(&[("at", Value::NaiveDateTime(at)), ("id", text("r1"))]);
    let projection = named_projection(&[("at", "at")]);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.rows[0]["at"], Value::NaiveDateTime(at));
    assert_eq!(
        crate::control::server::response_shape::cell::value_to_wire_json(&shaped.rows[0]["at"]),
        serde_json::Value::String("2020-03-05T10:00:00.000000Z".into())
    );
}

fn row_of(keys: &[&str]) -> ShapedRow {
    keys.iter().map(|k| ((*k).to_string(), text(k))).collect()
}

/// Column order is user-visible: `id` first when the first row has it,
/// then every other column in the order it is first seen, scanning rows in
/// order. Overlapping and disjoint rows must not reorder or duplicate.
///
/// Every `row_of` list here is already in ascending key order, so the
/// within-row iteration order is the sorted order a `ShapedRow` iterates
/// in; what this pins is the cross-row order.
#[test]
fn derive_columns_pins_id_first_then_first_seen_order() {
    let rows = vec![
        row_of(&["a", "b", "id"]),
        row_of(&["a", "z"]),
        row_of(&["b", "y"]),
        row_of(&["q"]),
    ];

    assert_eq!(
        derive_columns(&rows, "id"),
        vec!["id", "a", "b", "z", "y", "q"],
        "id leads; later rows append only their newly-seen columns"
    );
}

#[test]
fn derive_columns_without_id_keeps_the_first_rows_columns_leading() {
    let rows = vec![row_of(&["a", "b"]), row_of(&["c", "id"])];

    assert_eq!(
        derive_columns(&rows, "id"),
        vec!["a", "b", "c", "id"],
        "a late `id` appends where it is first seen; it is not hoisted"
    );
}

#[test]
fn derive_columns_skips_reserved_bitemporal_columns() {
    let rows = vec![
        row_of(&["__system_from_ms", "id"]),
        row_of(&["__valid_from_ms", "name"]),
    ];

    assert_eq!(derive_columns(&rows, "id"), vec!["id", "name"]);
}

/// A declared key leads a schemaless star the way `id` does.
#[test]
fn derive_columns_puts_a_declared_key_first() {
    let rows = vec![row_of(&["name", "qty", "sku"])];

    assert_eq!(derive_columns(&rows, "sku"), vec!["sku", "name", "qty"]);
}

fn star_projection(columns: &[&str]) -> OutputSchema {
    let named = named_projection(
        &columns
            .iter()
            .map(|c| (*c, *c))
            .collect::<Vec<(&str, &str)>>(),
    );
    with_expanded_star(named, 0..columns.len(), StarReach::WholeRow)
}

/// An expanded star returns the announced storage order, not byte order.
/// A column no row carries is present and null.
#[test]
fn an_expanded_star_returns_storage_order() {
    let decoded = Value::Array(vec![
        Value::Object(
            [("a", 1), ("b", 2), ("id", 3)]
                .into_iter()
                .map(|(k, v)| (k.to_string(), Value::Integer(v)))
                .collect(),
        ),
        Value::Object(
            [("a", 4), ("id", 6)]
                .into_iter()
                .map(|(k, v)| (k.to_string(), Value::Integer(v)))
                .collect(),
        ),
    ]);
    let projection = star_projection(&["b", "a", "id"]);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.columns, vec!["b", "a", "id"]);
    assert_eq!(shaped.column_types, ShapedRows::text_types(3));
    assert_eq!(shaped.rows[0]["b"], Value::Integer(2));
    assert_eq!(shaped.rows[1]["b"], Value::Null);
}

/// `SELECT *, a FROM t` repeats `a`. Both cells keep the value under
/// unique cell keys.
#[test]
fn an_expanded_star_repeats_a_named_column() {
    let decoded = one_row(&[("a", text("1")), ("b", text("2"))]);
    let projection = with_expanded_star(
        named_projection(&[("a", "a"), ("b", "b"), ("a", "a")]),
        0..2,
        StarReach::WholeRow,
    );

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.columns, vec!["a", "b", "a"]);
    let keys = shaped.cell_keys();
    assert_eq!(keys, vec!["a", "b", "a_1"]);
    assert_eq!(shaped.rows[0]["a"], text("1"));
    assert_eq!(shaped.rows[0]["a_1"], text("1"));
}

/// A join star reads each side under its qualified key and displays the
/// bare name. Two sides that share a name keep both cells.
#[test]
fn an_expanded_join_star_keeps_both_sides_of_a_shared_name() {
    let decoded = one_row(&[
        ("l.id", text("l1")),
        ("l.v", text("lv")),
        ("r.id", text("r1")),
    ]);
    let projection = with_expanded_star(
        named_projection(&[("l.id", "id"), ("l.v", "v"), ("r.id", "id")]),
        0..3,
        StarReach::Sides(vec!["l".into(), "r".into()]),
    );

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.columns, vec!["id", "v", "id"]);
    let keys = shaped.cell_keys();
    assert_eq!(shaped.rows[0][keys[0].as_str()], text("l1"));
    assert_eq!(shaped.rows[0][keys[2].as_str()], text("r1"));
}

// ── Control-Plane computed columns ──────────────────────────────────

/// Answers every accessor with a fixed value.
struct FixedAccess(i64);

impl SequenceAccess for FixedAccess {
    fn nextval(&self, _name: &str) -> crate::Result<i64> {
        Ok(self.0)
    }
    fn currval(&self, _name: &str) -> crate::Result<i64> {
        Ok(self.0)
    }
    fn setval(&self, _name: &str, value: i64) -> crate::Result<i64> {
        Ok(value)
    }
}

/// `SELECT id, nextval('s') AS n FROM t`: the projection announces `n`,
/// the row carries only `id`, and the stamped value projects under `n`.
fn cp_computed_projection() -> OutputSchema {
    let mut projection = named_projection(&[("id", "id"), ("n", "n")]);
    projection.cp_computed = vec![
        crate::control::server::response_shape::schema::CpComputedColumn {
            alias: "n".to_string(),
            expr: crate::bridge::expr_eval::SqlExpr::Function {
                name: "nextval".to_string(),
                args: vec![crate::bridge::expr_eval::SqlExpr::Literal(text("s"))],
            },
        },
    ];
    projection
}

#[test]
fn a_computed_column_is_stamped_before_projection() {
    let decoded = one_row(&[("id", text("r1"))]);
    let projection = cp_computed_projection();
    let access = FixedAccess(41);

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        Some(&access),
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.columns, vec!["id".to_string(), "n".to_string()]);
    assert_eq!(shaped.rows[0]["n"], Value::Integer(41));
}

#[test]
fn a_computed_column_without_sequence_access_is_an_error_not_a_null() {
    let decoded = one_row(&[("id", text("r1"))]);
    let projection = cp_computed_projection();

    let err = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect_err("must refuse");
    assert!(matches!(err, crate::Error::FeatureNotSupported { .. }));
}

/// `SELECT to_jsonb(*) AS document FROM t WHERE id = 'r1'`: the whole row
/// is one typed object, and no sequence access is needed to build it.
#[test]
fn a_whole_row_column_needs_no_sequence_access() {
    use crate::bridge::expr_eval::SqlExpr;
    let decoded = one_row(&[("id", text("r1")), ("n", Value::Integer(5))]);
    let mut projection = named_projection(&[("document", "document")]);
    projection.cp_computed = vec![
        crate::control::server::response_shape::schema::CpComputedColumn {
            alias: "document".to_string(),
            expr: SqlExpr::Function {
                name: "to_jsonb".to_string(),
                args: vec![SqlExpr::Column(
                    nodedb_query::expr::WHOLE_ROW_COLUMN.to_string(),
                )],
            },
        },
    ];

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("an accessor-free column evaluates without sequence access");
    assert_eq!(shaped.columns, vec!["document".to_string()]);
    let Value::Object(document) = &shaped.rows[0]["document"] else {
        panic!("the whole row is an object: {:?}", shaped.rows[0]);
    };
    assert_eq!(document.get("id"), Some(&text("r1")));
    assert_eq!(document.get("n"), Some(&Value::Integer(5)));
}

#[test]
fn expanded_star_preserves_declared_types_and_defaults_uncovered_to_text() {
    let decoded = one_row(&[
        ("id", Value::Integer(1)),
        ("age", Value::Integer(10)),
        ("active", Value::Bool(true)),
        ("emb", Value::Array(vec![Value::Float(0.1)])),
        ("_ts_system", Value::Integer(99)),
    ]);
    let projection = with_expanded_star(
        OutputSchema {
            columns: vec![
                crate::control::server::response_shape::schema::OutputColumn {
                    display_name: "id".into(),
                    lookup_key: "id".into(),
                    ty: DdlColType::Int4,
                },
                crate::control::server::response_shape::schema::OutputColumn {
                    display_name: "age".into(),
                    lookup_key: "age".into(),
                    ty: DdlColType::Int4,
                },
                crate::control::server::response_shape::schema::OutputColumn {
                    display_name: "active".into(),
                    lookup_key: "active".into(),
                    ty: DdlColType::Bool,
                },
                crate::control::server::response_shape::schema::OutputColumn {
                    display_name: "emb".into(),
                    lookup_key: "emb".into(),
                    ty: DdlColType::Float4Array,
                },
            ],
            ..OutputSchema::default()
        },
        0..4,
        StarReach::WholeRow,
    );

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(
        shaped.columns,
        vec!["id", "age", "active", "emb", "_ts_system"]
    );
    assert_eq!(
        shaped.column_types,
        vec![
            DdlColType::Int4,
            DdlColType::Int4,
            DdlColType::Bool,
            DdlColType::Float4Array,
            DdlColType::Text,
        ]
    );
}

#[test]
fn open_star_preserves_declared_column_types_and_types_dynamic_as_text() {
    let decoded = one_row(&[
        ("id", text("a")),
        ("age", Value::Integer(10)),
        ("extra", text("dyn")),
    ]);
    let projection = OutputSchema {
        columns: vec![
            crate::control::server::response_shape::schema::OutputColumn {
                display_name: "id".into(),
                lookup_key: "id".into(),
                ty: DdlColType::Text,
            },
            crate::control::server::response_shape::schema::OutputColumn {
                display_name: "age".into(),
                lookup_key: "age".into(),
                ty: DdlColType::Int4,
            },
        ],
        is_star: true,
        star: StarLayout {
            expanded: false,
            spans: vec![StarSpan {
                columns: 0..2,
                reach: StarReach::WholeRow,
                sides: Vec::new(),
            }],
            computed_keys: Vec::new(),
        },
        ..OutputSchema::default()
    };

    let shaped = shape_decoded_rows(
        decoded,
        RowContext::Flat,
        Some(&projection),
        None,
        None,
        nodedb_crs::CustomCrsSet::empty(),
    )
    .expect("shape rows");
    assert_eq!(shaped.columns, vec!["id", "age", "extra"]);
    assert_eq!(
        shaped.column_types,
        vec![DdlColType::Text, DdlColType::Int4, DdlColType::Text]
    );
}
