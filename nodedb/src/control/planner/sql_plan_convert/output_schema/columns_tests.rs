use super::*;

#[test]
fn bare_column_uses_matching_type_from_map() {
    let mut types = HashMap::new();
    types.insert("foo".to_string(), DdlColType::Int8);
    let p = Projection::Column("foo".to_string());
    let col =
        projection_to_column(&p, ColumnTypes::single(&types), false).expect("Some for Column");
    assert_eq!(col.lookup_key, "foo");
    assert_eq!(col.display_name, "foo");
    assert_eq!(col.ty, DdlColType::Int8);
}

#[test]
fn qualified_column_display_is_last_segment() {
    let types = HashMap::new();
    let p = Projection::Column("t.bar".to_string());
    let col =
        projection_to_column(&p, ColumnTypes::single(&types), false).expect("Some for Column");
    assert_eq!(col.lookup_key, "t.bar");
    assert_eq!(col.display_name, "bar");
    assert_eq!(col.ty, DdlColType::Text);
}

#[test]
fn computed_uses_alias_for_both_and_defaults_to_text() {
    let types = HashMap::new();
    let p = Projection::Computed {
        expr: nodedb_sql::types_expr::SqlExpr::Wildcard,
        alias: "total".to_string(),
    };
    let col =
        projection_to_column(&p, ColumnTypes::single(&types), false).expect("Some for Computed");
    assert_eq!(col.lookup_key, "total");
    assert_eq!(col.display_name, "total");
    assert_eq!(col.ty, DdlColType::Text);
}

#[test]
fn cp_computed_accessor_is_int8_under_its_alias() {
    let types = HashMap::new();
    let nextval = SqlExpr::Function {
        name: "nextval".to_string(),
        args: vec![SqlExpr::Literal(nodedb_sql::types_expr::SqlValue::String(
            "s".to_string(),
        ))],
        distinct: false,
    };
    let bare = Projection::CpComputed {
        expr: nextval.clone(),
        alias: "nextval".to_string(),
    };
    let col = projection_to_column(&bare, ColumnTypes::single(&types), false)
        .expect("Some for CpComputed");
    assert_eq!(col.display_name, "nextval");
    assert_eq!(col.lookup_key, "nextval");
    assert_eq!(col.ty, DdlColType::Int8);

    let wider = Projection::CpComputed {
        expr: SqlExpr::BinaryOp {
            left: Box::new(nextval),
            op: nodedb_sql::types_expr::BinaryOp::Gt,
            right: Box::new(SqlExpr::Literal(nodedb_sql::types_expr::SqlValue::Int(0))),
        },
        alias: "positive".to_string(),
    };
    let col = projection_to_column(&wider, ColumnTypes::single(&types), false)
        .expect("Some for CpComputed");
    assert_eq!(col.lookup_key, "positive");
    assert_eq!(col.ty, DdlColType::Bool);
}

#[test]
fn cp_computed_entries_are_collected_in_select_list_order() {
    let types = HashMap::new();
    let accessor = |name: &str| SqlExpr::Function {
        name: name.to_string(),
        args: vec![SqlExpr::Literal(nodedb_sql::types_expr::SqlValue::String(
            "s".to_string(),
        ))],
        distinct: false,
    };
    let projection = vec![
        Projection::Column("id".to_string()),
        Projection::CpComputed {
            expr: accessor("nextval"),
            alias: "n".to_string(),
        },
        Projection::CpComputed {
            expr: accessor("currval"),
            alias: "c".to_string(),
        },
    ];
    let schema = schema_from_star_sides(
        &projection,
        ColumnTypes::single(&types),
        &[StarSide::single(Vec::new(), false)],
        false,
    );
    assert_eq!(schema.columns.len(), 3);
    assert_eq!(schema.columns[1].display_name, "n");
    assert_eq!(schema.columns[2].display_name, "c");
    let aliases: Vec<&str> = schema
        .cp_computed
        .iter()
        .map(|c| c.alias.as_str())
        .collect();
    assert_eq!(aliases, ["n", "c"]);
    assert!(matches!(
        &schema.cp_computed[0].expr,
        crate::bridge::expr_eval::SqlExpr::Function { name, .. } if name == "nextval"
    ));
}

fn out(names: &[&str]) -> Vec<OutputColumn> {
    names
        .iter()
        .map(|&n| OutputColumn {
            display_name: n.rsplit('.').next().unwrap_or(n).to_string(),
            lookup_key: n.to_string(),
            ty: DdlColType::Text,
        })
        .collect()
}

fn keys_of(schema: &OutputSchema) -> Vec<&str> {
    schema
        .columns
        .iter()
        .map(|c| c.lookup_key.as_str())
        .collect()
}

/// A star over a closed side expands in the side's order and is marked
/// expanded. Over an open side it still lists the declared columns, but
/// the shaper reads the star from the rows.
#[test]
fn a_star_is_expanded_only_over_a_closed_side() {
    let types = HashMap::new();
    let closed = StarSide::single(out(&["b", "a", "id"]), true);
    let schema = schema_from_star_sides(
        &[Projection::Star],
        ColumnTypes::single(&types),
        &[closed],
        false,
    );
    assert_eq!(keys_of(&schema), ["b", "a", "id"]);
    assert!(schema.is_star && schema.star.expanded);
    assert_eq!(schema.star.spans[0].columns, 0..3);
    assert_eq!(schema.star.spans[0].reach, StarReach::WholeRow);

    let open = StarSide::single(out(&["id"]), false);
    let schema = schema_from_star_sides(
        &[Projection::Star],
        ColumnTypes::single(&types),
        &[open],
        false,
    );
    assert_eq!(keys_of(&schema), ["id"]);
    assert!(schema.is_star && !schema.star.expanded);

    let named = schema_from_star_sides(
        &[Projection::Column("a".into())],
        ColumnTypes::single(&types),
        &[],
        false,
    );
    assert!(!named.is_star && !named.star.expanded && named.star.spans.is_empty());
}

/// A join star lists the sides in order. A qualified star reaches the
/// side its alias or its collection name names, and no other.
#[test]
fn a_qualified_star_reaches_only_its_side() {
    let types = HashMap::new();
    let side = |names: &[&str], columns: &[&str]| StarSide {
        names: names.iter().map(|n| (*n).to_string()).collect(),
        qualifier: names.last().map(|n| (*n).to_string()),
        unlisted_keys: true,
        columns: out(columns),
        closed: true,
    };
    let sides = [
        side(&["orders", "o"], &["o.id", "o.amount"]),
        side(&["users", "u"], &["u.id", "u.name"]),
    ];

    let star = schema_from_star_sides(
        &[Projection::Star],
        ColumnTypes::single(&types),
        &sides,
        false,
    );
    assert_eq!(keys_of(&star), ["o.id", "o.amount", "u.id", "u.name"]);
    assert!(star.star.expanded);
    assert_eq!(
        star.star.spans[0].reach,
        StarReach::Sides(vec!["o".into(), "u".into()])
    );

    let right = schema_from_star_sides(
        &[
            Projection::QualifiedStar("users".into()),
            Projection::Column("o.amount".into()),
        ],
        ColumnTypes::single(&types),
        &sides,
        false,
    );
    assert_eq!(keys_of(&right), ["u.id", "u.name", "o.amount"]);
    assert!(right.star.expanded);
    assert_eq!(right.star.spans[0].columns, 0..2);
    assert_eq!(
        right.star.spans[0].reach,
        StarReach::Sides(vec!["u".into()])
    );

    let unknown = schema_from_star_sides(
        &[Projection::QualifiedStar("x".into())],
        ColumnTypes::single(&types),
        &sides,
        false,
    );
    assert!(unknown.is_star && !unknown.star.expanded);
    assert_eq!(
        unknown.star.spans[0].reach,
        StarReach::Sides(vec!["x".into()])
    );
}

/// `bt_col` is a bitemporal columnar `(id, v)`. `bt_strict` is a
/// bitemporal strict `(b, id)` whose catalog lists the hidden slots.
/// `loose` is schemaless.
struct StorageCatalog;

impl SqlCatalog for StorageCatalog {
    fn get_collection(
        &self,
        _database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::catalog::SqlCatalogError>
    {
        use nodedb_sql::types::query::EngineType;
        let (engine, declared): (EngineType, &[&str]) = match name {
            "bt_col" => (EngineType::Columnar, &["id", "v"]),
            "bt_strict" => (
                EngineType::DocumentStrict,
                &[
                    "__system_from_ms",
                    "__valid_from_ms",
                    "__valid_until_ms",
                    "b",
                    "id",
                ],
            ),
            "loose" => (EngineType::DocumentSchemaless, &["id"]),
            "kv_named" => (EngineType::KeyValue, &["k", "v"]),
            _ => return Ok(None),
        };
        let primary_key = (name == "kv_named").then(|| "k".to_string());
        Ok(Some(nodedb_sql::types::CollectionInfo {
            name: name.to_string(),
            engine,
            columns: declared
                .iter()
                .map(|n| nodedb_sql::types::collection::ColumnInfo {
                    name: (*n).to_string(),
                    data_type: nodedb_sql::types_expr::SqlDataType::Int64,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                })
                .collect(),
            primary_key,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: true,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(engine),
            text_indexes: None,
            vector_indexes: None,
        }))
    }
}

fn storage_keys(collection: &str) -> Option<Vec<String>> {
    storage_columns_for(
        &StorageCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        collection,
    )
    .expect("catalog answers")
    .map(|columns| columns.into_iter().map(|c| c.lookup_key).collect())
}

/// A bitemporal columnar relation stores the triple first. A strict one
/// hides its `__*_ms` slots. A schemaless one has no storage order.
#[test]
fn storage_columns_follow_the_stored_row() {
    assert_eq!(
        storage_keys("bt_col").expect("closed"),
        ["_ts_system", "_ts_valid_from", "_ts_valid_until", "id", "v"]
    );
    assert_eq!(storage_keys("bt_strict").expect("closed"), ["b", "id"]);
    assert_eq!(storage_keys("loose"), None);
    assert_eq!(storage_keys("missing"), None);

    let strict_audit: Vec<String> = storage_columns_for_scope(
        &StorageCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        "bt_strict",
        true,
    )
    .expect("catalog answers")
    .expect("closed")
    .into_iter()
    .map(|c| c.lookup_key)
    .collect();
    assert_eq!(
        strict_audit,
        ["b", "id", "_ts_system", "_ts_valid_from", "_ts_valid_until"]
    );

    let col_audit: Vec<String> = storage_columns_for_scope(
        &StorageCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        "bt_col",
        true,
    )
    .expect("catalog answers")
    .expect("closed")
    .into_iter()
    .map(|c| c.lookup_key)
    .collect();
    assert_eq!(
        col_audit,
        ["_ts_system", "_ts_valid_from", "_ts_valid_until", "id", "v"]
    );
}

/// A KV key column named `k` reads the `key` field the row carries the
/// stored key under, and still displays as `k`.
#[test]
fn a_kv_key_column_reads_the_stored_key_field() {
    let columns = storage_columns_for(
        &StorageCatalog,
        nodedb_types::DatabaseId::DEFAULT,
        "kv_named",
    )
    .expect("catalog answers")
    .expect("closed");
    let pairs: Vec<(&str, &str)> = columns
        .iter()
        .map(|c| (c.display_name.as_str(), c.lookup_key.as_str()))
        .collect();
    assert_eq!(pairs, [("k", "key"), ("v", "v")]);
}

/// A star repeats a column an earlier entry already names, as
/// PostgreSQL does.
#[test]
fn a_star_repeats_a_column_a_named_entry_reads() {
    let types = HashMap::new();
    let side = StarSide::single(out(&["b", "a", "id"]), true);
    let projection = [
        Projection::Computed {
            expr: SqlExpr::Column {
                table: None,
                name: "a".into(),
            },
            alias: "x".into(),
        },
        Projection::Star,
    ];
    let schema = schema_from_star_sides(&projection, ColumnTypes::single(&types), &[side], false);
    let names: Vec<&str> = schema
        .columns
        .iter()
        .map(|c| c.display_name.as_str())
        .collect();
    assert_eq!(names, ["x", "b", "a", "id"]);
    assert_eq!(keys_of(&schema), ["a", "b", "a", "id"]);
    assert!(schema.star.expanded);
    assert_eq!(schema.star.spans[0].columns, 1..4);
    // A renamed column writes no key of its own.
    assert!(schema.star.computed_keys.is_empty());
}

/// An evaluated entry writes its alias into the row, so a star derived
/// from the rows leaves that key out.
#[test]
fn a_computed_alias_is_a_key_no_star_lists() {
    let types = HashMap::new();
    let side = StarSide::single(out(&["id"]), false);
    let projection = [
        Projection::CpComputed {
            expr: SqlExpr::Function {
                name: "upper".into(),
                args: vec![SqlExpr::Column {
                    table: None,
                    name: "id".into(),
                }],
                distinct: false,
            },
            alias: "u".into(),
        },
        Projection::Star,
    ];
    let schema = schema_from_star_sides(&projection, ColumnTypes::single(&types), &[side], false);
    assert_eq!(schema.star.computed_keys, ["u"]);
    assert_eq!(schema.star.spans[0].columns, 1..2);
    assert!(!schema.star.expanded);
}

#[test]
fn star_returns_none() {
    let types = HashMap::new();
    assert!(projection_to_column(&Projection::Star, ColumnTypes::single(&types), false).is_none());
    assert!(
        projection_to_column(
            &Projection::QualifiedStar("t".to_string()),
            ColumnTypes::single(&types),
            false
        )
        .is_none()
    );
}
