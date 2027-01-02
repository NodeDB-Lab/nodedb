use super::*;
use nodedb_sql::types::collection::ColumnInfo;
use nodedb_sql::types::query::EngineType;
use nodedb_sql::types_expr::SqlDataType;

/// Two collections whose `id` columns differ in type, plus a `ts`
/// declared only on `events`.
struct TwoSideCatalog;

fn column(name: &str, ty: SqlDataType) -> ColumnInfo {
    ColumnInfo {
        name: name.to_string(),
        data_type: ty,
        nullable: true,
        is_primary_key: false,
        default: None,
        raw_type: None,
        int_width: None,
        float_width: None,
    }
}

impl SqlCatalog for TwoSideCatalog {
    fn get_collection(
        &self,
        _database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Result<Option<nodedb_sql::types::CollectionInfo>, nodedb_sql::catalog::SqlCatalogError>
    {
        let (engine, columns) = match name {
            "events" => (
                EngineType::DocumentStrict,
                vec![
                    column("ts", SqlDataType::Timestamp),
                    column("id", SqlDataType::Int64),
                ],
            ),
            "hosts" => (
                EngineType::DocumentStrict,
                vec![column("id", SqlDataType::String)],
            ),
            "loose" => (
                EngineType::DocumentSchemaless,
                vec![column("id", SqlDataType::String)],
            ),
            _ => return Ok(None),
        };
        Ok(Some(nodedb_sql::types::CollectionInfo {
            name: name.to_string(),
            engine,
            columns,
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema: nodedb_sql::types::CollectionInfo::open_schema_for(engine),
            text_indexes: None,
            vector_indexes: None,
        }))
    }
}

fn scan(collection: &str, alias: Option<&str>) -> SqlPlan {
    SqlPlan::Scan {
        collection: collection.to_string(),
        alias: alias.map(str::to_string),
        engine: EngineType::DocumentStrict,
        filters: Vec::new(),
        projection: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::temporal::TemporalScope::default(),
    }
}

/// A column declared on one side only keeps that side's catalog type,
/// under both its qualified and its bare name.
#[test]
fn a_column_unique_to_one_side_keeps_its_type() {
    let types = join_column_types(
        &scan("events", None),
        &scan("hosts", None),
        &TwoSideCatalog,
        nodedb_types::DatabaseId::DEFAULT,
    )
    .expect("types derive");
    assert_eq!(types.get("events.ts"), Some(&DdlColType::Timestamp));
    assert_eq!(types.get("ts"), Some(&DdlColType::Timestamp));
}

/// An alias qualifies the same columns the collection name does.
#[test]
fn an_alias_names_the_same_side() {
    let types = join_column_types(
        &scan("events", Some("e")),
        &scan("hosts", None),
        &TwoSideCatalog,
        nodedb_types::DatabaseId::DEFAULT,
    )
    .expect("types derive");
    assert_eq!(types.get("e.ts"), Some(&DdlColType::Timestamp));
    assert_eq!(types.get("events.ts"), Some(&DdlColType::Timestamp));
}

/// A bare name two sides declare with different types cannot be
/// attributed, so it stays `Text` while the qualified names keep theirs.
#[test]
fn an_ambiguous_bare_name_stays_text() {
    let types = join_column_types(
        &scan("events", None),
        &scan("hosts", None),
        &TwoSideCatalog,
        nodedb_types::DatabaseId::DEFAULT,
    )
    .expect("types derive");
    assert_eq!(types.get("id"), Some(&DdlColType::Text));
    assert_eq!(types.get("events.id"), Some(&DdlColType::Int8));
    assert_eq!(types.get("hosts.id"), Some(&DdlColType::Text));
}

/// A derived side plans to a one-definition CTE. Its columns carry the
/// types the body announces, under the derived alias.
#[test]
fn a_derived_side_takes_its_body_types() {
    let body = SqlPlan::Scan {
        collection: "events".to_string(),
        alias: None,
        engine: EngineType::DocumentStrict,
        filters: Vec::new(),
        projection: vec![
            nodedb_sql::types::query::Projection::Column("ts".to_string()),
            nodedb_sql::types::query::Projection::Computed {
                expr: nodedb_sql::types_expr::SqlExpr::Column {
                    table: None,
                    name: "id".to_string(),
                },
                alias: "event_id".to_string(),
            },
        ],
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::temporal::TemporalScope::default(),
    };
    let derived = SqlPlan::Cte(CtePlan {
        definitions: vec![("d".to_string(), body)],
        outer: Box::new(scan("d", Some("d"))),
    });
    let types = join_column_types(
        &scan("hosts", Some("h")),
        &derived,
        &TwoSideCatalog,
        nodedb_types::DatabaseId::DEFAULT,
    )
    .expect("types derive");
    assert_eq!(types.get("d.ts"), Some(&DdlColType::Timestamp));
    assert_eq!(types.get("d.event_id"), Some(&DdlColType::Int8));
    assert_eq!(types.get("h.id"), Some(&DdlColType::Text));
}

/// Joining an open schemaless side with a closed declared side preserves both
/// sides: the schemaless side stays open and the declared side stays closed in
/// declared column order.
#[test]
fn join_star_sides_preserves_closed_side_beside_open_schemaless_side() {
    let sides = join_star_sides(
        &scan("loose", Some("t")),
        &scan("events", Some("e")),
        JoinType::Inner,
        &TwoSideCatalog,
        nodedb_types::DatabaseId::DEFAULT,
    )
    .expect("sides derive")
    .expect("both sides resolved");
    assert_eq!(sides.len(), 2);
    assert!(!sides[0].closed);
    assert_eq!(sides[0].qualifier.as_deref(), Some("t"));
    assert!(sides[1].closed);
    assert_eq!(sides[1].qualifier.as_deref(), Some("e"));
    let event_cols: Vec<&str> = sides[1]
        .columns
        .iter()
        .map(|c| c.lookup_key.as_str())
        .collect();
    assert_eq!(event_cols, ["e.ts", "e.id"]);
}
