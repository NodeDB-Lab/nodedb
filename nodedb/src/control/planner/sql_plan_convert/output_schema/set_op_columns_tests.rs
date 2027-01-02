use super::*;
use nodedb_sql::types::collection::ColumnInfo;
use nodedb_sql::types::query::{EngineType, Projection};
use nodedb_sql::types_expr::{SqlDataType, SqlValue};

const DB: nodedb_types::DatabaseId = nodedb_types::DatabaseId::DEFAULT;

/// `strict` declares `a, b, c`. `loose` is schemaless.
struct Catalog;

impl SqlCatalog for Catalog {
    fn get_collection(
        &self,
        _database_id: nodedb_types::DatabaseId,
        name: &str,
    ) -> Result<Option<CollectionInfo>, SqlCatalogError> {
        let (engine, declared): (EngineType, &[&str]) = match name {
            "strict" => (EngineType::DocumentStrict, &["a", "b", "c"]),
            "loose" => (EngineType::DocumentSchemaless, &[]),
            _ => return Ok(None),
        };
        let open_schema = CollectionInfo::open_schema_for(engine);
        Ok(Some(CollectionInfo {
            name: name.to_string(),
            engine,
            columns: declared
                .iter()
                .map(|n| ColumnInfo {
                    name: (*n).to_string(),
                    data_type: SqlDataType::Int64,
                    nullable: true,
                    is_primary_key: false,
                    default: None,
                    raw_type: None,
                    int_width: None,
                    float_width: None,
                })
                .collect(),
            primary_key: None,
            has_auto_tier: false,
            indexes: Vec::new(),
            bitemporal: false,
            primary: nodedb_types::PrimaryEngine::Document,
            vector_primary: None,
            partition_strategy: nodedb_types::PartitionStrategy::CollectionHomed,
            open_schema,
            text_indexes: None,
            vector_indexes: None,
        }))
    }
}

fn scan_with(collection: &str, projection: Vec<Projection>) -> SqlPlan {
    SqlPlan::Scan {
        collection: collection.to_string(),
        alias: None,
        engine: EngineType::DocumentSchemaless,
        filters: Vec::new(),
        projection,
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        window_functions: Vec::new(),
        temporal: nodedb_sql::temporal::TemporalScope::default(),
    }
}

fn scan(collection: &str, columns: &[&str]) -> SqlPlan {
    scan_with(
        collection,
        columns
            .iter()
            .map(|c| Projection::Column((*c).to_string()))
            .collect(),
    )
}

fn star(collection: &str) -> SqlPlan {
    scan_with(collection, vec![Projection::Star])
}

fn derived(input: SqlPlan) -> SqlPlan {
    SqlPlan::Subquery {
        input: Box::new(input),
        filters: Vec::new(),
        projection: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        offset: 0,
        distinct: false,
        limit: None,
    }
}

fn keys(columns: &[&str]) -> Vec<String> {
    columns.iter().map(|c| (*c).to_string()).collect()
}

fn columns_of(branch: &SqlPlan) -> Vec<String> {
    set_op_branch(branch, &Catalog, DB)
        .expect("branch columns")
        .columns
}

#[test]
fn a_branch_names_its_columns_in_select_list_order() {
    assert_eq!(columns_of(&scan("loose", &["b", "a"])), keys(&["b", "a"]));
}

/// A `*` over a strict collection expands into its declared order, so
/// `SELECT * FROM strict UNION SELECT x, y, z FROM loose` compares `a`
/// with `x`, `b` with `y` and `c` with `z`.
#[test]
fn a_strict_star_expands_into_declared_order() {
    let columns = vec![
        columns_of(&star("strict")),
        columns_of(&scan("loose", &["x", "y", "z"])),
    ];
    assert_eq!(columns[0], keys(&["a", "b", "c"]));
    assert!(check_set_op_arity(&columns).is_ok());
}

/// A strict `*` has a column count, so a branch of another count is
/// SQL's arity error.
#[test]
fn a_strict_star_of_another_arity_is_refused() {
    let columns = vec![
        columns_of(&star("strict")),
        columns_of(&scan("loose", &["x", "y"])),
    ];
    assert!(matches!(
        check_set_op_arity(&columns),
        Err(SqlError::Arity { .. })
    ));
}

/// A `*` over a schemaless collection, or with no catalog, has no order.
#[test]
fn a_schemaless_star_declares_no_positions() {
    assert!(columns_of(&star("loose")).is_empty());
    assert!(
        set_op_branch(&star("strict"), &NoCollectionCatalog, DB)
            .expect("branch columns")
            .columns
            .is_empty()
    );
}

/// A derived table's `*` takes its body's positions: known for a body
/// with a SELECT list or a strict `*`, unknown for a schemaless `*`.
#[test]
fn a_derived_table_star_takes_its_body_positions() {
    assert_eq!(
        columns_of(&derived(scan("loose", &["q", "p"]))),
        keys(&["q", "p"])
    );
    assert_eq!(columns_of(&derived(star("strict"))), keys(&["a", "b", "c"]));
    assert!(columns_of(&derived(star("loose"))).is_empty());
}

/// A CTE read with `*` takes its definition body's positions.
#[test]
fn a_cte_star_takes_its_definition_positions() {
    let cte = |body: SqlPlan| {
        SqlPlan::Cte(CtePlan {
            definitions: vec![("d".to_string(), body)],
            outer: Box::new(star("d")),
        })
    };
    assert_eq!(
        columns_of(&cte(scan("loose", &["q", "p"]))),
        keys(&["q", "p"])
    );
    assert!(columns_of(&cte(star("loose"))).is_empty());
}

/// A constant branch (`SELECT 1 UNION SELECT 2`) is positional. Each
/// cell's key is the per-column key its row is written under, so a
/// repeated output name keeps a distinct position.
#[test]
fn constant_branches_are_positional() {
    let constant = |columns: &[&str]| SqlPlan::ConstantResult {
        columns: keys(columns),
        values: columns.iter().map(|_| SqlValue::Int(1)).collect(),
        cast_types: columns.iter().map(|_| None).collect(),
        volatile: false,
    };
    assert_eq!(columns_of(&constant(&["?column?"])), keys(&["?column?"]));
    assert_eq!(
        columns_of(&constant(&["a", "a"])),
        crate::control::server::response_shape::project::cell_keys(&keys(&["a", "a"]))
    );
}

#[test]
fn branches_of_different_column_counts_are_refused() {
    let two = keys(&["a", "b"]);
    let one = keys(&["x"]);
    assert!(matches!(
        check_set_op_arity(&[two.clone(), one]),
        Err(SqlError::Arity { .. })
    ));
    assert!(check_set_op_arity(&[two.clone(), two.clone()]).is_ok());
    assert!(check_set_op_arity(&[two, Vec::new()]).is_ok());
}
