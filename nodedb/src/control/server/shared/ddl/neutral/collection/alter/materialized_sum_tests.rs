use super::*;

/// `entries -> accounts`: writes to `entries` maintain `accounts.balance`.
fn binding(source: &str, target: &str) -> MaterializedSumDef {
    MaterializedSumDef {
        target_collection: target.to_string(),
        target_column: "balance".to_string(),
        source_collection: source.to_string(),
        join_column: "account_id".to_string(),
        value_expr: SqlExpr::Column("amount".to_string()),
    }
}

#[test]
fn independent_binding_is_accepted() {
    let existing = vec![binding("entries", "accounts")];
    assert!(validate_binding_depth(&existing, "budgets", "line_items").is_ok());
}

#[test]
fn first_binding_is_accepted() {
    assert!(validate_binding_depth(&[], "accounts", "entries").is_ok());
}

#[test]
fn second_binding_onto_the_same_target_is_accepted() {
    // Two sources fanning into one target is still depth 1.
    let existing = vec![binding("entries", "accounts")];
    assert!(validate_binding_depth(&existing, "accounts", "adjustments").is_ok());
}

/// One source driving TWO bindings that read the SAME join column into
/// DIFFERENT targets is legal, and must stay legal.
///
/// It is still depth 1 — neither target feeds anything and the source is fed
/// by nothing — so the chain rule has nothing to say about it. Nothing else
/// needs to: the resolution a write carries is keyed on the
/// `(target collection, join value)` PAIR, so each binding resolves, defers
/// and folds against its own target row independently. There is nothing left
/// for a DDL-time guard to protect, and refusing the shape here will reject
/// a schema the engine now maintains correctly.
#[test]
fn a_second_binding_on_the_same_source_and_join_column_is_accepted() {
    let existing = vec![binding("entries", "accounts")];
    assert!(validate_binding_depth(&existing, "audit_totals", "entries").is_ok());
}

#[test]
fn extending_an_existing_target_into_a_source_is_rejected() {
    // entries -> accounts already exists; accounts -> ledger will chain.
    let existing = vec![binding("entries", "accounts")];
    let error = validate_binding_depth(&existing, "ledger", "accounts")
        .expect_err("a two-hop chain must be refused");
    assert_eq!(error.sqlstate, "0A000");
    assert!(error.message.contains("accounts"), "{}", error.message);
    assert!(error.message.contains("ledger"), "{}", error.message);
    assert!(
        error
            .message
            .contains("a materialized-sum target cannot also be a source"),
        "{}",
        error.message
    );
}

#[test]
fn feeding_an_existing_source_is_rejected() {
    // entries -> accounts already exists; raw_events -> entries will chain.
    let existing = vec![binding("entries", "accounts")];
    let error = validate_binding_depth(&existing, "entries", "raw_events")
        .expect_err("a two-hop chain must be refused");
    assert_eq!(error.sqlstate, "0A000");
    assert!(error.message.contains("entries"), "{}", error.message);
    assert!(error.message.contains("raw_events"), "{}", error.message);
}

#[test]
fn self_binding_is_rejected() {
    let error = validate_binding_depth(&[], "accounts", "accounts")
        .expect_err("a self-referential binding must be refused");
    assert_eq!(error.sqlstate, "0A000");
    assert!(error.message.contains("accounts"), "{}", error.message);
}

#[test]
fn cycle_closing_an_existing_binding_is_rejected() {
    // entries -> accounts already exists; accounts -> entries closes a cycle.
    let existing = vec![binding("entries", "accounts")];
    let error = validate_binding_depth(&existing, "entries", "accounts")
        .expect_err("a cycle must be refused");
    assert_eq!(error.sqlstate, "0A000");
}

#[test]
fn longer_chain_is_rejected_at_every_extension_point() {
    let existing = vec![binding("a", "b"), binding("c", "d")];
    // b -> c will join the two independent edges into a -> b -> c -> d.
    assert!(validate_binding_depth(&existing, "c", "b").is_err());
}

#[test]
fn validate_sum_collection_allows_documents_and_refuses_other_engines() {
    use nodedb_types::{PrimaryEngine, VectorPrimaryConfig};

    for role in ["source", "target"] {
        let schemaless = StoredCollection::new(1, "docs", "owner");
        assert!(validate_sum_collection(&schemaless, role).is_ok());

        let mut strict = StoredCollection::new(1, "strict_docs", "owner");
        strict.collection_type = CollectionType::strict(
            StrictSchema::new(vec![
                ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ])
            .expect("schema"),
        );
        assert!(validate_sum_collection(&strict, role).is_ok());

        let mut crdt = StoredCollection::new(1, "crdt_docs", "owner");
        crdt.crdt = true;
        assert_eq!(
            validate_sum_collection(&crdt, role).unwrap_err().sqlstate,
            "0A000"
        );

        let mut kv = StoredCollection::new(1, "kv_items", "owner");
        kv.collection_type = CollectionType::kv(
            StrictSchema::new(vec![
                ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ])
            .expect("schema"),
        );
        assert_eq!(
            validate_sum_collection(&kv, role).unwrap_err().sqlstate,
            "0A000"
        );

        for ct in [
            CollectionType::columnar(),
            CollectionType::timeseries("ts", "1h"),
            CollectionType::spatial("geom"),
        ] {
            let mut c = StoredCollection::new(1, "col", "owner");
            c.collection_type = ct;
            assert_eq!(
                validate_sum_collection(&c, role).unwrap_err().sqlstate,
                "0A000"
            );
        }

        let mut vec_primary = StoredCollection::new(1, "vec_docs", "owner");
        vec_primary.primary = PrimaryEngine::Vector;
        vec_primary.vector_primary = Some(VectorPrimaryConfig {
            vector_field: "emb".to_string(),
            dim: 4,
            ..VectorPrimaryConfig::default()
        });
        assert_eq!(
            validate_sum_collection(&vec_primary, role)
                .unwrap_err()
                .sqlstate,
            "0A000"
        );
    }
}

fn strict(name: &str, columns: Vec<ColumnDef>) -> StoredCollection {
    let mut coll = StoredCollection::new(1, name, "owner");
    coll.collection_type = CollectionType::strict(StrictSchema::new(columns).expect("schema"));
    coll
}

fn keyed_accounts() -> StoredCollection {
    strict(
        "accounts",
        vec![
            ColumnDef::required("code", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("acct", ColumnType::String),
        ],
    )
}

fn schemaless(name: &str, key: Option<&str>, fields: &[(&str, &str)]) -> StoredCollection {
    let mut coll = StoredCollection::new(1, name, "owner");
    coll.declared_primary_key = key.into_iter().map(str::to_string).collect();
    coll.fields = fields
        .iter()
        .map(|(name, declared)| (name.to_string(), declared.to_string()))
        .collect();
    coll
}

#[test]
fn join_target_must_be_the_row_key() {
    for (target, key, other) in [
        (keyed_accounts(), "code", "acct"),
        (schemaless("accounts", Some("code"), &[]), "code", "id"),
        (schemaless("accounts", None, &[]), "id", "name"),
    ] {
        assert!(validate_join_target(&target, "entries", key).is_ok());
        let error = validate_join_target(&target, "entries", other).expect_err("not the key");
        assert_eq!(error.sqlstate, "0A000");
        assert!(
            error.message.contains(&format!("accounts.{other}"))
                && error.message.contains(&format!("the row key is '{key}'")),
            "{}",
            error.message
        );
    }
}

#[test]
fn join_target_of_a_strict_collection_with_no_declared_key_is_refused() {
    let target = strict(
        "accounts",
        vec![
            ColumnDef::required("_rowid", ColumnType::Int64).with_primary_key(),
            ColumnDef::nullable("id", ColumnType::String),
        ],
    );
    for column in ["id", "_rowid"] {
        let error = validate_join_target(&target, "entries", column).expect_err(column);
        assert_eq!(error.sqlstate, "0A000");
        assert!(
            error.message.contains("has no declared PRIMARY KEY"),
            "{}",
            error.message
        );
    }
}

#[test]
fn strict_total_column_must_be_decimal() {
    let target = keyed_accounts();
    for declared in ["DECIMAL", "NUMERIC(18,2)", "DECIMAL DEFAULT 0"] {
        assert!(
            validate_total_column_type(&target, "balance", declared).is_ok(),
            "{declared}"
        );
    }
    for declared in ["BOOL", "TEXT", "INT", "BIGINT", "FLOAT"] {
        let error = validate_total_column_type(&target, "balance", declared).expect_err(declared);
        assert_eq!(error.sqlstate, "42804", "{declared}");
    }
    let untyped_target = schemaless("accounts", None, &[]);
    assert!(validate_total_column_type(&untyped_target, "balance", "TEXT").is_ok());
}

#[test]
fn strict_source_declares_the_join_column_and_a_numeric_value() {
    let source = strict(
        "entries",
        vec![
            ColumnDef::required("id", ColumnType::String).with_primary_key(),
            ColumnDef::nullable("acct", ColumnType::String),
            ColumnDef::nullable("amount", ColumnType::Decimal(None)),
            ColumnDef::nullable("qty", ColumnType::Int64),
            ColumnDef::nullable("rate", ColumnType::Float64),
            ColumnDef::nullable("memo", ColumnType::String),
            ColumnDef::nullable("flag", ColumnType::Bool),
        ],
    );
    let check = |join: &str, value: &str| {
        validate_source_columns(&source, join, &SqlExpr::Column(value.to_string()))
    };
    for value in ["amount", "qty", "rate"] {
        assert!(check("acct", value).is_ok(), "{value}");
    }
    for (join, value) in [("acctx", "amount"), ("acct", "amuont")] {
        let error = check(join, value).expect_err("an undeclared column");
        assert_eq!(error.sqlstate, "42703", "{join} {value}");
    }
    for value in ["memo", "flag", "id"] {
        let error = check("acct", value).expect_err(value);
        assert_eq!(error.sqlstate, "42804", "{value}");
    }
}

#[test]
fn schemaless_source_checks_the_value_columns_it_declares() {
    let source = schemaless(
        "entries",
        None,
        &[
            ("amount", "DECIMAL(18,2) NOT NULL"),
            ("memo", "TEXT"),
            ("loose", "any"),
            ("rate", "FLOAT(10)"),
            ("qty", "int"),
        ],
    );
    let check =
        |value: &str| validate_source_columns(&source, "acct", &SqlExpr::Column(value.to_string()));
    // `amuont` is undeclared: a schemaless row can carry it.
    for value in ["amount", "loose", "rate", "qty", "amuont"] {
        assert!(check(value).is_ok(), "{value}");
    }
    let error = check("memo").expect_err("a TEXT value column");
    assert_eq!(error.sqlstate, "42804");
}
