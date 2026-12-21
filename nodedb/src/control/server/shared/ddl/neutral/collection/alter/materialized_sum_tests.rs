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
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};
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
