use nodedb_physical::physical_plan::{DocumentOp, ExchangeMode, ExchangeOp};

use crate::control::security::redaction::{RedactionMode, RedactionPolicy, RedactionRule};

use super::*;
use nodedb_types::{DatabaseId, QualifiedCollection};

fn store_with_mask(collection: &str, role: &str, field: &str) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: 1,
        collection: collection.into(),
        display_collection: collection.into(),
        for_role: role.into(),
        rules: vec![RedactionRule {
            field: field.into(),
            mode: RedactionMode::Mask("***".into()),
        }],
    });
    store
}

fn redaction_for(collection: &str, role: &str) -> QueryRedaction {
    QueryRedaction::new(
        TenantId::new(1),
        vec![role.to_string()],
        vec![(String::new(), collection.to_string())],
    )
}

/// `has_any_rule` is the gate an encoded-value rewrite opens on: it must
/// stay shut for a role no policy names, so those bytes are never even
/// decoded, let alone re-encoded.
#[test]
fn has_any_rule_is_scoped_to_the_roles_and_collections_of_the_statement() {
    let store = store_with_mask("users", "support", "email");

    assert!(redaction_for("users", "support").has_any_rule(&store));
    assert!(!redaction_for("users", "analyst").has_any_rule(&store));
    assert!(!redaction_for("orders", "support").has_any_rule(&store));
    assert!(!redaction_for("users", "support").has_any_rule(&RedactionStore::new()));
}

/// `field_has_rule` is what a path returning a single computed value
/// refuses on, so it must answer per column, not per collection.
#[test]
fn field_has_rule_reports_the_covered_column_only() {
    let store = store_with_mask("counters", "support", "value");
    let redaction = redaction_for("counters", "support");

    assert!(redaction.field_has_rule(&store, "value"));
    assert!(!redaction.field_has_rule(&store, "other"));
    assert!(!redaction_for("counters", "analyst").field_has_rule(&store, "value"));
}

/// A minimal single-collection leaf plan.
fn scan(collection: &str) -> PhysicalPlan {
    PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, collection),
        field: "id".to_string(),
    })
}

fn hash_join(
    left_alias: Option<&str>,
    right_alias: Option<&str>,
    left_input: Option<PhysicalPlan>,
) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "workspaces"),
        right_collection: QualifiedCollection::new(DatabaseId::DEFAULT, "boards"),
        left_alias: left_alias.map(str::to_string),
        right_alias: right_alias.map(str::to_string),
        on: Vec::new(),
        join_type: "inner".into(),
        limit: 0,
        projection: Vec::new(),
        computed_projection: Vec::new(),
        join_filters: Vec::new(),
        post_filters: Vec::new(),
        left_input: left_input.map(Box::new),
        right_input: None,
        left_bitmap: None,
        right_bitmap: None,
        left_rls_filters: Vec::new(),
        right_rls_filters: Vec::new(),
        left_scan_filters: Vec::new(),
        right_scan_filters: Vec::new(),
        left_rows: Default::default(),
        right_rows: Default::default(),
    })
}

#[test]
fn single_collection_plan_uses_an_empty_qualifier() {
    assert_eq!(
        plan_source_collections(&scan("users"), DatabaseId::DEFAULT),
        vec![(String::new(), "users".to_string())]
    );
}

/// Both join sides must appear — the whole reason this does not reuse
/// `extract_collection`, which reports only the left one.
#[test]
fn join_reports_both_sides_under_their_aliases() {
    assert_eq!(
        plan_source_collections(&hash_join(Some("w"), Some("b"), None), DatabaseId::DEFAULT),
        vec![
            ("w".to_string(), "workspaces".to_string()),
            ("b".to_string(), "boards".to_string()),
        ]
    );
}

/// An unaliased side qualifies its columns with the collection name.
#[test]
fn join_without_aliases_qualifies_by_collection_name() {
    assert_eq!(
        plan_source_collections(&hash_join(None, None, None), DatabaseId::DEFAULT),
        vec![
            ("workspaces".to_string(), "workspaces".to_string()),
            ("boards".to_string(), "boards".to_string()),
        ]
    );
}

/// A resolved child plan is walked under its side's qualifier, so a
/// coordinator-resolved join side is still attributed.
#[test]
fn join_child_input_inherits_its_sides_qualifier() {
    let sources = plan_source_collections(
        &hash_join(Some("w"), Some("b"), Some(scan("audit"))),
        DatabaseId::DEFAULT,
    );
    assert!(sources.contains(&("w".to_string(), "audit".to_string())));
    assert!(sources.contains(&("b".to_string(), "boards".to_string())));
}

/// A side that embeds a join of its own keys that join's columns by the
/// side's alias. Each inner collection is a source under it, and the side
/// itself, which reads no collection, is none.
#[test]
fn a_join_nested_on_a_side_is_attributed_to_the_sides_alias() {
    let mut plan = hash_join(
        Some("d"),
        Some("b"),
        Some(hash_join(Some("t"), Some("r"), None)),
    );
    let PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection, ..
    }) = &mut plan
    else {
        panic!("expected a hash join");
    };
    *left_collection = QualifiedCollection::new(DatabaseId::DEFAULT, "");
    let sources = plan_source_collections(&plan, DatabaseId::DEFAULT);
    for (qualifier, collection) in [
        ("t", "workspaces"),
        ("r", "boards"),
        ("d", "workspaces"),
        ("d", "boards"),
        ("b", "boards"),
    ] {
        assert!(
            sources.contains(&(qualifier.to_string(), collection.to_string())),
            "{qualifier}.{collection}: {sources:?}"
        );
    }
    assert!(
        sources.iter().all(|(_, collection)| !collection.is_empty()),
        "{sources:?}"
    );
}

/// Exchange is transparent: a gathered scan is still a single-collection
/// plan with an empty qualifier.
#[test]
fn exchange_is_transparent() {
    let plan = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(scan("users")),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }));
    assert_eq!(
        plan_source_collections(&plan, DatabaseId::DEFAULT),
        vec![(String::new(), "users".to_string())]
    );
}

fn provider_scan(name: &str) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: Some(name.into()),
        rows: Vec::new(),
        sources: Vec::new(),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Current,
        spill_path: None,
    })
}

/// A continuous aggregate or catalog relation is a source keyed by its
/// name qualified for the statement's database, alone and as an
/// embedded join side.
#[test]
fn a_named_provider_is_a_source_of_the_statements_database() {
    let db = DatabaseId::new(7);
    let qualified = QualifiedCollection::new(db, "salary_1h")
        .as_str()
        .to_string();
    assert_eq!(
        plan_source_collections(&provider_scan("salary_1h"), db),
        vec![(String::new(), qualified.clone())]
    );
    let joined = plan_source_collections(
        &hash_join(Some("w"), Some("s"), Some(provider_scan("salary_1h"))),
        db,
    );
    assert!(joined.contains(&("w".to_string(), qualified)));
}

/// Rows the coordinator gathered keep the collections they came from as
/// sources, at the root and under a join side's qualifier, so a rule on
/// one of those collections still masks them.
#[test]
fn gathered_rows_are_attributed_to_their_source_collections() {
    let gathered = PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows: Vec::new(),
        sources: vec![
            GatheredSource::Collection("users".into()),
            GatheredSource::Tenant,
        ],
        filters: Vec::new(),
        rls_filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
        system_time: nodedb_types::SystemTimeScope::Current,
        spill_path: None,
    });
    assert_eq!(
        plan_source_collections(&gathered, DatabaseId::DEFAULT),
        vec![(String::new(), "users".to_string())]
    );
    let joined = plan_source_collections(
        &hash_join(Some("w"), Some("b"), Some(gathered)),
        DatabaseId::DEFAULT,
    );
    assert!(joined.contains(&("w".to_string(), "users".to_string())));

    let store = store_with_mask("users", "support", "ssn");
    let redaction = QueryRedaction::new(TenantId::new(1), vec!["support".to_string()], joined);
    assert!(redaction.field_has_rule(&store, "ssn"));
}

/// Every similarity search is a source of its collection, so a rule on
/// that collection masks its rows and refuses its filters.
#[test]
fn a_similarity_search_is_a_source_of_its_collection() {
    use nodedb_physical::physical_plan::VectorOp;

    let docs = || QualifiedCollection::new(DatabaseId::DEFAULT, "docs");
    let plans = [
        PhysicalPlan::Vector(VectorOp::SparseSearch {
            collection: docs(),
            field_name: "terms".into(),
            query_entries: vec![(1, 1.0)],
            top_k: Some(1),
            filters: Vec::new(),
            rls_filters: Vec::new(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
        PhysicalPlan::Vector(VectorOp::MultiVectorScoreSearch {
            collection: docs(),
            field_name: "tokens".into(),
            query_vector: vec![0.0],
            top_k: 1,
            ef_search: 2,
            mode: "max_sim".into(),
            system_time: nodedb_types::SystemTimeScope::Current,
        }),
    ];
    for plan in plans {
        assert_eq!(
            plan_source_collections(&plan, DatabaseId::DEFAULT),
            vec![(String::new(), docs().as_str().to_string())],
            "{plan:?}"
        );
    }
}

/// A masked column of a provider relation is rewritten in a SELECT
/// result, as a collection's is.
#[test]
fn a_redacted_provider_column_is_masked() {
    let store = store_with_mask("salary_1h", "support", "total");
    let redaction = QueryRedaction::new(
        TenantId::new(1),
        vec!["support".to_string()],
        plan_source_collections(&provider_scan("salary_1h"), DatabaseId::DEFAULT),
    );
    assert!(redaction.has_any_rule(&store));
    assert!(redaction.field_has_rule(&store, "total"));
    assert!(!redaction.field_has_rule(&store, "dept"));
}

/// A set operation masks its own rows: a mask walk takes no source from
/// it, at the root or under a tail, while a refusal walk takes them all.
#[test]
fn a_set_operation_adds_no_mask_source() {
    let set_op = PhysicalPlan::Query(QueryOp::SetOp {
        inputs: vec![scan("users"), scan("orders")],
        op: nodedb_physical::physical_plan::SetOpKind::UnionAll,
        columns: vec![vec!["id".to_string()], vec!["id".to_string()]],
        computed: vec![Vec::new(), Vec::new()],
    });
    assert_eq!(
        plan_source_collections(&set_op, DatabaseId::DEFAULT),
        vec![
            (String::new(), "users".to_string()),
            (String::new(), "orders".to_string()),
        ]
    );
    assert!(mask_source_collections(&set_op, DatabaseId::DEFAULT).is_empty());

    let tail = PhysicalPlan::Query(QueryOp::PostProcess {
        input: Box::new(set_op),
        input_rows: Default::default(),
        filters: Vec::new(),
        projection: Vec::new(),
        computed_columns: Vec::new(),
        window_functions: Vec::new(),
        sort_keys: Vec::new(),
        limit: None,
        offset: 0,
        distinct: false,
    });
    assert!(mask_source_collections(&tail, DatabaseId::DEFAULT).is_empty());
    assert_eq!(plan_source_collections(&tail, DatabaseId::DEFAULT).len(), 2);
}
