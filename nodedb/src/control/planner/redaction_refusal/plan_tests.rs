use nodedb_physical::physical_plan::{
    AggregateSpec, DocumentOp, ExchangeMode, ExchangeOp, GraphOp, GroupKeySpec,
};

use crate::control::security::redaction::{
    RedactionMode, RedactionPolicy, RedactionRule, RedactionStore,
};

use super::*;

const TENANT: u64 = 1;

fn store_with_rule(collection: &str, role: &str, field: &str) -> RedactionStore {
    let store = RedactionStore::new();
    store.create_policy(RedactionPolicy {
        name: format!("{collection}_{role}_{field}"),
        tenant_id: TENANT,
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

/// An authenticated session holding exactly `role`.
///
/// The role list is overwritten after construction because a redaction
/// policy is keyed on an arbitrary role NAME, which the built-in `Role`
/// enum cannot express.
fn auth_with_role(role: &str) -> AuthContext {
    use crate::control::security::identity::{
        AuthMethod, AuthenticatedIdentity, DatabaseSet, Role,
    };

    let identity = AuthenticatedIdentity::new_regular(
        42,
        "alice",
        TenantId::new(TENANT),
        AuthMethod::ScramSha256,
        vec![Role::ReadWrite],
        None,
        DatabaseSet::Some(smallvec::smallvec![nodedb_types::id::DatabaseId::DEFAULT]),
    );
    let mut auth = AuthContext::from_identity(&identity, "s_test".into());
    auth.roles = vec![role.to_string()];
    auth
}

fn agg_spec(function: &str, field: &str) -> AggregateSpec {
    AggregateSpec {
        function: function.into(),
        alias: format!("{function}_{field}"),
        user_alias: None,
        field: field.into(),
        expr: None,
        param: None,
    }
}

fn aggregate_plan(collection: &str, specs: Vec<AggregateSpec>) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Aggregate {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            collection,
        ),
        input: None,
        group_by: Vec::<GroupKeySpec>::new(),
        aggregates: specs,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        having: Vec::new(),
        limit: 0,
        sub_group_by: Vec::new(),
        sub_aggregates: Vec::new(),
        grouping_sets: Vec::new(),
        sort_keys: Vec::new(),
        group_key_aliases: Vec::new(),
    })
}

fn check(plan: &PhysicalPlan, store: &RedactionStore, role: &str) -> crate::Result<()> {
    refuse_unredactable_plan(
        plan,
        TenantId::new(TENANT),
        nodedb_types::id::DatabaseId::DEFAULT,
        &auth_with_role(role),
        store,
    )
}

fn assert_refused(result: crate::Result<()>) {
    match result {
        Err(crate::Error::RejectedAuthz { .. }) => {}
        other => panic!("expected RejectedAuthz refusal, got {other:?}"),
    }
}

/// `MIN(<redacted col>)` is computed over the stored values, so it is
/// refused for a role the policy names.
#[test]
fn aggregate_over_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = aggregate_plan("users", vec![agg_spec("min", "ssn")]);
    assert_refused(check(&plan, &store, "support"));
}

/// The same aggregate for a role the policy does not name still runs.
#[test]
fn aggregate_is_allowed_for_a_role_without_the_rule() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = aggregate_plan("users", vec![agg_spec("min", "ssn")]);
    assert!(check(&plan, &store, "analyst").is_ok());
}

/// The refusal is per column: a rule on `ssn` must not block `MAX(age)`.
#[test]
fn aggregate_over_an_unruled_column_is_allowed() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = aggregate_plan("users", vec![agg_spec("max", "age")]);
    assert!(check(&plan, &store, "support").is_ok());
}

/// `COUNT(*)` reads no column value, so it is never refused.
#[test]
fn count_star_is_allowed_on_a_redacted_collection() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = aggregate_plan("users", vec![agg_spec("count", "*")]);
    assert!(check(&plan, &store, "support").is_ok());
}

/// An aggregate whose argument is an expression still reads the column
/// the expression references.
#[test]
fn aggregate_over_an_expression_reading_the_column_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let mut spec = agg_spec("max", "*");
    spec.expr = Some(nodedb_query::expr::SqlExpr::Function {
        name: "length".into(),
        args: vec![nodedb_query::expr::SqlExpr::Column("ssn".into())],
    });
    let plan = aggregate_plan("users", vec![spec]);
    assert_refused(check(&plan, &store, "support"));
}

/// An aggregate buried under `Exchange` is still caught — the converter
/// wraps every sharded aggregate before this pass runs.
#[test]
fn aggregate_under_exchange_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(aggregate_plan("users", vec![agg_spec("min", "ssn")])),
        mode: ExchangeMode::Gather { as_aggregate: true },
    }));
    assert_refused(check(&plan, &store, "support"));
}

/// …and under `PostProcess`, the subquery-body wrapper.
#[test]
fn aggregate_under_post_process_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = PhysicalPlan::Query(QueryOp::PostProcess {
        input: Box::new(aggregate_plan("users", vec![agg_spec("min", "ssn")])),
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
    assert_refused(check(&plan, &store, "support"));
}

fn hash_join(left_input: Option<PhysicalPlan>) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::HashJoin {
        left_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "users",
        ),
        right_collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "orders",
        ),
        left_alias: Some("u".into()),
        right_alias: Some("o".into()),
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

/// An aggregate hidden in a join's child plan is walked into.
#[test]
fn aggregate_under_a_join_child_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = hash_join(Some(aggregate_plan("users", vec![agg_spec("min", "ssn")])));
    assert_refused(check(&plan, &store, "support"));
}

/// An aggregate over a join: the aggregate names no collection and reads
/// the join as its input.
fn join_aggregate(spec: AggregateSpec) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Aggregate {
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, ""),
        input: Some(Box::new(hash_join(None))),
        group_by: Vec::<GroupKeySpec>::new(),
        aggregates: vec![spec],
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        having: Vec::new(),
        limit: 0,
        sub_group_by: Vec::new(),
        sub_aggregates: Vec::new(),
        grouping_sets: Vec::new(),
        sort_keys: Vec::new(),
        group_key_aliases: Vec::new(),
    })
}

/// An aggregate over a join qualified with a side's alias resolves to
/// that side's collection.
#[test]
fn qualified_join_aggregate_over_redacted_column_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = join_aggregate(agg_spec("min", "u.ssn"));
    assert_refused(check(&plan, &store, "support"));
}

/// …and one naming the other side's unruled column still runs.
#[test]
fn qualified_join_aggregate_over_the_other_side_is_allowed() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = join_aggregate(agg_spec("sum", "o.total"));
    assert!(check(&plan, &store, "support").is_ok());
}

/// A traversal over a collection with a rule for the caller's role is
/// refused: it returns topology, which redaction cannot rewrite.
#[test]
fn graph_traversal_over_redacted_collection_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = PhysicalPlan::Graph(GraphOp::Neighbors {
        collection: Some(nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "users",
        )),
        node_id: "n1".into(),
        edge_labels: Vec::new(),
        direction: nodedb_types::graph::Direction::Out,
        rls_filters: Vec::new(),
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });
    assert_refused(check(&plan, &store, "support"));
    assert!(check(&plan, &store, "analyst").is_ok());
}

/// A MATCH scoped to a collection with a rule is refused; the same pattern
/// scoped to an unruled collection runs.
#[test]
fn graph_match_is_refused_per_scoped_collection() {
    use crate::engine::graph::pattern::ast::MatchQuery;

    let store = store_with_rule("users", "support", "ssn");
    let mut query = MatchQuery {
        clauses: Vec::new(),
        where_predicates: Vec::new(),
        return_columns: Vec::new(),
        distinct: false,
        limit: None,
        offset: None,
        order_by: Vec::new(),
        collection: Some("users".into()),
    };
    let refused = PhysicalPlan::Graph(GraphOp::Match {
        query: zerompk::to_msgpack_vec(&query).expect("encode match query"),
        frontier_bitmap: None,
        cluster_mode: false,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });
    assert_refused(check(&refused, &store, "support"));

    query.collection = Some("orders".into());
    let allowed = PhysicalPlan::Graph(GraphOp::Match {
        query: zerompk::to_msgpack_vec(&query).expect("encode match query"),
        frontier_bitmap: None,
        cluster_mode: false,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });
    assert!(check(&allowed, &store, "support").is_ok());
}

/// A MATCH naming no collection may traverse anything the tenant holds, so
/// it is refused whenever the role holds a rule — and allowed when it
/// holds none.
#[test]
fn unscoped_graph_match_falls_back_to_the_tenant_wide_question() {
    use crate::engine::graph::pattern::ast::MatchQuery;

    let store = store_with_rule("users", "support", "ssn");
    let query = MatchQuery {
        clauses: Vec::new(),
        where_predicates: Vec::new(),
        return_columns: Vec::new(),
        distinct: false,
        limit: None,
        offset: None,
        order_by: Vec::new(),
        collection: None,
    };
    let plan = PhysicalPlan::Graph(GraphOp::Match {
        query: zerompk::to_msgpack_vec(&query).expect("encode match query"),
        frontier_bitmap: None,
        cluster_mode: false,
        scope: nodedb_physical::physical_plan::GraphReadScope::default(),
    });
    assert_refused(check(&plan, &store, "support"));
    assert!(check(&plan, &store, "analyst").is_ok());
}

/// A plan with no aggregate and no graph read is untouched — the ordinary
/// SELECT path stays on the masking hook.
#[test]
fn a_plain_scan_is_never_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let plan = PhysicalPlan::Document(DocumentOp::EstimateCount {
        collection: nodedb_types::QualifiedCollection::new(
            nodedb_types::DatabaseId::DEFAULT,
            "users",
        ),
        field: "id".into(),
    });
    assert!(check(&plan, &store, "support").is_ok());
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

fn aggregate_over(input: PhysicalPlan, spec: AggregateSpec) -> PhysicalPlan {
    PhysicalPlan::Query(QueryOp::Aggregate {
        collection: nodedb_types::QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, ""),
        input: Some(Box::new(input)),
        group_by: Vec::<GroupKeySpec>::new(),
        aggregates: vec![spec],
        filters: Vec::new(),
        rls_filters: Vec::new(),
        system_time: nodedb_types::SystemTimeScope::Current,
        having: Vec::new(),
        limit: usize::MAX,
        sub_group_by: Vec::new(),
        sub_aggregates: Vec::new(),
        grouping_sets: Vec::new(),
        sort_keys: Vec::new(),
        group_key_aliases: Vec::new(),
    })
}

/// A plain read of a continuous aggregate or catalog relation returns
/// its columns, which the result-path masking hook rewrites by the
/// relation's name: it is never refused.
#[test]
fn a_plain_provider_read_is_left_to_masking() {
    let store = store_with_rule("salary_1h", "support", "total");
    let gathered = PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp {
        child: Box::new(provider_scan("salary_1h")),
        mode: ExchangeMode::Gather {
            as_aggregate: false,
        },
    }));
    assert!(check(&provider_scan("salary_1h"), &store, "support").is_ok());
    assert!(check(&gathered, &store, "support").is_ok());
}

/// An aggregate over rows the coordinator gathered reads the stored
/// values of the collections those rows came from, so a rule on one of
/// them refuses it.
#[test]
fn an_aggregate_over_a_gathered_input_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let gathered = PhysicalPlan::Query(QueryOp::ProviderScan {
        provider: None,
        rows: Vec::new(),
        sources: vec![nodedb_physical::physical_plan::GatheredSource::Collection(
            "users".into(),
        )],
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
    let plan = aggregate_over(gathered, agg_spec("min", "ssn"));
    assert_refused(check(&plan, &store, "support"));
    assert!(check(&plan, &store, "analyst").is_ok());
}

/// An aggregate over a post-processed join body resolves its fields
/// against the join's sides, through the wrapper.
#[test]
fn an_aggregate_over_a_post_processed_join_is_refused() {
    let store = store_with_rule("users", "support", "ssn");
    let body = |spec| {
        aggregate_over(
            PhysicalPlan::Query(QueryOp::PostProcess {
                input: Box::new(hash_join(None)),
                input_rows: Default::default(),
                filters: Vec::new(),
                projection: Vec::new(),
                computed_columns: Vec::new(),
                window_functions: Vec::new(),
                sort_keys: Vec::new(),
                limit: None,
                offset: 0,
                distinct: false,
            }),
            spec,
        )
    };
    assert_refused(check(&body(agg_spec("min", "u.ssn")), &store, "support"));
    assert_refused(check(&body(agg_spec("min", "ssn")), &store, "support"));
    assert_refused(check(&body(agg_spec("min", "t.ssn")), &store, "support"));
    assert!(check(&body(agg_spec("sum", "o.total")), &store, "support").is_ok());
}

/// An aggregate over a provider relation's redacted column is computed
/// over the stored values, so it is refused as over a collection.
#[test]
fn an_aggregate_over_a_redacted_provider_column_is_refused() {
    let store = store_with_rule("salary_1h", "support", "total");
    let summed = aggregate_over(provider_scan("salary_1h"), agg_spec("sum", "total"));
    assert_refused(check(&summed, &store, "support"));
    assert!(check(&summed, &store, "analyst").is_ok());
    let counted = aggregate_over(provider_scan("salary_1h"), agg_spec("count", "*"));
    assert!(check(&counted, &store, "support").is_ok());
}
