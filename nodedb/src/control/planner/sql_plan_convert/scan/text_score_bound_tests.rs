use nodedb_types::{DatabaseId, QualifiedCollection};

use super::*;

fn scan() -> PhysicalPlan {
    PhysicalPlan::Text(TextOp::BM25ScoreScan {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: vec![TextScoreSpec {
            field: None,
            query: "q".into(),
            mode: nodedb_types::text_search::QueryMode::And,
            fuzzy: false,
            alias: "s".into(),
        }],
        bound: None,
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn key(name: &str) -> SortKey {
    SortKey {
        expr: SqlExpr::Column {
            table: None,
            name: name.into(),
        },
        ascending: false,
        nulls_first: false,
    }
}

fn bound_of(plan: &PhysicalPlan) -> Option<ScoreScanBound> {
    match plan {
        PhysicalPlan::Text(TextOp::BM25ScoreScan { bound, .. }) => bound.clone(),
        other => panic!("plan shape changed: {other:?}"),
    }
}

fn tail(sort_keys: &[SortKey], reads_past_cut: bool) -> TextBodyTail<'_> {
    TextBodyTail {
        sort_keys,
        limit: Some(10),
        offset: 5,
        reads_past_cut,
    }
}

#[test]
fn an_unordered_limit_bounds_the_scan() {
    let mut plan = scan();
    bound_text_body(&mut plan, &tail(&[], false));
    assert_eq!(
        bound_of(&plan),
        Some(ScoreScanBound {
            rows: 15,
            order: None
        })
    );
}

#[test]
fn a_score_order_is_kept_in_the_bound() {
    let mut plan = scan();
    bound_text_body(&mut plan, &tail(&[key("s")], false));
    let bound = bound_of(&plan).expect("bounded");
    assert_eq!(bound.rows, 15);
    assert_eq!(
        bound.order,
        Some(ScoreScanOrder {
            alias: "s".into(),
            ascending: false,
            nulls_first: false,
        })
    );
}

#[test]
fn a_non_score_order_or_a_filtering_tail_leaves_the_scan_unbounded() {
    let mut plan = scan();
    bound_text_body(&mut plan, &tail(&[key("id")], false));
    assert_eq!(bound_of(&plan), None);
    bound_text_body(&mut plan, &tail(&[key("s"), key("id")], false));
    assert_eq!(bound_of(&plan), None);
    bound_text_body(&mut plan, &tail(&[], true));
    assert_eq!(bound_of(&plan), None);
}

fn spec(query: &str, mode: QueryMode, fuzzy: bool) -> TextScoreSpec {
    TextScoreSpec {
        field: Some("body".into()),
        query: query.into(),
        mode,
        fuzzy,
        alias: "score".into(),
    }
}

fn search(score: TextScoreSpec) -> PhysicalPlan {
    PhysicalPlan::Text(TextOp::Search {
        collection: QualifiedCollection::new(DatabaseId::DEFAULT, "c"),
        field: Some("body".into()),
        query: "rust db".into(),
        top_k: usize::MAX,
        mode: QueryMode::And,
        fuzzy: false,
        prefilter: None,
        filters: Vec::new(),
        rls_filters: Vec::new(),
        scores: vec![score],
        system_time: nodedb_types::SystemTimeScope::Current,
    })
}

fn top_k_of(plan: &PhysicalPlan) -> usize {
    match plan {
        PhysicalPlan::Text(TextOp::Search { top_k, .. }) => *top_k,
        other => panic!("plan shape changed: {other:?}"),
    }
}

#[test]
fn a_descending_sort_by_the_search_score_bounds_the_search() {
    let mut plan = search(spec("rust db", QueryMode::And, false));
    bound_text_body(&mut plan, &tail(&[key("score")], false));
    assert_eq!(top_k_of(&plan), 15);
}

#[test]
fn a_sort_the_search_does_not_rank_by_leaves_it_unbounded() {
    let ascending = SortKey {
        ascending: true,
        ..key("score")
    };
    let cases: Vec<(PhysicalPlan, Vec<SortKey>, bool)> = vec![
        // Ascending order.
        (
            search(spec("rust db", QueryMode::And, false)),
            vec![ascending],
            false,
        ),
        // A score of another query, mode, or fuzzy setting.
        (
            search(spec("rust", QueryMode::And, false)),
            vec![key("score")],
            false,
        ),
        (
            search(spec("rust db", QueryMode::Or, false)),
            vec![key("score")],
            false,
        ),
        (
            search(spec("rust db", QueryMode::And, true)),
            vec![key("score")],
            false,
        ),
        // A non-score key, a second key, no key, a filtering tail.
        (
            search(spec("rust db", QueryMode::And, false)),
            vec![key("id")],
            false,
        ),
        (
            search(spec("rust db", QueryMode::And, false)),
            vec![key("score"), key("id")],
            false,
        ),
        (
            search(spec("rust db", QueryMode::And, false)),
            vec![],
            false,
        ),
        (
            search(spec("rust db", QueryMode::And, false)),
            vec![key("score")],
            true,
        ),
    ];
    for (mut plan, keys, reads_past_cut) in cases {
        bound_text_body(&mut plan, &tail(&keys, reads_past_cut));
        assert_eq!(top_k_of(&plan), usize::MAX, "keys {keys:?}");
    }
}

#[test]
fn a_sharded_search_bounds_each_shard() {
    let child = search(spec("rust db", QueryMode::And, false));
    let mut plan = PhysicalPlan::Query(QueryOp::Exchange(
        nodedb_physical::physical_plan::ExchangeOp {
            child: Box::new(child),
            mode: nodedb_physical::physical_plan::ExchangeMode::Gather {
                as_aggregate: false,
            },
        },
    ));
    bound_text_body(&mut plan, &tail(&[key("score")], false));
    let PhysicalPlan::Query(QueryOp::Exchange(exchange)) = &plan else {
        panic!("plan shape changed: {plan:?}");
    };
    assert_eq!(top_k_of(&exchange.child), 15);
}
