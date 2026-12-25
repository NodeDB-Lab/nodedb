// SPDX-License-Identifier: Apache-2.0

//! Computed SELECT-list items over a search plan.
//!
//! A text, vector, sparse, multi-vector, or hybrid search returns hit rows
//! and evaluates no expression. Its own score reaches each row under a fixed
//! key: a text score under its alias, an RRF score under the hybrid score
//! alias, a vector or sparse score under `distance`. Every other computed
//! item runs in a [`SqlPlan::Subquery`] tail over the hit rows, and a score
//! item is read from its key there.
//!
//! The pass runs once ORDER BY and LIMIT are applied, so the search keeps
//! its own top-k bound and a sort on a computed alias reads the tail's rows.

use nodedb_types::text_search::QueryMode;
use rust_decimal::prelude::ToPrimitive;

use crate::functions::registry::{FunctionRegistry, SearchTrigger};
use crate::planner::computed_tail::{TailBounds, body_projection, with_computed_tail};
use crate::types::{
    DistanceMetric, Projection, SqlExpr, SqlPlan, SqlValue, TextScoreColumn, UnaryOp,
    VectorAnnOptions,
};

/// The row key a vector-family search writes its score under.
const DISTANCE_KEY: &str = "distance";

/// The row key a hybrid search writes its RRF score under without an alias.
const DEFAULT_RRF_KEY: &str = "rrf_score";

/// Default RRF constant when `rrf_score(...)` omits trailing `k` constants.
const DEFAULT_RRF_K: f64 = 60.0;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HybridBaseCall {
    pub vector_field: String,
    pub query_vector: Vec<f32>,
    pub text_field: Option<String>,
    pub query_text: String,
    pub mode: QueryMode,
    pub fuzzy: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub(crate) enum HybridMode {
    Two {
        rrf_k: (f64, f64),
    },
    Triple {
        graph_seed_id: String,
        graph_depth: usize,
        graph_edge_label: Option<String>,
        rrf_k: (f64, f64, f64),
    },
}

/// Canonical call signature of a search function in a SELECT projection item.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum SelectSearchCall {
    Vector {
        field: String,
        query_vector: Vec<f32>,
        metric: Option<DistanceMetric>,
        ann_options: VectorAnnOptions,
    },
    MultiVector {
        query_vector: Vec<f32>,
    },
    Sparse {
        field: String,
        query_entries: Vec<(u32, f32)>,
    },
    Text {
        field: Option<String>,
        query: String,
        mode: QueryMode,
        fuzzy: bool,
    },
    Hybrid(HybridBaseCall, HybridMode),
}

/// Lift the computed items of the search plan at the bottom of `plan` into
/// a tail. A plan that is not a search, or holds no computed item the
/// search cannot answer, returns unchanged.
pub fn lift_search_computed(plan: SqlPlan, functions: &FunctionRegistry) -> SqlPlan {
    lift_search_computed_with_calls(plan, functions, &[])
}

/// Lift computed items using pre-resolved SELECT-list call signatures so named
/// call options are checked alongside positional arguments.
pub(crate) fn lift_search_computed_with_calls(
    plan: SqlPlan,
    functions: &FunctionRegistry,
    select_calls: &[Option<SelectSearchCall>],
) -> SqlPlan {
    if let SqlPlan::Subquery {
        mut input,
        filters,
        projection,
        window_functions,
        sort_keys,
        offset,
        distinct,
        limit,
    } = plan
    {
        *input = lift_search_computed_with_calls(*input, functions, select_calls);
        return SqlPlan::Subquery {
            input,
            filters,
            projection,
            window_functions,
            sort_keys,
            offset,
            distinct,
            limit,
        };
    }
    lift_leaf(plan, functions, select_calls)
}

/// How a search plan delivers its own score.
enum ScoreSource {
    /// Text scores, each under its alias.
    Text(Vec<TextScoreColumn>),
    /// The RRF score under one key.
    Hybrid(SelectSearchCall, String),
    /// The vector, multi-vector, or sparse score under `distance`.
    Vector(SelectSearchCall),
}

struct HybridBaseRef<'a> {
    vector_field: &'a str,
    query_vector: &'a [f32],
    text_field: &'a Option<String>,
    query_text: &'a str,
    mode: QueryMode,
    fuzzy: bool,
}

fn to_hybrid_call(
    params: HybridBaseRef<'_>,
    hybrid_mode: HybridMode,
    alias: &Option<String>,
) -> ScoreSource {
    let base = HybridBaseCall {
        vector_field: params.vector_field.to_string(),
        query_vector: params.query_vector.to_vec(),
        text_field: params.text_field.clone(),
        query_text: params.query_text.to_string(),
        mode: params.mode,
        fuzzy: params.fuzzy,
    };
    ScoreSource::Hybrid(
        SelectSearchCall::Hybrid(base, hybrid_mode),
        alias.as_deref().unwrap_or(DEFAULT_RRF_KEY).to_string(),
    )
}

impl ScoreSource {
    fn of(plan: &SqlPlan) -> Option<Self> {
        match plan {
            SqlPlan::TextSearch(s) => Some(Self::Text(s.scores.clone())),
            SqlPlan::HybridSearch(s) => Some(to_hybrid_call(
                HybridBaseRef {
                    vector_field: &s.vector_field,
                    query_vector: &s.query_vector,
                    text_field: &s.text_field,
                    query_text: &s.query_text,
                    mode: s.mode,
                    fuzzy: s.fuzzy,
                },
                HybridMode::Two { rrf_k: s.rrf_k },
                &s.score_alias,
            )),
            SqlPlan::HybridSearchTriple(s) => Some(to_hybrid_call(
                HybridBaseRef {
                    vector_field: &s.vector_field,
                    query_vector: &s.query_vector,
                    text_field: &s.text_field,
                    query_text: &s.query_text,
                    mode: s.mode,
                    fuzzy: s.fuzzy,
                },
                HybridMode::Triple {
                    graph_seed_id: s.graph_seed_id.clone(),
                    graph_depth: s.graph_depth,
                    graph_edge_label: s.graph_edge_label.clone(),
                    rrf_k: s.rrf_k,
                },
                &s.score_alias,
            )),
            SqlPlan::VectorSearch {
                field,
                query_vector,
                metric,
                ann_options,
                ..
            } => Some(Self::Vector(SelectSearchCall::Vector {
                field: field.clone(),
                query_vector: query_vector.clone(),
                metric: *metric,
                ann_options: ann_options.clone(),
            })),
            SqlPlan::MultiVectorSearch { query_vector, .. } => {
                Some(Self::Vector(SelectSearchCall::MultiVector {
                    query_vector: query_vector.clone(),
                }))
            }
            SqlPlan::SparseSearch {
                field,
                query_entries,
                ..
            } => Some(Self::Vector(SelectSearchCall::Sparse {
                field: field.clone(),
                query_entries: query_entries.clone(),
            })),
            _ => None,
        }
    }

    /// The tail item that reads `item` as the search's own score, if `item`
    /// is call-equivalent to the search plan.
    fn score_item(
        &self,
        item: &Projection,
        pre_resolved: Option<&SelectSearchCall>,
        functions: &FunctionRegistry,
    ) -> Option<Projection> {
        let Projection::Computed { expr, alias } = item else {
            return None;
        };
        let default_field = match self {
            Self::Vector(SelectSearchCall::Vector { field, .. }) => Some(field.as_str()),
            _ => None,
        };
        let owned;
        let call = match pre_resolved {
            Some(c) => c,
            None => {
                owned = call_from_sql(expr, functions, default_field)?;
                &owned
            }
        };
        match (self, call) {
            (
                Self::Text(scores),
                SelectSearchCall::Text {
                    field,
                    query,
                    mode,
                    fuzzy,
                },
            ) if scores.iter().any(|s| {
                (&s.alias, &s.field, &s.query, s.mode, s.fuzzy)
                    == (alias, field, query, *mode, *fuzzy)
            }) =>
            {
                Some(Projection::Column(alias.clone()))
            }
            (Self::Hybrid(expected, key), call) if call == expected => Some(read_key(key, alias)),
            (Self::Vector(expected), call) if call == expected => {
                Some(read_key(DISTANCE_KEY, alias))
            }
            _ => None,
        }
    }

    /// Whether the search already answers a score item without a tail.
    fn answers_scores(&self) -> bool {
        matches!(self, Self::Text(_) | Self::Hybrid(..))
    }
}

fn call_from_sql(
    expr: &SqlExpr,
    functions: &FunctionRegistry,
    default_vector_field: Option<&str>,
) -> Option<SelectSearchCall> {
    let SqlExpr::Function {
        name,
        args,
        distinct: false,
    } = expr
    else {
        return None;
    };
    if name.eq_ignore_ascii_case("vector_metric_distance") {
        let [col, q, SqlExpr::Literal(SqlValue::String(m))] = args.as_slice() else {
            return None;
        };
        return Some(SelectSearchCall::Vector {
            field: sql_column_name(col)?,
            query_vector: sql_float_array(q)?,
            metric: DistanceMetric::parse(m),
            ann_options: VectorAnnOptions::default(),
        });
    }
    match functions.search_trigger(name) {
        SearchTrigger::VectorSearch => {
            let (field, query) = match args.as_slice() {
                [q] if sql_column_name(q).is_none() => (default_vector_field?.to_string(), q),
                [col, q] => (sql_column_name(col)?, q),
                _ => return None,
            };
            Some(SelectSearchCall::Vector {
                field,
                query_vector: sql_float_array(query)?,
                metric: crate::planner::select::helpers::explicit_metric_from_func_name(name),
                ann_options: VectorAnnOptions::default(),
            })
        }
        SearchTrigger::MultiVectorSearch => match args.as_slice() {
            [q] => Some(SelectSearchCall::MultiVector {
                query_vector: sql_float_array(q)?,
            }),
            [c, q] if sql_column_name(c).is_some() => Some(SelectSearchCall::MultiVector {
                query_vector: sql_float_array(q)?,
            }),
            _ => None,
        },
        SearchTrigger::SparseSearch => {
            let [col, SqlExpr::Literal(SqlValue::String(lit))] = args.as_slice() else {
                return None;
            };
            let field = match col {
                SqlExpr::Column { name, .. } => name.clone(),
                _ => return None,
            };
            let parsed = nodedb_types::SparseVector::parse_literal(lit).ok()?;
            Some(SelectSearchCall::Sparse {
                field,
                query_entries: parsed.entries().to_vec(),
            })
        }
        SearchTrigger::TextSearch | SearchTrigger::TextMatch => {
            let [col_arg, SqlExpr::Literal(SqlValue::String(query))] = args.as_slice() else {
                return None;
            };
            let field = match col_arg {
                SqlExpr::Wildcard => None,
                col => Some(sql_column_name(col)?),
            };
            Some(SelectSearchCall::Text {
                field,
                query: query.clone(),
                mode: QueryMode::Or,
                fuzzy: false,
            })
        }
        SearchTrigger::HybridSearch => hybrid_from_sql(args, functions),
        _ => None,
    }
}

fn hybrid_from_sql(args: &[SqlExpr], functions: &FunctionRegistry) -> Option<SelectSearchCall> {
    let [vec_arg, txt_arg, rest @ ..] = args else {
        return None;
    };
    let (
        true,
        Some(SelectSearchCall::Vector {
            field: vector_field,
            query_vector,
            ..
        }),
    ) = (
        matches!(vec_arg, SqlExpr::Function { args: a, .. } if a.len() == 2),
        call_from_sql(vec_arg, functions, None),
    )
    else {
        return None;
    };
    let (
        true,
        Some(SelectSearchCall::Text {
            field: text_field,
            query: query_text,
            mode,
            fuzzy,
        }),
    ) = (
        matches!(txt_arg, SqlExpr::Function { name, .. } if functions.search_trigger(name) == SearchTrigger::TextSearch),
        call_from_sql(txt_arg, functions, None),
    )
    else {
        return None;
    };
    let base = HybridBaseCall {
        vector_field,
        query_vector,
        text_field,
        query_text,
        mode,
        fuzzy,
    };
    if let [
        SqlExpr::Function {
            name: g_name,
            args: g_args,
            distinct: false,
        },
        ks @ ..,
    ] = rest
    {
        if !(ks.is_empty() || ks.len() == 3)
            || functions.search_trigger(g_name) != SearchTrigger::GraphSearch
            || g_args.len() != 2
        {
            return None;
        }
        let SqlExpr::Literal(SqlValue::String(seed)) = &g_args[1] else {
            return None;
        };
        let rrf_k = (rrf_k(ks.first())?, rrf_k(ks.get(1))?, rrf_k(ks.get(2))?);
        let mode = HybridMode::Triple {
            graph_seed_id: seed.clone(),
            graph_depth: 1,
            graph_edge_label: None,
            rrf_k,
        };
        Some(SelectSearchCall::Hybrid(base, mode))
    } else if rest.len() <= 2 && !matches!(rest.first(), Some(SqlExpr::Function { .. })) {
        let (k1, k2) = (rrf_k(rest.first())?, rrf_k(rest.get(1))?);
        Some(SelectSearchCall::Hybrid(
            base,
            HybridMode::Two { rrf_k: (k1, k2) },
        ))
    } else {
        None
    }
}

fn sql_column_name(expr: &SqlExpr) -> Option<String> {
    match expr {
        SqlExpr::Column {
            table: Some(t),
            name,
        } => Some(format!("{t}.{name}")),
        SqlExpr::Column { table: None, name } => Some(name.clone()),
        _ => None,
    }
}

fn rrf_k(expr: Option<&SqlExpr>) -> Option<f64> {
    match expr {
        None => Some(DEFAULT_RRF_K),
        Some(e) => sql_f64(e).filter(|k| k.is_finite() && *k > 0.0),
    }
}

fn sql_f64(expr: &SqlExpr) -> Option<f64> {
    match expr {
        SqlExpr::Literal(SqlValue::Float(f)) => Some(*f),
        SqlExpr::Literal(SqlValue::Int(i)) => Some(*i as f64),
        SqlExpr::Literal(SqlValue::Decimal(d)) => d.to_f64(),
        SqlExpr::UnaryOp {
            op: UnaryOp::Neg,
            expr,
        } => sql_f64(expr).map(|f| -f),
        _ => None,
    }
}

fn sql_float_array(expr: &SqlExpr) -> Option<Vec<f32>> {
    match expr {
        SqlExpr::ArrayLiteral(elems) => {
            elems.iter().map(|e| sql_f64(e).map(|f| f as f32)).collect()
        }
        SqlExpr::Function {
            name,
            args,
            distinct: false,
        } if name == "make_array" || name == "array" => {
            args.iter().map(|e| sql_f64(e).map(|f| f as f32)).collect()
        }
        SqlExpr::Literal(SqlValue::String(s)) => {
            let inner = s.trim().strip_prefix('[')?.strip_suffix(']')?;
            if inner.trim().is_empty() {
                return Some(Vec::new());
            }
            inner
                .split(',')
                .map(|p| p.trim().parse::<f32>().ok())
                .collect()
        }
        _ => None,
    }
}

/// A tail item that emits row key `key` under `alias`.
fn read_key(key: &str, alias: &str) -> Projection {
    Projection::Computed {
        expr: SqlExpr::Column {
            table: None,
            name: key.to_string(),
        },
        alias: alias.to_string(),
    }
}

/// Whether `read` emits a row key under that same name.
fn reads_own_key(read: &Projection) -> bool {
    matches!(read, Projection::Column(_))
        || matches!(read, Projection::Computed { expr: SqlExpr::Column { table: None, name }, alias } if name == alias)
}

fn lift_leaf(
    mut plan: SqlPlan,
    functions: &FunctionRegistry,
    select_calls: &[Option<SelectSearchCall>],
) -> SqlPlan {
    let Some(source) = ScoreSource::of(&plan) else {
        return plan;
    };
    let Some(original) = projection_mut(&mut plan).cloned() else {
        return plan;
    };
    // `post_process` may append trailing sort `Projection::Column` items after
    // the SELECT projection; prefix items `0..select_calls.len()` still align.
    let use_calls = !select_calls.is_empty()
        && original.len() >= select_calls.len()
        && original[select_calls.len()..]
            .iter()
            .all(|p| matches!(p, Projection::Column(_)));

    let mut tail = Vec::with_capacity(original.len());
    let mut others = Vec::with_capacity(original.len());
    let mut scores = Vec::new();
    let mut needs_tail = false;
    for (idx, item) in original.iter().enumerate() {
        let pre_resolved = use_calls
            .then(|| select_calls.get(idx).and_then(Option::as_ref))
            .flatten();
        match source.score_item(item, pre_resolved, functions) {
            Some(read) => {
                // A score read under its own key needs no tail: the hit row
                // already carries it under the name the schema announces.
                needs_tail |= !source.answers_scores() && !reads_own_key(&read);
                scores.push(item.clone());
                tail.push(read);
            }
            None => {
                needs_tail |= matches!(item, Projection::Computed { .. });
                others.push(item.clone());
                tail.push(item.clone());
            }
        }
    }
    if !needs_tail {
        return plan;
    }

    let has_star = original
        .iter()
        .any(|p| matches!(p, Projection::Star | Projection::QualifiedStar(_)));
    let mut body = if has_star {
        vec![Projection::Star]
    } else {
        body_projection(&others)
    };
    match &source {
        // The body announces each score under its own key, typed as the
        // search types it.
        ScoreSource::Text(_) | ScoreSource::Hybrid(..) => body.extend(scores),
        ScoreSource::Vector(_) if !has_star => body.push(Projection::Column(DISTANCE_KEY.into())),
        ScoreSource::Vector(_) => {}
    }
    if let Some(projection) = projection_mut(&mut plan) {
        *projection = body;
    }
    // `tail` holds a computed item here, so the wrap always applies.
    with_computed_tail(plan, &tail, TailBounds::default())
}

/// The SELECT list a search plan carries.
fn projection_mut(plan: &mut SqlPlan) -> Option<&mut Vec<Projection>> {
    match plan {
        SqlPlan::TextSearch(search) => Some(&mut search.projection),
        SqlPlan::HybridSearch(search) => Some(&mut search.projection),
        SqlPlan::HybridSearchTriple(search) => Some(&mut search.projection),
        SqlPlan::VectorSearch { projection, .. }
        | SqlPlan::SparseSearch { projection, .. }
        | SqlPlan::MultiVectorSearch { projection, .. } => Some(projection),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::temporal::TemporalScope;
    use crate::types::{
        HybridSearchPlan, HybridSearchTriplePlan, TextScoreColumn, TextSearchPlan, TextSearchShape,
    };

    fn column(name: &str) -> SqlExpr {
        SqlExpr::Column {
            table: None,
            name: name.into(),
        }
    }

    fn text_search(projection: Vec<Projection>) -> SqlPlan {
        SqlPlan::TextSearch(TextSearchPlan {
            collection: "docs".into(),
            shape: TextSearchShape::ScoreScan,
            filters: Vec::new(),
            scores: vec![TextScoreColumn {
                field: Some("body".into()),
                query: "x".into(),
                mode: QueryMode::Or,
                fuzzy: false,
                alias: "s".into(),
            }],
            projection,
            temporal: TemporalScope::default(),
        })
    }

    fn score_item() -> Projection {
        Projection::Computed {
            expr: SqlExpr::Function {
                name: "bm25_score".into(),
                args: vec![
                    column("body"),
                    SqlExpr::Literal(SqlValue::String("x".into())),
                ],
                distinct: false,
            },
            alias: "s".into(),
        }
    }

    fn hybrid_two_plan(projection: Vec<Projection>) -> SqlPlan {
        SqlPlan::HybridSearch(HybridSearchPlan {
            collection: "docs".into(),
            vector_field: "emb".into(),
            query_vector: vec![1.0, 0.0],
            text_field: Some("body".into()),
            query_text: "rust".into(),
            filters: Vec::new(),
            top_k: 5,
            ef_search: 10,
            rrf_k: (60.0, 60.0),
            mode: QueryMode::Or,
            fuzzy: false,
            score_alias: Some("s".into()),
            projection,
            temporal: TemporalScope::default(),
        })
    }

    fn hybrid_triple_plan(projection: Vec<Projection>) -> SqlPlan {
        SqlPlan::HybridSearchTriple(HybridSearchTriplePlan {
            collection: "docs".into(),
            vector_field: "emb".into(),
            query_vector: vec![1.0, 0.0],
            text_field: Some("body".into()),
            query_text: "rust".into(),
            filters: Vec::new(),
            graph_seed_id: "n1".into(),
            graph_depth: 1,
            graph_edge_label: None,
            top_k: 5,
            ef_search: 10,
            mode: QueryMode::Or,
            fuzzy: false,
            rrf_k: (60.0, 60.0, 60.0),
            score_alias: Some("s".into()),
            projection,
            temporal: TemporalScope::default(),
        })
    }

    fn rrf_two_expr(vec_vals: [f64; 2], text_query: &str, ks: Option<(f64, f64)>) -> SqlExpr {
        let mut args = vec![
            SqlExpr::Function {
                name: "vector_distance".into(),
                args: vec![
                    column("emb"),
                    SqlExpr::ArrayLiteral(vec![
                        SqlExpr::Literal(SqlValue::Float(vec_vals[0])),
                        SqlExpr::Literal(SqlValue::Float(vec_vals[1])),
                    ]),
                ],
                distinct: false,
            },
            SqlExpr::Function {
                name: "bm25_score".into(),
                args: vec![
                    column("body"),
                    SqlExpr::Literal(SqlValue::String(text_query.into())),
                ],
                distinct: false,
            },
        ];
        if let Some((k1, k2)) = ks {
            args.push(SqlExpr::Literal(SqlValue::Float(k1)));
            args.push(SqlExpr::Literal(SqlValue::Float(k2)));
        }
        SqlExpr::Function {
            name: "rrf_score".into(),
            args,
            distinct: false,
        }
    }

    #[test]
    fn a_search_with_only_its_score_stays_whole() {
        let plan = text_search(vec![Projection::Column("id".into()), score_item()]);
        let lifted = lift_search_computed(plan, &FunctionRegistry::new());
        assert!(matches!(lifted, SqlPlan::TextSearch(_)), "{lifted:?}");
    }

    #[test]
    fn a_computed_item_moves_to_a_tail_that_reads_the_score() {
        let upper = Projection::Computed {
            expr: SqlExpr::Function {
                name: "upper".into(),
                args: vec![column("title")],
                distinct: false,
            },
            alias: "u".into(),
        };
        let plan = text_search(vec![Projection::Column("id".into()), score_item(), upper]);
        let SqlPlan::Subquery {
            input, projection, ..
        } = lift_search_computed(plan, &FunctionRegistry::new())
        else {
            panic!("expected a tail");
        };
        assert!(matches!(&projection[1], Projection::Column(name) if name == "s"));
        assert!(matches!(&projection[2], Projection::Computed { alias, .. } if alias == "u"));
        let SqlPlan::TextSearch(search) = *input else {
            panic!("expected the search as the body");
        };
        let body: Vec<String> = search
            .projection
            .iter()
            .map(|p| match p {
                Projection::Column(name) => name.clone(),
                Projection::Computed { alias, .. } => format!("score:{alias}"),
                other => panic!("unexpected body item {other:?}"),
            })
            .collect();
        assert_eq!(body, ["id", "title", "score:s"]);
    }

    #[test]
    fn non_equivalent_text_or_hybrid_items_stay_in_tail_without_binding() {
        let mismatched_bm25 = Projection::Computed {
            expr: SqlExpr::Function {
                name: "bm25_score".into(),
                args: vec![
                    column("body"),
                    SqlExpr::Literal(SqlValue::String("y".into())),
                ],
                distinct: false,
            },
            alias: "s".into(),
        };
        let SqlPlan::Subquery {
            input, projection, ..
        } = lift_search_computed(
            text_search(vec![Projection::Column("id".into()), mismatched_bm25]),
            &FunctionRegistry::new(),
        )
        else {
            panic!("expected a tail when alias collides with non-equivalent bm25_score");
        };
        assert!(matches!(
            &projection[1],
            Projection::Computed { expr: SqlExpr::Function { name, .. }, alias }
                if name == "bm25_score" && alias == "s"
        ));
        let SqlPlan::TextSearch(ts) = *input else {
            panic!("expected TextSearch");
        };
        assert!(
            ts.projection
                .iter()
                .all(|p| matches!(p, Projection::Column(_)))
        );

        let matching_two = Projection::Computed {
            expr: rrf_two_expr([1.0, 0.0], "rust", None),
            alias: "s".into(),
        };
        let whole = lift_search_computed(
            hybrid_two_plan(vec![Projection::Column("id".into()), matching_two]),
            &FunctionRegistry::new(),
        );
        assert!(matches!(whole, SqlPlan::HybridSearch(_)));

        for (label, expr) in [
            (
                "weight",
                rrf_two_expr([1.0, 0.0], "rust", Some((30.0, 10.0))),
            ),
            ("vector", rrf_two_expr([0.0, 1.0], "rust", None)),
            ("text", rrf_two_expr([1.0, 0.0], "other", None)),
        ] {
            let item = Projection::Computed {
                expr,
                alias: "s".into(),
            };
            let lifted = lift_search_computed(
                hybrid_two_plan(vec![Projection::Column("id".into()), item]),
                &FunctionRegistry::new(),
            );
            let SqlPlan::Subquery { projection, .. } = lifted else {
                panic!("{label}: expected tail for non-equivalent hybrid call");
            };
            assert!(
                matches!(
                    &projection[1],
                    Projection::Computed {
                        expr: SqlExpr::Function { name, .. },
                        alias,
                    } if name == "rrf_score" && alias == "s"
                ),
                "{label}: non-equivalent call must not be replaced by key read: {projection:?}"
            );
        }

        let two_on_triple = Projection::Computed {
            expr: rrf_two_expr([1.0, 0.0], "rust", None),
            alias: "s".into(),
        };
        let lifted = lift_search_computed(
            hybrid_triple_plan(vec![Projection::Column("id".into()), two_on_triple]),
            &FunctionRegistry::new(),
        );
        assert!(matches!(lifted, SqlPlan::Subquery { .. }));
    }
}
