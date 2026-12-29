// SPDX-License-Identifier: BUSL-1.1

//! Implicit grouping and aggregation for `MATCH ... RETURN` queries.
//!
//! Cypher groups implicitly by every non-aggregate expression in `RETURN`.
//! Aggregates (`count`, `sum`, `min`, `max`, `avg`) run once over the merged,
//! match-deduplicated binding rows so `count(*)` counts matches rather than
//! distinct visible projections.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use nodedb_query::numeric_sum::ExactSum;
use nodedb_query::value_ops::compare_sort_values;
use nodedb_types::Value;

use super::super::aggregate_ast::{
    AggregateArg, AggregateCall, AggregateFunc, ReturnExpr, parse_return_expr,
};
use super::super::ast::MatchQuery;
use super::order::attach_order_keys;
use super::properties::QueryTail;
use super::types::BindingRow;

#[derive(Debug, Clone, PartialEq, Eq)]
enum OwnedArg {
    Star,
    Expr(String),
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct OwnedAgg {
    func: AggregateFunc,
    arg: OwnedArg,
    distinct: bool,
}

impl OwnedAgg {
    fn from_call(call: AggregateCall<'_>) -> Self {
        Self {
            func: call.func,
            arg: match call.arg {
                AggregateArg::Star => OwnedArg::Star,
                AggregateArg::Expr(e) => OwnedArg::Expr(e.to_string()),
            },
            distinct: call.distinct,
        }
    }
}

enum ReturnSlot {
    GroupKey { output_name: String, key_idx: usize },
    Aggregate { output_name: String, agg_idx: usize },
}

enum OrderSource {
    ReturnCol(usize),
    ExtraAgg(usize),
}

enum AggState {
    CountStar(i64),
    Count {
        count: i64,
        distinct: Option<HashSet<String>>,
    },
    Sum {
        acc: ExactSum,
        distinct: Option<HashSet<String>>,
    },
    Avg {
        acc: ExactSum,
        distinct: Option<HashSet<String>>,
    },
    Min(Option<Value>),
    Max(Option<Value>),
}

impl AggState {
    fn new(spec: &OwnedAgg) -> Self {
        let distinct_set = || spec.distinct.then(HashSet::new);
        match (spec.func, &spec.arg) {
            (AggregateFunc::Count, OwnedArg::Star) => Self::CountStar(0),
            (AggregateFunc::Count, OwnedArg::Expr(_)) => Self::Count {
                count: 0,
                distinct: distinct_set(),
            },
            (AggregateFunc::Sum, _) => Self::Sum {
                acc: ExactSum::new(),
                distinct: distinct_set(),
            },
            (AggregateFunc::Avg, _) => Self::Avg {
                acc: ExactSum::new(),
                distinct: distinct_set(),
            },
            (AggregateFunc::Min, _) => Self::Min(None),
            (AggregateFunc::Max, _) => Self::Max(None),
        }
    }

    fn feed(&mut self, value: Option<Value>) -> crate::Result<()> {
        match self {
            Self::CountStar(n) => {
                *n += 1;
                Ok(())
            }
            Self::Count { count, distinct } => {
                let Some(v) = value.filter(|v| !v.is_null()) else {
                    return Ok(());
                };
                if let Some(seen) = distinct
                    && !seen.insert(canonical_value_key(&v)?)
                {
                    return Ok(());
                }
                *count += 1;
                Ok(())
            }
            Self::Sum { acc, distinct } => feed_numeric("sum", acc, distinct, value),
            Self::Avg { acc, distinct } => feed_numeric("avg", acc, distinct, value),
            Self::Min(current) => {
                let Some(v) = value.filter(|v| !v.is_null()) else {
                    return Ok(());
                };
                if current
                    .as_ref()
                    .is_none_or(|cur| compare_sort_values(&v, cur) == Ordering::Less)
                {
                    *current = Some(v);
                }
                Ok(())
            }
            Self::Max(current) => {
                let Some(v) = value.filter(|v| !v.is_null()) else {
                    return Ok(());
                };
                if current
                    .as_ref()
                    .is_none_or(|cur| compare_sort_values(&v, cur) == Ordering::Greater)
                {
                    *current = Some(v);
                }
                Ok(())
            }
        }
    }

    fn finish(&self) -> crate::Result<Value> {
        match self {
            Self::CountStar(n) | Self::Count { count: n, .. } => Ok(Value::Integer(*n)),
            Self::Sum { acc, .. } => acc.sum().map_err(eval_err),
            Self::Avg { acc, .. } => acc.avg_value().map_err(eval_err),
            Self::Min(v) | Self::Max(v) => Ok(v.clone().unwrap_or(Value::Null)),
        }
    }
}

fn feed_numeric(
    fn_name: &str,
    acc: &mut ExactSum,
    distinct: &mut Option<HashSet<String>>,
    value: Option<Value>,
) -> crate::Result<()> {
    let Some(v) = value.filter(|v| !v.is_null()) else {
        return Ok(());
    };
    if !matches!(v, Value::Integer(_) | Value::Float(_) | Value::Decimal(_)) {
        return Err(crate::Error::BadRequest {
            detail: format!(
                "MATCH: {fn_name}() requires numeric values, got {}",
                v.type_name()
            ),
        });
    }
    if let Some(seen) = distinct
        && !seen.insert(canonical_value_key(&v)?)
    {
        return Ok(());
    }
    acc.add_value(&v);
    Ok(())
}

fn eval_err(err: nodedb_query::EvalError) -> crate::Error {
    crate::Error::BadRequest {
        detail: format!("MATCH aggregate error: {err}"),
    }
}

/// The identity of a value under DISTINCT and grouping, the one SQL uses: `7`
/// and `7.0` are one value.
fn canonical_value_key(v: &Value) -> crate::Result<String> {
    encode_group_key(std::slice::from_ref(v))
}

fn encode_group_key(values: &[Value]) -> crate::Result<String> {
    let ordered: Vec<Value> = values
        .iter()
        .cloned()
        .map(crate::util::value_identity::ordered)
        .collect();
    crate::util::value_identity::canonical_text(&ordered)
}

struct GroupBucket {
    key_values: Vec<Value>,
    aggs: Vec<AggState>,
}

/// Group and aggregate `rows` according to `query.return_columns`, attaching
/// hidden `ORDER BY` keys so [`super::order::finish_match_rows`] can finish
/// `DISTINCT`, `ORDER BY`, `OFFSET`, and `LIMIT`.
pub(super) fn aggregate_rows(
    query: &MatchQuery,
    rows: &[BindingRow],
    tail: &QueryTail<'_>,
) -> crate::Result<Vec<BindingRow>> {
    let mut group_exprs: Vec<String> = Vec::new();
    let mut agg_specs: Vec<OwnedAgg> = Vec::new();
    let mut return_slots: Vec<ReturnSlot> = Vec::with_capacity(query.return_columns.len());

    for col in &query.return_columns {
        let output_name = col.alias.clone().unwrap_or_else(|| col.expr.clone());
        match parse_return_expr(&col.expr)? {
            ReturnExpr::Plain(expr) => {
                let key_idx = group_exprs.len();
                group_exprs.push(expr.to_string());
                return_slots.push(ReturnSlot::GroupKey {
                    output_name,
                    key_idx,
                });
            }
            ReturnExpr::Aggregate(call) => {
                let agg_idx = agg_specs.len();
                agg_specs.push(OwnedAgg::from_call(call));
                return_slots.push(ReturnSlot::Aggregate {
                    output_name,
                    agg_idx,
                });
            }
        }
    }

    let order_sources = resolve_order_sources(query, &return_slots, &mut agg_specs)?;
    refuse_uncounted_paths(query, &agg_specs)?;

    let mut buckets: Vec<GroupBucket> = Vec::new();
    let mut index_by_key: HashMap<String, usize> = HashMap::new();

    if rows.is_empty() && group_exprs.is_empty() {
        buckets.push(GroupBucket {
            key_values: Vec::new(),
            aggs: agg_specs.iter().map(AggState::new).collect(),
        });
    } else {
        for row in rows {
            let mut key_values = Vec::with_capacity(group_exprs.len());
            for expr in &group_exprs {
                let val = tail.eval_expr(row, expr)?.unwrap_or(Value::Null);
                key_values.push(val);
            }
            let encoded = encode_group_key(&key_values)?;
            let bucket_idx = match index_by_key.get(&encoded) {
                Some(&idx) => idx,
                None => {
                    let idx = buckets.len();
                    buckets.push(GroupBucket {
                        key_values,
                        aggs: agg_specs.iter().map(AggState::new).collect(),
                    });
                    index_by_key.insert(encoded, idx);
                    idx
                }
            };
            let bucket = &mut buckets[bucket_idx];
            for (spec, state) in agg_specs.iter().zip(bucket.aggs.iter_mut()) {
                let val = match &spec.arg {
                    OwnedArg::Star => None,
                    OwnedArg::Expr(expr) => tail.eval_expr(row, expr)?,
                };
                state.feed(val)?;
            }
        }
    }

    let mut out = Vec::with_capacity(buckets.len());
    for bucket in buckets {
        let mut agg_values = Vec::with_capacity(bucket.aggs.len());
        for state in &bucket.aggs {
            agg_values.push(state.finish()?);
        }
        let mut col_values = Vec::with_capacity(return_slots.len());
        let mut projected = BindingRow::with_capacity(return_slots.len());
        for slot in &return_slots {
            let (name, val) = match slot {
                ReturnSlot::GroupKey {
                    output_name,
                    key_idx,
                } => (output_name, bucket.key_values[*key_idx].clone()),
                ReturnSlot::Aggregate {
                    output_name,
                    agg_idx,
                } => (output_name, agg_values[*agg_idx].clone()),
            };
            col_values.push(val.clone());
            projected.insert(name.clone(), val);
        }
        if !order_sources.is_empty() {
            let order_keys = order_sources
                .iter()
                .map(|src| match src {
                    OrderSource::ReturnCol(idx) => col_values[*idx].clone(),
                    OrderSource::ExtraAgg(agg_idx) => agg_values[*agg_idx].clone(),
                })
                .collect();
            attach_order_keys(&mut projected, order_keys);
        }
        out.push(projected);
    }

    Ok(out)
}

/// Refuse an aggregate that needs every path over a variable-length
/// relationship. The expansion visits each node once, so a second path to a
/// node binds no row, and `count(*)` would miss it.
fn refuse_uncounted_paths(query: &MatchQuery, agg_specs: &[OwnedAgg]) -> crate::Result<()> {
    let variable_length = query
        .clauses
        .iter()
        .flat_map(|clause| &clause.patterns)
        .flat_map(|chain| &chain.triples)
        .any(|triple| triple.edge.is_variable_length());
    let counts_paths = agg_specs.iter().any(|spec| {
        !spec.distinct && !matches!(spec.func, AggregateFunc::Min | AggregateFunc::Max)
    });
    if variable_length && counts_paths {
        return Err(crate::Error::FeatureNotSupported {
            detail: "MATCH: count, sum and avg over a variable-length relationship are not \
                     supported: the expansion returns one path to each node. Use \
                     count(DISTINCT node.id), or write each hop as its own relationship"
                .into(),
        });
    }
    Ok(())
}

fn resolve_order_sources(
    query: &MatchQuery,
    return_slots: &[ReturnSlot],
    agg_specs: &mut Vec<OwnedAgg>,
) -> crate::Result<Vec<OrderSource>> {
    let mut sources = Vec::with_capacity(query.order_by.len());
    for ord in &query.order_by {
        let trimmed = ord.expr.trim();
        if let Some(pos) = query
            .return_columns
            .iter()
            .position(|ret| ret.alias.as_deref() == Some(trimmed) || ret.expr.trim() == trimmed)
        {
            sources.push(OrderSource::ReturnCol(pos));
            continue;
        }
        if let ReturnExpr::Aggregate(call) = parse_return_expr(trimmed)? {
            let owned = OwnedAgg::from_call(call);
            if let Some(pos) = return_slots.iter().position(|slot| {
                matches!(slot, ReturnSlot::Aggregate { agg_idx, .. } if agg_specs[*agg_idx] == owned)
            }) {
                sources.push(OrderSource::ReturnCol(pos));
            } else {
                let agg_idx = agg_specs.len();
                agg_specs.push(owned);
                sources.push(OrderSource::ExtraAgg(agg_idx));
            }
            continue;
        }
        return Err(crate::Error::BadRequest {
            detail: format!(
                "MATCH: ORDER BY expression '{}' must appear in RETURN or be an aggregate",
                ord.expr
            ),
        });
    }
    Ok(sources)
}

#[cfg(test)]
#[path = "aggregate_tests.rs"]
mod tests;
