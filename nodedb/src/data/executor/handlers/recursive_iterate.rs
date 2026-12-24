// SPDX-License-Identifier: BUSL-1.1

//! The fixed-point iteration of a recursive CTE scan, over rows already
//! read and normalized to msgpack maps.
//!
//! The iteration stops at a fixed point (no new rows) or at the statement's
//! LIMIT. Reaching the iteration bound without a fixed point is an error:
//! the rows so far are a prefix of the recursion, never its result.
//!
//! A step joins each collection row to each row of the previous step its
//! link reaches, and evaluates the arm over that joined row. UNION ALL keeps
//! one row per joined pair. UNION keeps one row per distinct output.

use std::collections::{HashMap, HashSet};

use nodedb_types::Value;
use nodedb_types::value::coerce::EqCoercedBucket;

use crate::bridge::envelope::ErrorCode;
use crate::bridge::expr_eval::ComputedColumn;
use crate::bridge::scan_filter::ScanFilter;
use crate::data::executor::deadline::DeadlineCheck;
use crate::data::executor::handlers::document::read::projection::apply_projection_msgpack;
use crate::data::executor::handlers::join::merge_join_docs_binary;
use crate::data::executor::handlers::scan_budget::RowBudget;

/// One collection row: its storage id and its msgpack map.
pub(super) struct RecursiveRow {
    pub id: String,
    pub body: Vec<u8>,
}

/// What the two arms evaluate over each row, decoded from the plan's
/// `RecursiveStep`. The default returns collection rows as stored.
#[derive(Default)]
pub(super) struct StepWork {
    pub collection_alias: String,
    pub working_alias: String,
    /// Predicates over the joined row.
    pub filters: Vec<ScanFilter>,
    /// The base arm's output columns over the collection row.
    pub base_columns: Vec<ComputedColumn>,
    /// The recursive arm's output columns over the joined row.
    pub step_columns: Vec<ComputedColumn>,
}

impl StepWork {
    /// The CTE row of one joined pair, or `None` when a predicate drops it.
    fn row(
        &self,
        collection_row: &[u8],
        working_row: &[u8],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> Result<Option<Vec<u8>>, RecursionError> {
        if self.filters.is_empty() && self.step_columns.is_empty() {
            return Ok(Some(collection_row.to_vec()));
        }
        let joined = merge_join_docs_binary(
            collection_row,
            Some(working_row),
            &self.collection_alias,
            &self.working_alias,
        )
        .map_err(RecursionError::Eval)?;
        if !ScanFilter::all_match_binary(&self.filters, &joined, crs)
            .map_err(RecursionError::Eval)?
        {
            return Ok(None);
        }
        if self.step_columns.is_empty() {
            return Ok(Some(collection_row.to_vec()));
        }
        project(&joined, &self.step_columns, crs).map(Some)
    }
}

/// The shape of one recursive CTE. `rows` carry the read policy already.
pub(super) struct RecursionSpec<'a> {
    pub base_preds: &'a [ScanFilter],
    pub recursive_preds: &'a [ScanFilter],
    /// `(collection_field, working_table_field)`.
    pub join_link: Option<&'a (String, String)>,
    pub step: &'a StepWork,
    pub max_iterations: usize,
    pub distinct: bool,
    pub limit: usize,
    /// The byte budget of the result rows. `0` disables the bound.
    pub budget_bytes: usize,
    pub deadline: &'a DeadlineCheck,
}

/// Why an iteration stopped without a result.
#[derive(Debug)]
pub(super) enum RecursionError {
    /// A predicate failed to evaluate.
    Eval(nodedb_query::EvalError),
    /// An output column failed to evaluate.
    Project(crate::Error),
    /// A row failed to decode for its distinct key.
    Decode(String),
    /// `max_iterations` passed with rows still to expand.
    DepthExceeded { max_depth: usize },
    /// The result rows passed the byte budget.
    OverBudget(ErrorCode),
    /// The statement's deadline passed.
    DeadlineExceeded,
}

/// Run the recursion to its fixed point and return the result rows.
pub(super) fn iterate(
    rows: &[RecursiveRow],
    spec: &RecursionSpec<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Vec<Vec<u8>>, RecursionError> {
    let mut results: Vec<Vec<u8>> = Vec::new();
    let mut seen: HashSet<Vec<u8>> = HashSet::new();
    let mut budget = RowBudget::new(spec.budget_bytes);

    // A filter-only recursion admits each row once, so a base row is
    // recorded under the key the steps test: its storage id without
    // DISTINCT. Otherwise a step re-admits every base row. A linked
    // recursion without DISTINCT keeps every row it reaches.
    let by_id = spec.join_link.is_none() && !spec.distinct;
    for row in rows {
        check_deadline(spec)?;
        if !matches(spec.base_preds, &row.body, crs)? {
            continue;
        }
        let body = project(&row.body, &spec.step.base_columns, crs)?;
        let admitted = if by_id {
            seen.insert(id_key(row))
        } else {
            admit(spec.distinct, &mut seen, &body)?
        };
        if admitted {
            charge(&mut budget, &body)?;
            results.push(body);
        }
    }
    if results.len() >= spec.limit {
        results.truncate(spec.limit);
        return Ok(results);
    }

    match spec.join_link {
        Some((collection_field, working_field)) => {
            // The rows a recursive step can reach, indexed once by their link
            // value: the recursive predicate and the link column do not change
            // between steps.
            let mut reachable = LinkIndex::default();
            for (index, row) in rows.iter().enumerate() {
                if matches(spec.recursive_preds, &row.body, crs)?
                    && let Some(key) = field_value(&row.body, collection_field)?
                {
                    reachable.insert(key, index);
                }
            }
            let mut frontier = results.clone();
            for _ in 0..spec.max_iterations {
                let pairs = linked_pairs(&frontier, working_field, &reachable, spec)?;
                let mut new_rows = Vec::new();
                for (collection_index, working_index) in pairs {
                    check_deadline(spec)?;
                    let (Some(row), Some(working)) =
                        (rows.get(collection_index), frontier.get(working_index))
                    else {
                        continue;
                    };
                    let Some(body) = spec.step.row(&row.body, working, crs)? else {
                        continue;
                    };
                    if admit(spec.distinct, &mut seen, &body)? {
                        charge(&mut budget, &body)?;
                        new_rows.push(body);
                    }
                }
                if new_rows.is_empty() {
                    return Ok(finish(results, spec.limit));
                }
                results.extend(new_rows.iter().cloned());
                if results.len() >= spec.limit {
                    return Ok(finish(results, spec.limit));
                }
                frontier = new_rows;
            }
        }
        None => {
            // Filter-only recursion: each step admits every collection row
            // the recursive predicate matches and that is not yet a result.
            // Without DISTINCT a row is told apart by its storage id.
            for _ in 0..spec.max_iterations {
                let mut new_rows = Vec::new();
                for row in rows {
                    check_deadline(spec)?;
                    if !matches(spec.recursive_preds, &row.body, crs)? {
                        continue;
                    }
                    let admitted = if by_id {
                        seen.insert(id_key(row))
                    } else {
                        admit(true, &mut seen, &row.body)?
                    };
                    if admitted {
                        charge(&mut budget, &row.body)?;
                        new_rows.push(row.body.clone());
                    }
                }
                if new_rows.is_empty() {
                    return Ok(finish(results, spec.limit));
                }
                results.extend(new_rows);
                if results.len() >= spec.limit {
                    return Ok(finish(results, spec.limit));
                }
            }
        }
    }
    Err(RecursionError::DepthExceeded {
        max_depth: spec.max_iterations,
    })
}

/// The `(collection row, working row)` pairs the link joins, in collection
/// order. A NULL link value joins nothing.
fn linked_pairs(
    frontier: &[Vec<u8>],
    working_field: &str,
    reachable: &LinkIndex,
    spec: &RecursionSpec<'_>,
) -> Result<Vec<(usize, usize)>, RecursionError> {
    let mut pairs = Vec::new();
    for (working_index, row) in frontier.iter().enumerate() {
        let Some(key) = field_value(row, working_field)? else {
            continue;
        };
        for collection_index in reachable.matching(&key) {
            check_deadline(spec)?;
            pairs.push((collection_index, working_index));
        }
    }
    pairs.sort_unstable();
    Ok(pairs)
}

fn check_deadline(spec: &RecursionSpec<'_>) -> Result<(), RecursionError> {
    if spec.deadline.expired() {
        return Err(RecursionError::DeadlineExceeded);
    }
    Ok(())
}

fn charge(budget: &mut RowBudget, body: &[u8]) -> Result<(), RecursionError> {
    budget
        .charge(body.len())
        .map_err(RecursionError::OverBudget)
}

/// `columns` evaluated over `row`. No columns keep the row as stored.
fn project(
    row: &[u8],
    columns: &[ComputedColumn],
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Vec<u8>, RecursionError> {
    apply_projection_msgpack(row, columns, &[], crs).map_err(RecursionError::Project)
}

fn finish(mut results: Vec<Vec<u8>>, limit: usize) -> Vec<Vec<u8>> {
    results.truncate(limit);
    results
}

fn matches(
    preds: &[ScanFilter],
    body: &[u8],
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<bool, RecursionError> {
    ScanFilter::all_match_binary(preds, body, crs).map_err(RecursionError::Eval)
}

/// Whether `body` is a new row. With `distinct` off every row is new.
fn admit(distinct: bool, seen: &mut HashSet<Vec<u8>>, body: &[u8]) -> Result<bool, RecursionError> {
    if !distinct {
        return Ok(true);
    }
    let value = nodedb_types::object_msgpack::decode_object(body)
        .map_err(|e| RecursionError::Decode(e.to_string()))?;
    let key = zerompk::to_msgpack_vec(&value).map_err(|e| RecursionError::Decode(e.to_string()))?;
    Ok(seen.insert(key))
}

/// The key that tells collection rows apart by storage id.
fn id_key(row: &RecursiveRow) -> Vec<u8> {
    row.id.clone().into_bytes()
}

/// The value of `field` in a msgpack map row. `None` when absent or NULL.
fn field_value(body: &[u8], field: &str) -> Result<Option<Value>, RecursionError> {
    let view = nodedb_types::object_msgpack::ObjectView::new(body)
        .map_err(|e| RecursionError::Decode(e.to_string()))?;
    view.get(field)
        .map(|value| value.filter(|value| !value.is_null()))
        .map_err(|e| RecursionError::Decode(e.to_string()))
}

/// Collection rows by link value, matched by the equality a WHERE `=` uses.
#[derive(Default)]
struct LinkIndex {
    buckets: HashMap<EqCoercedBucket, Vec<(Value, usize)>>,
}

impl LinkIndex {
    fn insert(&mut self, key: Value, row: usize) {
        if let Some(bucket) = key.eq_coerced_bucket() {
            self.buckets.entry(bucket).or_default().push((key, row));
        }
    }

    /// The rows whose link value equals `key`.
    fn matching<'a>(&'a self, key: &'a Value) -> impl Iterator<Item = usize> + 'a {
        key.eq_coerced_bucket()
            .and_then(|bucket| self.buckets.get(&bucket))
            .into_iter()
            .flatten()
            .filter(move |(value, _)| value.eq_coerced(key))
            .map(|(_, row)| *row)
    }
}

#[cfg(test)]
#[path = "recursive_iterate_tests.rs"]
mod tests;
