// SPDX-License-Identifier: BUSL-1.1

//! The fixed-point iteration of a recursive CTE scan, over rows already
//! read and normalized to msgpack maps.
//!
//! The iteration stops at a fixed point (no new rows) or at the statement's
//! LIMIT. Reaching the iteration bound without a fixed point is an error:
//! the rows so far are a prefix of the recursion, never its result.

use std::collections::{HashMap, HashSet};

use nodedb_types::Value;
use nodedb_types::value::coerce::EqCoercedBucket;

use crate::bridge::scan_filter::ScanFilter;

/// One collection row: its storage id and its msgpack map.
pub(super) struct RecursiveRow {
    pub id: String,
    pub body: Vec<u8>,
}

/// The shape of one recursive CTE.
pub(super) struct RecursionSpec<'a> {
    pub rls_preds: &'a [ScanFilter],
    pub base_preds: &'a [ScanFilter],
    pub recursive_preds: &'a [ScanFilter],
    /// `(collection_field, working_table_field)`.
    pub join_link: Option<&'a (String, String)>,
    pub max_iterations: usize,
    pub distinct: bool,
    pub limit: usize,
}

/// Why an iteration stopped without a result.
#[derive(Debug)]
pub(super) enum RecursionError {
    /// A predicate failed to evaluate.
    Eval(nodedb_query::EvalError),
    /// A row failed to decode for its distinct key.
    Decode(String),
    /// `max_iterations` passed with rows still to expand.
    DepthExceeded { max_depth: usize },
}

/// Run the recursion to its fixed point and return the result rows.
pub(super) fn iterate(
    rows: &[RecursiveRow],
    spec: &RecursionSpec<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<Vec<Vec<u8>>, RecursionError> {
    let mut results: Vec<Vec<u8>> = Vec::new();
    let mut seen: HashSet<Vec<u8>> = HashSet::new();

    // A filter-only recursion admits each row once, so a base row is
    // recorded under the key the steps test: its storage id without
    // DISTINCT. Otherwise a step re-admits every base row. A linked
    // recursion without DISTINCT keeps every row it reaches.
    let (base_dedup, base_key) = match (spec.join_link, spec.distinct) {
        (_, true) => (true, ""),
        (None, false) => (true, "id"),
        (Some(_), false) => (false, ""),
    };
    for row in rows {
        if matches(spec.rls_preds, spec.base_preds, &row.body, crs)?
            && admit(base_dedup, &mut seen, row, base_key)?
        {
            results.push(row.body.clone());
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
                if matches(spec.rls_preds, spec.recursive_preds, &row.body, crs)?
                    && let Some(key) = field_value(&row.body, collection_field)?
                {
                    reachable.insert(key, index);
                }
            }
            let mut frontier = results.clone();
            for _ in 0..spec.max_iterations {
                let working: Vec<Value> = frontier
                    .iter()
                    .map(|row| field_value(row, working_field))
                    .collect::<Result<Vec<_>, _>>()?
                    .into_iter()
                    .flatten()
                    .collect();
                if working.is_empty() {
                    return Ok(finish(results, spec.limit));
                }
                let mut step: Vec<usize> = working
                    .iter()
                    .flat_map(|key| reachable.matching(key))
                    .collect();
                // A row two working keys reach is one row of this step, in
                // collection order.
                step.sort_unstable();
                step.dedup();
                let mut new_rows = Vec::new();
                for index in step {
                    let Some(row) = rows.get(index) else {
                        continue;
                    };
                    if admit(spec.distinct, &mut seen, row, "")? {
                        new_rows.push(row.body.clone());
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
                    if matches(spec.rls_preds, spec.recursive_preds, &row.body, crs)?
                        && admit(true, &mut seen, row, if spec.distinct { "" } else { "id" })?
                    {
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

fn finish(mut results: Vec<Vec<u8>>, limit: usize) -> Vec<Vec<u8>> {
    results.truncate(limit);
    results
}

fn matches(
    rls: &[ScanFilter],
    preds: &[ScanFilter],
    body: &[u8],
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<bool, RecursionError> {
    ScanFilter::rls_then_where_binary(rls, preds, body, crs).map_err(RecursionError::Eval)
}

/// Whether `row` is new. With `distinct` off every row is new. `by` selects
/// the key: the storage id (`"id"`), else the row's whole content.
fn admit(
    distinct: bool,
    seen: &mut HashSet<Vec<u8>>,
    row: &RecursiveRow,
    by: &str,
) -> Result<bool, RecursionError> {
    if !distinct {
        return Ok(true);
    }
    let key = if by == "id" {
        format!("id:{}", row.id).into_bytes()
    } else {
        let value = nodedb_types::object_msgpack::decode_object(&row.body)
            .map_err(|e| RecursionError::Decode(e.to_string()))?;
        zerompk::to_msgpack_vec(&value).map_err(|e| RecursionError::Decode(e.to_string()))?
    };
    Ok(seen.insert(key))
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
