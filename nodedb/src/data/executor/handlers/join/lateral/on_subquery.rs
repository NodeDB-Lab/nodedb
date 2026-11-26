// SPDX-License-Identifier: BUSL-1.1

//! The ON subqueries of a LEFT JOIN LATERAL: run once, tested per merged row.
//!
//! Each subquery plan runs before the outer loop. A keyed test indexes the
//! subquery's rows by its inner keys and probes each merged row by its
//! merged keys. A scalar test reads the one value and attaches it to the
//! merged row before the scalar comparisons run.

use nodedb_physical::physical_plan::{LateralOnSubquery, LateralOnTest};
use nodedb_types::{ObjectView, Value};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::bridge::scan_filter::{ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::merge_join_docs_binary;
use crate::data::executor::task::ExecutionTask;

use super::super::hash_index::HashIndex;
use super::shared::inner_rows;

/// How a keyed test reads its probe result.
#[derive(Clone, Copy)]
enum KeyedTest {
    /// Some subquery row matches.
    Semi,
    /// No subquery row matches.
    Anti,
    /// No subquery row matches or possibly matches through a NULL.
    AntiNullAware,
}

/// One keyed test: a subquery's rows indexed by its inner keys.
struct Keyed<'a> {
    test: KeyedTest,
    /// The merged-row fields each probe reads, in key order.
    merged_keys: Vec<&'a str>,
    index: HashIndex,
    /// The subquery's rows, which the index answers by position.
    rows: Vec<(String, Vec<u8>)>,
}

/// The ON subqueries of one LATERAL join, ready to test merged rows.
#[derive(Default)]
pub(super) struct OnSubqueryTests<'a> {
    keyed: Vec<Keyed<'a>>,
    /// Every scalar value as one object, keyed by the field each comparison
    /// reads it from. `None` when the join has no scalar subquery.
    scalars: Option<Vec<u8>>,
    /// The scalar comparisons, over the merged row with `scalars` attached.
    comparisons: Vec<ScanFilter>,
}

impl OnSubqueryTests<'_> {
    /// Whether the merged row `merged` passes every ON subquery.
    pub(super) fn pass(
        &self,
        merged: &[u8],
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> crate::Result<bool> {
        for keyed in &self.keyed {
            let keys = keyed.merged_keys.as_slice();
            let passes = match keyed.test {
                KeyedTest::Semi => !keyed
                    .index
                    .probe_row(merged, keys, &keyed.rows)?
                    .1
                    .is_empty(),
                KeyedTest::Anti => keyed
                    .index
                    .probe_row(merged, keys, &keyed.rows)?
                    .1
                    .is_empty(),
                // An empty subquery admits every row, a NULL key included.
                KeyedTest::AntiNullAware => {
                    keyed.index.rows == 0
                        || !keyed
                            .index
                            .composite_not_in_rejects(merged, keys, &keyed.rows)?
                }
            };
            if !passes {
                return Ok(false);
            }
        }
        if self.comparisons.is_empty() {
            return Ok(true);
        }
        let Some(scalars) = &self.scalars else {
            return Ok(ScanFilter::all_match_binary(
                &self.comparisons,
                merged,
                crs,
            )?);
        };
        let row = merge_join_docs_binary(merged, Some(scalars), "", "")?;
        Ok(ScanFilter::all_match_binary(&self.comparisons, &row, crs)?)
    }
}

impl CoreLoop {
    /// Run each ON subquery once and build the tests a merged row takes.
    ///
    /// Each of these ends the join with an error response:
    /// - a subquery plan responds with an error;
    /// - a subquery's rows or comparisons do not decode;
    /// - a scalar subquery returns more than one row (SQLSTATE `21000`).
    pub(super) fn lateral_on_subquery_tests<'a>(
        &mut self,
        task: &ExecutionTask,
        on_subqueries: &'a [LateralOnSubquery],
    ) -> Result<OnSubqueryTests<'a>, Response> {
        let mut tests = OnSubqueryTests::default();
        let mut scalars = std::collections::HashMap::new();
        for on in on_subqueries {
            let resp = self.execute_plan(task, &on.plan);
            if matches!(resp.status, Status::Error) {
                return Err(resp);
            }
            let rows = inner_rows(resp.payload.as_ref(), &on.plan)
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            let comparisons = decode_scan_filters(&on.filters, "LATERAL ON subquery comparison")
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            tests.comparisons.extend(comparisons);
            let test = match &on.test {
                LateralOnTest::Semi => KeyedTest::Semi,
                LateralOnTest::Anti => KeyedTest::Anti,
                LateralOnTest::AntiNullAware => KeyedTest::AntiNullAware,
                LateralOnTest::Scalar {
                    value_field,
                    row_field,
                } => {
                    let value = scalar_value(&rows, value_field)
                        .map_err(|error| self.response_error(task, error))?;
                    scalars.insert(row_field.clone(), value);
                    continue;
                }
            };
            let inner_keys: Vec<&str> = on.keys.iter().map(|(_, inner)| inner.as_str()).collect();
            let rows: Vec<(String, Vec<u8>)> =
                rows.into_iter().map(|row| (String::new(), row)).collect();
            let index = HashIndex::build(&rows, &inner_keys)
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            tests.keyed.push(Keyed {
                test,
                merged_keys: on.keys.iter().map(|(merged, _)| merged.as_str()).collect(),
                index,
                rows,
            });
        }
        if !scalars.is_empty() {
            let object = zerompk::to_msgpack_vec(&Value::Object(scalars)).map_err(|error| {
                self.response_error(
                    task,
                    ErrorCode::Internal {
                        detail: format!("LATERAL ON scalar values serialization: {error}"),
                    },
                )
            })?;
            tests.scalars = Some(object);
        }
        Ok(tests)
    }
}

/// The value of a scalar subquery with `rows` as its result: NULL for no row,
/// the row's `value_field` for one row. More than one row is a cardinality
/// error.
fn scalar_value(rows: &[Vec<u8>], value_field: &str) -> Result<Value, ErrorCode> {
    match rows {
        [] => Ok(Value::Null),
        [row] => {
            let view = ObjectView::new(row).map_err(|error| {
                ErrorCode::from(crate::Error::Codec {
                    detail: format!("LATERAL ON scalar row: {error}"),
                })
            })?;
            let value = view.get(value_field).map_err(|error| {
                ErrorCode::from(crate::Error::Codec {
                    detail: format!("LATERAL ON scalar value: {error}"),
                })
            })?;
            Ok(value.unwrap_or(Value::Null))
        }
        [_, _, ..] => Err(ErrorCode::CardinalityViolation {
            detail: "more than one row returned by a subquery used as an expression".into(),
        }),
    }
}
