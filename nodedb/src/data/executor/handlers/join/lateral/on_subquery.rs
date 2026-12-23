// SPDX-License-Identifier: BUSL-1.1

//! The ON subqueries of a LEFT JOIN LATERAL: run once, tested per merged row.
//!
//! Each subquery plan runs before the outer loop. Each test then reads the
//! subquery's rows in one of these forms:
//! - A keyed test indexes the rows by its inner keys and probes each merged
//!   row by its merged keys.
//! - A correlated `NOT IN` groups the rows by correlation identity and reads
//!   the merged row's group.
//! - An uncorrelated scalar reads its one value once.
//! - A correlated scalar indexes the rows by correlation keys and reads the
//!   merged row's one row when the row reaches the comparisons.
//!
//! The scalar comparisons run over the merged row with every scalar value
//! attached under its row field.

use std::collections::HashMap;

use nodedb_physical::physical_plan::{LateralOnSubquery, LateralOnTest};
use nodedb_query::join_match::ProbeScratch;
use nodedb_types::{ObjectView, Value};

use crate::bridge::envelope::{ErrorCode, Response, Status};
use crate::bridge::scan_filter::{ScanFilter, decode_scan_filters};
use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::handlers::join::merge_join_docs_binary;
use crate::data::executor::task::ExecutionTask;

use super::super::hash_index::HashIndex;
use super::super::null_aware_correlated::CorrelatedNotIn;
use super::super::scalar_left::{TOO_MANY_SCALAR_ROWS, scalar_match};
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

/// A subquery's rows indexed by its inner keys.
struct IndexedRows<'a> {
    /// The merged-row fields each probe reads, in key order.
    merged_keys: Vec<&'a str>,
    index: HashIndex,
    /// The subquery's rows, which the index answers by position.
    rows: Vec<(String, Vec<u8>)>,
}

/// One keyed test.
struct Keyed<'a> {
    test: KeyedTest,
    rows: IndexedRows<'a>,
}

/// One correlated `NOT IN` test.
struct GroupedNotIn<'a> {
    /// The merged-row fields: correlation keys, value key last.
    merged_keys: Vec<&'a str>,
    groups: CorrelatedNotIn,
}

/// One correlated scalar: the value and presence fields of the merged row's
/// one subquery row.
struct KeyedScalar<'a> {
    rows: IndexedRows<'a>,
    value_field: &'a str,
    row_field: &'a str,
    present_field: &'a str,
    present_row_field: &'a str,
}

/// The ON subqueries of one LATERAL join, ready to test merged rows.
#[derive(Default)]
pub(super) struct OnSubqueryTests<'a> {
    keyed: Vec<Keyed<'a>>,
    not_in: Vec<GroupedNotIn<'a>>,
    keyed_scalars: Vec<KeyedScalar<'a>>,
    /// Every uncorrelated scalar value, keyed by the field each comparison
    /// reads it from.
    scalars: HashMap<String, Value>,
    /// `scalars` as one object, when the join has an uncorrelated scalar and
    /// no correlated one. Every merged row attaches the same object then.
    fixed_scalars: Option<Vec<u8>>,
    /// The scalar comparisons, over the merged row with every scalar value
    /// attached.
    comparisons: Vec<ScanFilter>,
}

impl OnSubqueryTests<'_> {
    /// Whether the merged row `merged` passes every ON subquery.
    ///
    /// A correlated scalar whose key matches two or more subquery rows fails
    /// with SQLSTATE `21000`.
    pub(super) fn pass(
        &self,
        merged: &[u8],
        crs: &nodedb_crs::CrsContext<'_>,
        scratch: &mut ProbeScratch,
    ) -> crate::Result<bool> {
        for keyed in &self.keyed {
            let rows = &keyed.rows;
            let keys = rows.merged_keys.as_slice();
            let passes = match keyed.test {
                KeyedTest::Semi => {
                    rows.index.probe_row(merged, keys, &rows.rows, scratch)?;
                    !scratch.matching.hits.is_empty()
                }
                KeyedTest::Anti => {
                    rows.index.probe_row(merged, keys, &rows.rows, scratch)?;
                    scratch.matching.hits.is_empty()
                }
                // An empty subquery admits every row, a NULL key included.
                KeyedTest::AntiNullAware => {
                    rows.index.rows == 0
                        || !rows
                            .index
                            .not_in_rejects(merged, keys, &rows.rows, scratch)?
                }
            };
            if !passes {
                return Ok(false);
            }
        }
        for not_in in &self.not_in {
            if !not_in.groups.keeps(merged, &not_in.merged_keys, scratch)? {
                return Ok(false);
            }
        }
        if self.comparisons.is_empty() {
            return Ok(true);
        }
        let attached = if self.keyed_scalars.is_empty() {
            None
        } else {
            Some(self.row_scalars(merged, scratch)?)
        };
        let Some(scalars) = attached.as_deref().or(self.fixed_scalars.as_deref()) else {
            return Ok(ScanFilter::all_match_binary(
                &self.comparisons,
                merged,
                crs,
            )?);
        };
        let row = merge_join_docs_binary(merged, Some(scalars), "", "")?;
        Ok(ScanFilter::all_match_binary(&self.comparisons, &row, crs)?)
    }

    /// Every scalar value `merged` reads, as one object: the uncorrelated
    /// values, then each correlated scalar's value and presence marker from
    /// the merged row's one subquery row.
    fn row_scalars(&self, merged: &[u8], scratch: &mut ProbeScratch) -> crate::Result<Vec<u8>> {
        let mut values = self.scalars.clone();
        for scalar in &self.keyed_scalars {
            let rows = &scalar.rows;
            let matched =
                scalar_match(&rows.index, merged, &rows.merged_keys, &rows.rows, scratch)?;
            let (value, present) = match matched {
                Some(row) => (
                    row_field_value(row, scalar.value_field)?,
                    row_field_value(row, scalar.present_field)?,
                ),
                None => (Value::Null, Value::Null),
            };
            values.insert(scalar.row_field.to_owned(), value);
            values.insert(scalar.present_row_field.to_owned(), present);
        }
        scalars_object(values)
    }
}

impl CoreLoop {
    /// Run each ON subquery once and build the tests a merged row takes.
    ///
    /// Each of these ends the join with an error response:
    /// - a subquery plan responds with an error;
    /// - a subquery's rows or comparisons do not decode;
    /// - an uncorrelated scalar subquery returns more than one row
    ///   (SQLSTATE `21000`).
    pub(super) fn lateral_on_subquery_tests<'a>(
        &mut self,
        task: &ExecutionTask,
        on_subqueries: &'a [LateralOnSubquery],
    ) -> Result<OnSubqueryTests<'a>, Response> {
        let mut tests = OnSubqueryTests::default();
        for on in on_subqueries {
            let resp = self.run_inline_plan(task, &on.plan);
            if matches!(resp.status, Status::Error) {
                return Err(resp);
            }
            let rows = inner_rows(resp.payload.as_ref(), &on.plan)
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            let comparisons = decode_scan_filters(&on.filters, "LATERAL ON subquery comparison")
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            tests.comparisons.extend(comparisons);
            tests
                .add(on, rows)
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
        }
        if tests.keyed_scalars.is_empty() && !tests.scalars.is_empty() {
            let object = scalars_object(std::mem::take(&mut tests.scalars))
                .map_err(|error| self.response_error(task, ErrorCode::from(error)))?;
            tests.fixed_scalars = Some(object);
        }
        Ok(tests)
    }
}

impl<'a> OnSubqueryTests<'a> {
    /// Add the test of `on`, whose plan returned `rows`.
    fn add(&mut self, on: &'a LateralOnSubquery, rows: Vec<Vec<u8>>) -> crate::Result<()> {
        let rows: Vec<(String, Vec<u8>)> =
            rows.into_iter().map(|row| (String::new(), row)).collect();
        let merged_keys: Vec<&'a str> = on.keys.iter().map(|(merged, _)| merged.as_str()).collect();
        let inner_keys: Vec<&str> = on.keys.iter().map(|(_, inner)| inner.as_str()).collect();
        let test = match &on.test {
            LateralOnTest::Semi => KeyedTest::Semi,
            LateralOnTest::Anti => KeyedTest::Anti,
            LateralOnTest::AntiNullAware => KeyedTest::AntiNullAware,
            LateralOnTest::AntiNullAwareCorrelated => {
                let groups = CorrelatedNotIn::build(&rows, &inner_keys)?;
                self.not_in.push(GroupedNotIn {
                    merged_keys,
                    groups,
                });
                return Ok(());
            }
            LateralOnTest::Scalar {
                value_field,
                row_field,
            } => {
                let value = scalar_value(&rows, value_field)?;
                self.scalars.insert(row_field.clone(), value);
                return Ok(());
            }
            LateralOnTest::ScalarKeyed {
                value_field,
                row_field,
                present_field,
                present_row_field,
            } => {
                let index = HashIndex::build(&rows, &inner_keys)?;
                self.keyed_scalars.push(KeyedScalar {
                    rows: IndexedRows {
                        merged_keys,
                        index,
                        rows,
                    },
                    value_field,
                    row_field,
                    present_field,
                    present_row_field,
                });
                return Ok(());
            }
        };
        let index = HashIndex::build(&rows, &inner_keys)?;
        self.keyed.push(Keyed {
            test,
            rows: IndexedRows {
                merged_keys,
                index,
                rows,
            },
        });
        Ok(())
    }
}

/// The value of an uncorrelated scalar subquery with `rows` as its result:
/// NULL for no row, the row's `value_field` for one row. More than one row
/// is a cardinality error.
fn scalar_value(rows: &[(String, Vec<u8>)], value_field: &str) -> crate::Result<Value> {
    match rows {
        [] => Ok(Value::Null),
        [(_, row)] => row_field_value(row, value_field),
        [_, _, ..] => Err(crate::Error::CardinalityViolation {
            detail: TOO_MANY_SCALAR_ROWS.into(),
        }),
    }
}

/// The value of `field` in the subquery row `row`. A missing field is NULL.
fn row_field_value(row: &[u8], field: &str) -> crate::Result<Value> {
    let view = ObjectView::new(row).map_err(|error| crate::Error::Codec {
        detail: format!("LATERAL ON scalar row: {error}"),
    })?;
    let value = view.get(field).map_err(|error| crate::Error::Codec {
        detail: format!("LATERAL ON scalar value: {error}"),
    })?;
    Ok(value.unwrap_or(Value::Null))
}

/// `values` as one msgpack object a merged row attaches.
fn scalars_object(values: HashMap<String, Value>) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&Value::Object(values)).map_err(|error| crate::Error::Internal {
        detail: format!("LATERAL ON scalar values serialization: {error}"),
    })
}

#[cfg(test)]
#[path = "on_subquery_tests.rs"]
mod tests;
