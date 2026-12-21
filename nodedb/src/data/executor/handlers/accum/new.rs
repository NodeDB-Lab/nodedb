// SPDX-License-Identifier: BUSL-1.1

//! `AggAccum::new` — construct the zero-state accumulator for a spec.

use std::collections::{HashMap, HashSet};

use super::state::AggAccum;
use nodedb_physical::physical_plan::{AggregateParam, AggregateSpec};

/// A spec whose `param` is not the one its function takes. A default would
/// answer a different question than the one asked, so this is an error.
fn wrong_param(agg: &AggregateSpec, expected: &str) -> crate::Error {
    crate::Error::BadRequest {
        detail: format!(
            "{}() needs {expected}, the spec carries {:?}",
            agg.function, agg.param
        ),
    }
}

/// The fraction of `approx_percentile` / `percentile_cont`, in `[0, 1]`.
fn percentile_param(agg: &AggregateSpec) -> crate::Result<f64> {
    match agg.param {
        Some(AggregateParam::Percentile { fraction }) if (0.0..=1.0).contains(&fraction) => {
            Ok(fraction)
        }
        _ => Err(wrong_param(agg, "a percentile fraction in [0, 1]")),
    }
}

/// The `k` of `approx_topk`, at least 1.
fn topk_param(agg: &AggregateSpec) -> crate::Result<usize> {
    match agg.param {
        Some(AggregateParam::TopK { k }) if k >= 1 => {
            usize::try_from(k).map_err(|_| wrong_param(agg, "a k this platform can hold"))
        }
        _ => Err(wrong_param(agg, "a k of at least 1")),
    }
}

impl AggAccum {
    /// The zero-state accumulator of `agg`. Every name in
    /// `GENERIC_AGGREGATE_FUNCTIONS` has one. Any other name is refused: the
    /// Control Plane refuses unknown names before it builds a spec, and this
    /// guard keeps an unknown name from ever accumulating as another function.
    pub(crate) fn new(agg: &AggregateSpec) -> crate::Result<Self> {
        Ok(match agg.function.as_str() {
            "count" => AggAccum::Count { n: 0 },
            "sum" | "avg" => AggAccum::SumAvg {
                sum: nodedb_query::ExactSum::new(),
            },
            "sum_distinct" | "avg_distinct" => AggAccum::SumAvgDistinct {
                seen: HashMap::new(),
            },
            "min" => AggAccum::Min { best: None },
            "max" => AggAccum::Max { best: None },
            "count_distinct" => AggAccum::CountDistinct {
                seen: HashSet::new(),
            },
            "stddev" | "stddev_pop" | "stddev_samp" | "variance" | "var_pop" | "var_samp"
            | "ts_stddev" => AggAccum::Welford {
                moments: nodedb_types::array_agg::Moments::default(),
            },
            "approx_count_distinct" => AggAccum::Hll {
                hll: nodedb_types::approx::HyperLogLog::new(),
            },
            "approx_percentile" => AggAccum::TDigest {
                digest: nodedb_types::approx::TDigest::new(),
                pct: percentile_param(agg)?,
            },
            "approx_topk" => {
                let k = topk_param(agg)?;
                AggAccum::TopK {
                    ss: nodedb_types::approx::SpaceSaving::new(k),
                    k,
                }
            }
            "array_agg" => AggAccum::ArrayAgg { values: Vec::new() },
            "array_agg_distinct" => AggAccum::ArrayAggDistinct {
                seen: HashSet::new(),
                values: Vec::new(),
            },
            "percentile_cont" => {
                let pct = percentile_param(agg)?;
                AggAccum::PercentileCont {
                    values: Vec::new(),
                    pct,
                }
            }
            "string_agg" | "group_concat" => AggAccum::StringAgg { parts: Vec::new() },
            unknown => {
                return Err(crate::Error::FeatureNotSupported {
                    detail: format!("aggregate function {unknown}() has no accumulator"),
                });
            }
        })
    }
}

#[cfg(test)]
#[path = "new_tests.rs"]
mod tests;
