// SPDX-License-Identifier: BUSL-1.1

//! AUTO_TIER routing of one timeseries scan on the core that owns the
//! collection: which part of the range raw rows serve, and which parts each
//! downsample tier serves.

use nodedb_physical::physical_plan::{TierRead, TierSource, TieringPlan};

use crate::bridge::scan_filter::ScanFilter;

/// One part of the range a downsample tier serves: buckets in `[start, end)`.
#[derive(Debug, Clone)]
pub(super) struct TierSpan {
    pub tier: TierRead,
    pub start: i64,
    pub end: i64,
}

/// A scan's range split across raw rows and downsample tiers.
#[derive(Debug, Clone)]
pub(super) struct TierSplit {
    /// The inclusive range raw rows serve. `None` when tiers serve all of it.
    pub raw_range: Option<(i64, i64)>,
    /// The ranges downsample tiers serve, newest first.
    pub tiers: Vec<TierSpan>,
}

/// Split the inclusive `time_range` by `tiering` at `now_ms`. Without a
/// tier layout, raw rows serve the whole range.
pub(super) fn split_tiers(
    tiering: Option<&TieringPlan>,
    time_range: (i64, i64),
    now_ms: i64,
) -> crate::Result<TierSplit> {
    let Some(plan) = tiering else {
        return Ok(TierSplit {
            raw_range: Some(time_range),
            tiers: Vec::new(),
        });
    };
    let segments = plan
        .segments(time_range, now_ms)
        .map_err(|e| crate::Error::BadRequest {
            detail: format!("AUTO_TIER: {e}"),
        })?;
    let mut split = TierSplit {
        raw_range: None,
        tiers: Vec::new(),
    };
    for segment in segments {
        match segment.source {
            TierSource::Raw => {
                split.raw_range = Some((segment.start, segment.end.saturating_sub(1)));
            }
            TierSource::Tier(index) => {
                let tier =
                    plan.tiers
                        .get(index)
                        .cloned()
                        .ok_or_else(|| crate::Error::Internal {
                            detail: format!(
                                "AUTO_TIER segment names tier {index}, which the plan lacks"
                            ),
                        })?;
                split.tiers.push(TierSpan {
                    tier,
                    start: segment.start,
                    end: segment.end,
                });
            }
        }
    }
    Ok(split)
}

/// Refuse a read that needs raw rows over a range only downsampled tiers
/// hold: a raw scan, or the generic aggregate's input scan.
pub(super) fn refuse_raw_read_of_tiers(collection: &str, split: &TierSplit) -> crate::Result<()> {
    match split.tiers.first() {
        None => Ok(()),
        Some(span) => Err(crate::Error::BadRequest {
            detail: format!(
                "rows of '{collection}' in [{}, {}) are held only by AUTO_TIER tier {} \
                 ('{}') as downsampled buckets; this query needs raw rows, so narrow the time \
                 range to the raw retention window or use an aggregate the tiers can merge \
                 (COUNT, SUM, AVG, MIN, MAX without GROUP BY columns)",
                span.start, span.end, span.tier.tier_index, span.tier.aggregate
            ),
        }),
    }
}

/// The reasons a grouped scan cannot merge tier buckets exactly, checked
/// before any tier is read.
///
/// Tier buckets hold per-bucket totals with no group columns, no per-row
/// predicates, and no variance state. `time_key` names the column whose
/// bounds already narrowed the range.
pub(super) fn refuse_unmergeable(
    collection: &str,
    span: &TierSpan,
    shape: TierMergeShape<'_>,
) -> crate::Result<()> {
    let TierMergeShape {
        group_by,
        aggregates,
        bucket_interval_ms,
        filter_predicates,
        time_key,
        time_key_kind,
        temporal,
    } = shape;
    let resolution = span.tier.resolution_ms;
    let reason = if !group_by.is_empty() {
        Some("tier buckets carry no GROUP BY columns".to_string())
    } else if let Some(filter) = filter_predicates
        .iter()
        .find(|f| !narrows_time_range(f, time_key, time_key_kind))
    {
        Some(format!(
            "the predicate on '{}' cannot be applied to downsampled buckets",
            filter.field
        ))
    } else if !edge_on_bucket(span.start, resolution, i64::MIN)
        || !edge_on_bucket(span.end, resolution, i64::MAX)
    {
        Some(format!(
            "the query's time bounds fall inside a {resolution}ms tier bucket; align them to \
             the tier resolution"
        ))
    } else if bucket_interval_ms > 0 && bucket_interval_ms % span.tier.resolution_ms != 0 {
        Some(format!(
            "time_bucket width {bucket_interval_ms}ms is not a multiple of the tier's {}ms \
             resolution",
            span.tier.resolution_ms
        ))
    } else if temporal {
        Some("FOR SYSTEM_TIME / FOR VALID_TIME reads raw versions only".to_string())
    } else {
        aggregates
            .iter()
            .find(|(op, _)| !matches!(op.as_str(), "count" | "sum" | "avg" | "min" | "max"))
            .map(|(op, field)| {
                format!("{op}({field}) cannot be merged exactly from downsampled buckets")
            })
    };
    match reason {
        None => Ok(()),
        Some(reason) => Err(crate::Error::BadRequest {
            detail: format!(
                "AUTO_TIER on '{collection}': [{}, {}) is held by tier {} ('{}'); {reason}",
                span.start, span.end, span.tier.tier_index, span.tier.aggregate
            ),
        }),
    }
}

/// Whether `filter` only bounds the time key with a whole-millisecond literal
/// that `time_range::narrow_time_range` lowers, so the scan's time range
/// already applies it exactly.
fn narrows_time_range(
    filter: &ScanFilter,
    time_key: &str,
    time_key_kind: crate::engine::timeseries::columnar_memtable::TimeKind,
) -> bool {
    use crate::bridge::scan_filter::FilterOp;
    if !filter.clauses.is_empty() || filter.expr.is_some() {
        return false;
    }
    if filter.op == FilterOp::MatchAll {
        return true;
    }
    filter.field.eq_ignore_ascii_case(time_key)
        && matches!(
            filter.op,
            FilterOp::Gt | FilterOp::Gte | FilterOp::Lt | FilterOp::Lte
        )
        && time_key_kind.literal_ms(&filter.value).is_some()
        && super::time_range::is_whole_ms(&filter.value)
}

/// Whether a span edge falls on a tier bucket boundary, so the buckets the
/// span reads hold no row outside it. The open end of the range (`open`)
/// has no row beyond it.
fn edge_on_bucket(edge: i64, resolution_ms: i64, open: i64) -> bool {
    edge == open || edge.rem_euclid(resolution_ms) == 0
}

/// The parts of a grouped scan [`refuse_unmergeable`] checks.
pub(super) struct TierMergeShape<'a> {
    pub group_by: &'a [String],
    pub aggregates: &'a [(String, String)],
    pub bucket_interval_ms: i64,
    pub filter_predicates: &'a [ScanFilter],
    pub time_key: &'a str,
    pub time_key_kind: crate::engine::timeseries::columnar_memtable::TimeKind,
    pub temporal: bool,
}

#[cfg(test)]
#[path = "tier_route_tests.rs"]
mod tests;
