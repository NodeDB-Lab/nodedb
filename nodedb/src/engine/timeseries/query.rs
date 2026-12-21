// SPDX-License-Identifier: BUSL-1.1

//! Query execution engine for timeseries data.
//!
//! Provides scan, aggregation, and downsample operations over L1 segments.
//! Uses the `SegmentIndex` to locate relevant segments, then reads and
//! decodes them via the `reader` module.
//!
//! ## Query Flow
//!
//! 1. Caller provides `(series_id, time_range, operation)`.
//! 2. `SegmentIndex::query()` returns segment references overlapping the range.
//! 3. Each segment is read from L1 disk and decompressed.
//! 4. Samples are filtered to the exact time range.
//! 5. Aggregation/downsample is applied if requested.
//! 6. Results are returned.

use std::path::Path;

use super::compress::DictionaryRegistry;
use nodedb_types::timeseries::{SegmentKind, SeriesId, TimeRange};

use super::reader::{self, MetricAggregation, SegmentReadError};
use super::segment_index::SegmentIndex;

/// Query result for metric data.
#[derive(Debug)]
pub enum MetricQueryResult {
    /// Raw samples within the time range.
    Samples(Vec<(i64, f64)>),
    /// Aggregated result.
    Aggregation(MetricAggregation),
    /// Downsampled result (window_start_ts, avg_value).
    Downsampled(Vec<(i64, f64)>),
}

/// Query result for log data.
#[derive(Debug)]
pub struct LogQueryResult {
    pub entries: Vec<nodedb_types::timeseries::LogEntry>,
}

/// Errors from query execution.
#[derive(Debug, thiserror::Error)]
pub enum QueryError {
    #[error("segment read error: {0}")]
    SegmentRead(#[from] SegmentReadError),
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("no data found for series {series_id}")]
    NoData { series_id: SeriesId },
}

/// Timeseries query executor.
///
/// Reads L1 segments and applies operations (scan, aggregate, downsample).
/// NOT thread-safe — lives on a single Data Plane core.
pub struct TimeseriesQueryEngine<'a> {
    /// Segment index for locating relevant segments.
    segment_index: &'a SegmentIndex,
    /// Base directory for L1 segment files.
    l1_dir: &'a Path,
    /// Dictionary registry for log decompression.
    log_registry: &'a DictionaryRegistry,
}

impl<'a> TimeseriesQueryEngine<'a> {
    pub fn new(
        segment_index: &'a SegmentIndex,
        l1_dir: &'a Path,
        log_registry: &'a DictionaryRegistry,
    ) -> Self {
        Self {
            segment_index,
            l1_dir,
            log_registry,
        }
    }

    /// Scan all metric samples for a series within a time range.
    pub fn scan_metrics(
        &self,
        series_id: SeriesId,
        range: &TimeRange,
    ) -> Result<Vec<(i64, f64)>, QueryError> {
        let segments = self.segment_index.query(series_id, range);
        if segments.is_empty() {
            return Ok(Vec::new());
        }

        let mut all_samples = Vec::new();

        for seg in &segments {
            if seg.kind != SegmentKind::Metric {
                continue;
            }

            let path = self.l1_dir.join(&seg.path);
            let data = reader::read_metric_segment(&path)?;

            // Filter to exact time range.
            for (ts, val) in data.samples {
                if range.contains(ts) {
                    all_samples.push((ts, val));
                }
            }
        }

        // Sort by timestamp for ordered output.
        all_samples.sort_by_key(|&(ts, _)| ts);
        Ok(all_samples)
    }

    /// Aggregate metrics for a series within a time range.
    pub fn aggregate_metrics(
        &self,
        series_id: SeriesId,
        range: &TimeRange,
    ) -> Result<Option<MetricAggregation>, QueryError> {
        let samples = self.scan_metrics(series_id, range)?;
        Ok(MetricAggregation::compute(&samples))
    }

    /// Downsample metrics into fixed time windows.
    pub fn downsample_metrics(
        &self,
        series_id: SeriesId,
        range: &TimeRange,
        window_ms: i64,
    ) -> Result<Vec<(i64, f64)>, QueryError> {
        let samples = self.scan_metrics(series_id, range)?;
        Ok(reader::downsample(&samples, window_ms))
    }

    /// Scan all log entries for a series within a time range.
    pub fn scan_logs(
        &self,
        series_id: SeriesId,
        range: &TimeRange,
    ) -> Result<Vec<nodedb_types::timeseries::LogEntry>, QueryError> {
        let segments = self.segment_index.query(series_id, range);
        if segments.is_empty() {
            return Ok(Vec::new());
        }

        let mut all_entries = Vec::new();

        for seg in &segments {
            if seg.kind != SegmentKind::Log {
                continue;
            }

            let path = self.l1_dir.join(&seg.path);
            let data = reader::read_log_segment(&path, self.log_registry)?;

            for entry in data.entries {
                if range.contains(entry.timestamp_ms) {
                    all_entries.push(entry);
                }
            }
        }

        all_entries.sort_by_key(|e| e.timestamp_ms);
        Ok(all_entries)
    }
}

#[cfg(test)]
#[path = "query_tests.rs"]
mod tests;
