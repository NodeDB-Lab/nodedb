// SPDX-License-Identifier: BUSL-1.1

//! One normalized timeseries ingest batch, parsed once.
//!
//! The temporal gate, the declared-column admit and the timestamp stamp all
//! read the one parse a [`ParsedTsBatch`] holds.
//!
//! A row is a line the parser parses. A blank line and a comment line (`#`)
//! are not rows. The parse skips them, and the stamped lines drop them, so
//! the stamped text, the parsed lines and every row count agree.

use super::normalize::NANOS_PER_MILLI;
use crate::engine::timeseries::ilp::{IlpError, IlpLine, ParsedIlpBatch, parse_batch};

/// The parsed rows of one normalized line-protocol batch.
pub(in crate::data::executor) struct ParsedTsBatch<'b> {
    /// Every line of the batch that is neither blank nor a comment.
    parsed: ParsedIlpBatch<'b>,
}

impl<'b> ParsedTsBatch<'b> {
    /// Parse `text`. A malformed line refuses the whole batch.
    pub(in crate::data::executor) fn parse(text: &'b str) -> Result<Self, IlpError> {
        Ok(Self {
            parsed: parse_batch(text)?,
        })
    }

    /// The parsed lines, in batch order.
    pub(in crate::data::executor) fn lines(&self) -> &[IlpLine<'b>] {
        self.parsed.lines()
    }

    /// Each row's source line, trimmed. A row without a timestamp takes
    /// `default_timestamp_ms`, so every replica stores the same instant.
    ///
    /// One stamped line comes from each parsed line, in batch order.
    pub(in crate::data::executor) fn stamp_timestamps(
        &self,
        default_timestamp_ms: i64,
    ) -> Vec<String> {
        self.lines()
            .iter()
            .map(|row| {
                let line = row.raw.trim();
                if row.timestamp_ns.is_some() {
                    line.to_string()
                } else {
                    format!("{line} {}", default_timestamp_ms * NANOS_PER_MILLI)
                }
            })
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A line without a timestamp takes the batch default. One that carries
    /// its own keeps it byte for byte.
    #[test]
    fn stamping_fills_only_the_lines_that_carry_no_timestamp() {
        let text = "cpu,owner=alice value=1i\ncpu,owner=alice value=2i 1700000000000000000\n";
        let batch = ParsedTsBatch::parse(text).expect("parse");
        assert_eq!(
            batch.stamp_timestamps(7),
            vec![
                "cpu,owner=alice value=1i 7000000".to_string(),
                "cpu,owner=alice value=2i 1700000000000000000".to_string(),
            ]
        );
    }

    /// A malformed line is reported, so it is never stamped or passed on.
    #[test]
    fn a_malformed_line_is_reported() {
        assert!(ParsedTsBatch::parse("cpu\n").is_err());
    }

    /// Blank and comment lines are dropped, and the rest are trimmed. Each
    /// row keeps its own timestamp across the dropped lines.
    #[test]
    fn stamping_matches_each_physical_line_to_its_parse() {
        let text = "  cpu v=1i 5\r\n\n# note\ncpu v=2i\r\n   \n  # indented note\ncpu v=3i 9\n";
        let batch = ParsedTsBatch::parse(text).expect("parse");
        assert_eq!(batch.lines().len(), 3);
        let stamped = batch.stamp_timestamps(1);
        assert_eq!(
            stamped,
            vec![
                "cpu v=1i 5".to_string(),
                "cpu v=2i 1000000".to_string(),
                "cpu v=3i 9".to_string(),
            ]
        );
        assert_eq!(stamped.len(), batch.lines().len());
    }

    /// A batch of comments alone holds no row.
    #[test]
    fn a_batch_of_comments_stamps_no_line() {
        let batch = ParsedTsBatch::parse("# one\n  # two\n").expect("parse");
        assert!(batch.lines().is_empty());
        assert!(batch.stamp_timestamps(1).is_empty());
    }
}
