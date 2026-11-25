// SPDX-License-Identifier: BUSL-1.1

//! The per-query scan byte budget, `QueryTuning::max_scan_result_bytes`.
//!
//! A read with no row bound charges each row it keeps to a [`RowBudget`].
//! The charge that takes the kept total past the budget is
//! `ResourcesExhausted`. So a read returns every row it keeps, or it fails.
//! No row count derived from the budget ever cuts a read short.
//!
//! A real `LIMIT` from the query is a row bound, and it stays one.
//!
//! A budget of `0` disables the bound.

use crate::bridge::envelope::ErrorCode;

/// The bytes a kept document row's id adds to the budget. A `StorageKey`
/// renders to exactly 8 hex characters downstream.
pub(in crate::data::executor) const KEY_BYTES: usize = 8;

/// The scan byte budget of one read, charged once per kept row.
///
/// The charge that takes the kept total past the limit fails with
/// `ResourcesExhausted`. A limit of `0` disables the bound.
#[derive(Debug, Clone, Copy)]
pub(in crate::data::executor) struct RowBudget {
    limit: usize,
    used: usize,
}

impl RowBudget {
    /// A budget of `limit` bytes with nothing charged.
    pub(in crate::data::executor) const fn new(limit: usize) -> Self {
        Self { limit, used: 0 }
    }

    /// Charge one kept row of `bytes`. Fails once the kept total passes the
    /// limit.
    pub(in crate::data::executor) fn charge(&mut self, bytes: usize) -> Result<(), ErrorCode> {
        self.used = self.used.saturating_add(bytes);
        if self.exceeded() {
            return Err(ErrorCode::ResourcesExhausted);
        }
        Ok(())
    }

    /// Charge one kept `(id, body)` row: its id bytes plus its body bytes.
    pub(in crate::data::executor) fn charge_row(
        &mut self,
        id: &str,
        body: &[u8],
    ) -> Result<(), ErrorCode> {
        self.charge(id.len().saturating_add(body.len()))
    }

    /// Whether the kept total is past the limit.
    pub(in crate::data::executor) fn exceeded(&self) -> bool {
        budget_exceeded(self.used, self.limit)
    }
}

/// True when `total_bytes` exceeds the per-query scan budget. A `budget_bytes`
/// of 0 disables the check (treated as unlimited), matching the row-shape helpers.
pub(in crate::data::executor::handlers) fn budget_exceeded(
    total_bytes: usize,
    budget_bytes: usize,
) -> bool {
    budget_bytes != 0 && total_bytes > budget_bytes
}

/// Return `true` if the materialized rows exceed the byte budget.
///
/// Sums each row's value bytes plus its id length and delegates to
/// [`budget_exceeded`]. A `budget_bytes` of 0 disables the check (treated as
/// unlimited) so the bound can be turned off via configuration.
pub(in crate::data::executor::handlers) fn scan_bytes_exceeded(
    rows: &[(String, Vec<u8>)],
    budget_bytes: usize,
) -> bool {
    if budget_bytes == 0 {
        return false;
    }
    let total = rows.iter().fold(0usize, |acc, (id, value)| {
        acc.saturating_add(value.len()).saturating_add(id.len())
    });
    budget_exceeded(total, budget_bytes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn row_budget_fails_on_the_charge_past_the_limit() {
        let mut budget = RowBudget::new(10);
        assert!(budget.charge(4).is_ok());
        assert!(budget.charge_row("ab", b"cdef").is_ok());
        assert!(!budget.exceeded(), "a total equal to the limit fits");
        assert!(matches!(
            budget.charge(1),
            Err(ErrorCode::ResourcesExhausted)
        ));
        assert!(budget.exceeded());
    }

    #[test]
    fn row_budget_of_zero_is_unlimited() {
        let mut budget = RowBudget::new(0);
        for _ in 0..1000 {
            assert!(budget.charge(usize::MAX / 2).is_ok());
        }
        assert!(!budget.exceeded());
    }

    #[test]
    fn budget_of_zero_is_unlimited() {
        assert!(!budget_exceeded(1_000_000, 0));
        assert!(budget_exceeded(1025, 1024));
        assert!(!budget_exceeded(1024, 1024));
    }

    #[test]
    fn bytes_within_budget_not_exceeded() {
        let rows = vec![
            ("a".to_string(), vec![0u8; 100]),
            ("b".to_string(), vec![0u8; 100]),
        ];
        // 100 + 1 + 100 + 1 = 202 <= 1024.
        assert!(!scan_bytes_exceeded(&rows, 1024));
    }

    #[test]
    fn bytes_over_budget_exceeded() {
        let rows = vec![
            ("a".to_string(), vec![0u8; 600]),
            ("b".to_string(), vec![0u8; 600]),
        ];
        // 601 + 601 = 1202 > 1024.
        assert!(scan_bytes_exceeded(&rows, 1024));
    }

    #[test]
    fn zero_budget_disables_check() {
        let rows = vec![("a".to_string(), vec![0u8; 1_000_000])];
        assert!(!scan_bytes_exceeded(&rows, 0));
    }
}
