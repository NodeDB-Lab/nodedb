// SPDX-License-Identifier: BUSL-1.1

/// The refusal a KV write answers while the engine is over its memory budget.
///
/// Every gate answers it before the write touches a row. The code proves that,
/// so the funnel cancels the write's WAL record and restart does not replay a
/// refused write.
pub(in crate::data::executor) fn over_budget_refusal() -> crate::bridge::envelope::ErrorCode {
    crate::bridge::envelope::ErrorCode::Backpressure {
        engine: "kv".into(),
    }
}

#[cfg(test)]
#[path = "budget_tests.rs"]
mod budget_tests;
