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
mod budget_tests {
    use super::over_budget_refusal;

    #[test]
    fn a_budget_refusal_cancels_the_record() {
        assert!(
            crate::control::server::dispatch_utils::write_definitely_not_applied(
                &over_budget_refusal()
            )
        );
    }
}
