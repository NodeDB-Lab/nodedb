// SPDX-License-Identifier: BUSL-1.1

//! Convention lint tests for Prometheus metric output.
//!
//! These tests parse the text output of `to_prometheus()` and assert
//! naming conventions: unit suffixes, histogram naming, ratio naming.

#[cfg(test)]
#[path = "lint_tests.rs"]
mod tests;
