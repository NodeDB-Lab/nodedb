// SPDX-License-Identifier: BUSL-1.1

use nodedb_types::{Surrogate, SurrogateBitmap};

/// Whether a row's `surrogate` is a member of `prefilter`. A row with no
/// surrogate is never a member.
pub(super) fn prefilter_admits(prefilter: &SurrogateBitmap, surrogate: Option<u32>) -> bool {
    surrogate.is_some_and(|s| prefilter.contains(Surrogate::new(s)))
}

#[cfg(test)]
#[path = "prefilter_tests.rs"]
mod tests;
