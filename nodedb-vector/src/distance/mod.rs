// SPDX-License-Identifier: Apache-2.0

//! Distance metrics for vector similarity search.

mod compute;
pub mod dispatch;
pub mod scalar;
pub mod simd;
pub(crate) mod typed_scalar;

pub use compute::{batch_distances, distance};
pub use scalar::*;

/// Finalizes `1.0 - (dot / denom)` for cosine distance kernels.
///
/// Non-finite intermediates return `f32::INFINITY` so non-finite vectors rank
/// strictly last instead of collapsing `NaN.max(0.0)` to `0.0`.
#[inline]
pub(crate) fn finalize_cosine_distance(dot: f32, denom: f32) -> f32 {
    if !dot.is_finite() || !denom.is_finite() {
        return f32::INFINITY;
    }
    if denom < f32::EPSILON {
        return 1.0;
    }
    let d = 1.0 - (dot / denom);
    if !d.is_finite() {
        f32::INFINITY
    } else if d < 0.0 {
        0.0
    } else {
        d
    }
}
