// SPDX-License-Identifier: Apache-2.0

//! Distance metrics for vector similarity search.

mod compute;
pub mod dispatch;
mod finalize;
mod nearest;
pub mod scalar;
pub mod simd;
pub(crate) mod typed_scalar;

pub use compute::{batch_distances, distance};
pub(crate) use finalize::finalize_cosine_distance;
pub(crate) use nearest::nearest_index;
pub use scalar::*;
