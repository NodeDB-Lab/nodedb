// SPDX-License-Identifier: BUSL-1.1

//! LATERAL join execution: `LateralTopK` and `LateralLoop` handlers.

mod inner;
mod inner_computed;
mod inner_order;
mod loop_handler;
mod on_subquery;
mod outer_filter;
mod shared;
mod top_k;

pub use loop_handler::LateralLoopParams;
pub use top_k::LateralTopKParams;
