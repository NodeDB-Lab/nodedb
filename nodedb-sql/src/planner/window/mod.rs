// SPDX-License-Identifier: Apache-2.0

//! Window function planning: `WINDOW`-clause resolution, frame conversion,
//! extraction of `<func>() OVER (...)` specs from a SELECT projection, and
//! window calls inside a SELECT-list expression.

mod extract;
mod frame;
mod named;
mod nested;

pub use extract::extract_window_functions;
pub use nested::is_window_value_key;
pub(crate) use nested::{convert_windowed_projection, holds_window_call};
