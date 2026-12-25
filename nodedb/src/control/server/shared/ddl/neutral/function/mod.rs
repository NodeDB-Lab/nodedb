// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral function DDL — CREATE / DROP / ALTER / SHOW, plus WASM
//! scalar and aggregate function creation.

pub mod alter;
pub mod create;
pub mod drop;
pub mod parse;
mod replace;
pub mod show;
pub mod validate;
pub mod wasm_aggregate;
pub mod wasm_create;

pub use alter::alter_function;
pub use create::create_function;
pub use drop::drop_function;
pub(crate) use show::SHOW_FUNCTIONS_COLUMNS;
pub use show::show_functions;
pub use wasm_aggregate::create_wasm_aggregate;
pub use wasm_create::create_wasm_function;
