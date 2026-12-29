// SPDX-License-Identifier: Apache-2.0

//! Plan-time typing of comparisons, as PostgreSQL types them.

mod function_call;
mod group_row;
pub mod operand_type;
pub mod resolve;

pub(crate) use function_call::{function_arg_type, type_function_call};
pub(crate) use group_row::group_row_column_types;

pub use operand_type::{
    CompareClass, OperandType, PgType, column_type, literal_type, operand_type,
};
pub(crate) use resolve::refuse_number_with_interval;
pub use resolve::{coerce_column_literal, type_comparisons};
