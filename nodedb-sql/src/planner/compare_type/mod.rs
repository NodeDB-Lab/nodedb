// SPDX-License-Identifier: Apache-2.0

//! Plan-time typing of comparisons, as PostgreSQL types them.

pub mod operand_type;
pub mod resolve;

pub use operand_type::{
    CompareClass, OperandType, PgType, column_type, literal_type, operand_type,
};
pub use resolve::{coerce_column_literal, type_comparisons};
