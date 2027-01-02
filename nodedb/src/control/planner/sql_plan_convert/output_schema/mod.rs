// SPDX-License-Identifier: BUSL-1.1

mod alias_keys;
pub mod build;
pub mod columns;
pub mod cte_types;
pub mod join_types;
mod lateral_star;
pub mod returning;
pub mod set_op_columns;
mod star_sides;
mod star_sides_cte;

pub use build::build_output_schema;
pub use returning::build_returning_schema;
pub use set_op_columns::{
    NoCollectionCatalog, SetOpBranch, check_join_sides, check_set_op_arity, check_set_op_names,
    set_op_branch,
};
