// SPDX-License-Identifier: BUSL-1.1

//! Protocol-neutral plan classification and shaped row-set types.

mod col_type_name;
pub mod column_spec;
pub mod dml_outcome;
pub mod plan_kind;
pub mod shaped;

pub use column_spec::ColumnSpec;
pub use dml_outcome::{
    DmlFoldError, DmlOutcome, FoldedTag, StatementTag, TaskTagRole, plan_count_reads_reply,
};
pub(crate) use dml_outcome::{
    dml_outcome_by_op, dml_outcome_from_payload, payload_to_dml_outcome, replaced_write_outcome,
    staged_dml_outcome,
};
pub use plan_kind::{
    PlanKind, describe_plan, returning_command_verb, returning_command_verb_for_plans,
};
pub use shaped::{DdlColType, ShapedRow, ShapedRows};
