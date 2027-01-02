// SPDX-License-Identifier: BUSL-1.1

//! The keys of the rows a physical plan emits, and a probe that compares them
//! with the names the plan reads.
//!
//! A row is a map from key to value. A join writes `qualifier.column`, a tail
//! writes output names. A node that reads a key its input never writes gets
//! NULL, with no error. The probe reports such a read before the statement
//! runs, and a stated key that no gathered row holds.

mod emitted;
mod probe;
mod reads;
mod rows;
mod sides;
mod split;

pub use probe::{ProbeMode, probe_answer, probe_plan};
pub(crate) use rows::StatedKeys;
pub(crate) use sides::merged_join_sides;
pub(crate) use split::{SideName, match_side_prefix, rekey_rows, side_names};

#[cfg(test)]
use emitted::RowKeys;

#[cfg(test)]
mod tests;
