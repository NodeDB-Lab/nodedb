// SPDX-License-Identifier: BUSL-1.1

//! A result column declared once.
//!
//! A handler that answers with rows names its columns here, and builds its
//! [`ShapedRows`](super::shaped::ShapedRows) from the same list. The
//! extended-protocol Describe reads that list to announce the columns before the
//! statement runs, so the announced columns and the returned ones come from one
//! place and cannot drift.

use super::shaped::DdlColType;

/// One result column: its output name and its catalog type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnSpec {
    pub name: &'static str,
    pub ty: DdlColType,
}

impl ColumnSpec {
    pub const fn new(name: &'static str, ty: DdlColType) -> Self {
        Self { name, ty }
    }

    /// The column names of `spec`, in order.
    pub fn names(spec: &[ColumnSpec]) -> Vec<String> {
        spec.iter().map(|c| c.name.to_string()).collect()
    }

    /// The column types of `spec`, parallel to [`ColumnSpec::names`].
    pub fn types(spec: &[ColumnSpec]) -> Vec<DdlColType> {
        spec.iter().map(|c| c.ty).collect()
    }
}
