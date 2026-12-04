// SPDX-License-Identifier: BUSL-1.1

//! Pre-propose and pre-WAL memory pressure gate (Gate 1).

pub mod check;
pub mod entries;
pub mod plans;

pub(crate) use check::{check_entry_memory_pressure, check_plan_memory_pressure};
