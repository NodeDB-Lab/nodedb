// SPDX-License-Identifier: BUSL-1.1

//! The switchable probe: each name a node reads must be a key its input
//! writes, and each column of the answer a key the plan writes.

use nodedb_physical::physical_plan::PhysicalPlan;

use super::emitted::{RowKeys, emitted};
use super::reads::reads_of;
use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::planner::plan_children::children;
use crate::control::server::response_shape::schema::OutputSchema;

/// What the probe does with a read that no key answers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[repr(u8)]
pub enum ProbeMode {
    /// Compare nothing.
    #[default]
    Off = 0,
    /// Log one error line for each read, and run the statement.
    Log = 1,
    /// End the statement with an internal error.
    Refuse = 2,
}

impl ProbeMode {
    /// The mode a setting names, in any case.
    pub fn parse(value: &str) -> Option<Self> {
        match value.trim().to_ascii_lowercase().as_str() {
            "off" => Some(Self::Off),
            "log" => Some(Self::Log),
            "refuse" => Some(Self::Refuse),
            _ => None,
        }
    }

    /// The mode of a planner that no session sets: the value of
    /// `NODEDB_ROW_KEY_PROBE` at the first use, else `off`.
    pub fn of_process() -> Self {
        static MODE: std::sync::OnceLock<ProbeMode> = std::sync::OnceLock::new();
        *MODE.get_or_init(|| match std::env::var("NODEDB_ROW_KEY_PROBE") {
            Ok(value) => Self::parse(&value).unwrap_or_else(|| {
                tracing::warn!(
                    %value,
                    "NODEDB_ROW_KEY_PROBE is not off, log or refuse. The probe is off"
                );
                Self::Off
            }),
            Err(_) => Self::Off,
        })
    }

    pub fn from_u8(value: u8) -> Self {
        match value {
            1 => Self::Log,
            2 => Self::Refuse,
            _ => Self::Off,
        }
    }
}

/// Compare the names every node of `plan` reads with the keys its input
/// writes.
///
/// The report holds names and never a value.
pub fn probe_plan(plan: &PhysicalPlan, mode: ProbeMode) -> crate::Result<()> {
    if mode == ProbeMode::Off {
        return Ok(());
    }
    for reads in reads_of(plan) {
        let keys = emitted(reads.input);
        for name in reads.names.iter().filter(|name| !keys.answers(name)) {
            report(reads.node, name, &keys, mode)?;
        }
    }
    children(plan)
        .into_iter()
        .try_for_each(|child| probe_plan(child, mode))
}

/// Compare the columns of the answer with the keys `plan` writes.
///
/// The answer finds a cell by the column's key, by the part after its last
/// dot, or by its name. A column of an open star comes from the rows, and the
/// Control Plane writes a computed one.
pub fn probe_answer(
    plan: &PhysicalPlan,
    schema: &OutputSchema,
    mode: ProbeMode,
) -> crate::Result<()> {
    if mode == ProbeMode::Off {
        return Ok(());
    }
    let keys = emitted(plan);
    let from_rows = |index: &usize| {
        !schema.star.expanded && schema.star.spans.iter().any(|s| s.columns.contains(index))
    };
    for (index, column) in schema.columns.iter().enumerate() {
        let computed = schema
            .cp_computed
            .iter()
            .any(|entry| entry.alias == column.display_name || entry.alias == column.lookup_key);
        let key = column.lookup_key.as_str();
        let last = key.rsplit_once('.').map_or(key, |(_, last)| last);
        let found = [key, last, column.display_name.as_str()]
            .iter()
            .any(|name| keys.holds(name));
        if !computed && !from_rows(&index) && !found {
            report("answer", key, &keys, mode)?;
        }
    }
    Ok(())
}

/// Log a read of `name` that no key of `keys` answers, and end the statement
/// in the mode `refuse`.
fn report(node: &str, name: &str, keys: &RowKeys, mode: ProbeMode) -> crate::Result<()> {
    let shown = computed_display_name(name);
    let written: Vec<_> = keys
        .listed
        .iter()
        .flatten()
        .map(|key| computed_display_name(key))
        .collect();
    tracing::error!(
        node,
        column = %shown,
        ?written,
        bare_names = keys.bare_names,
        "row key probe: the plan reads a column that its input does not write"
    );
    if mode == ProbeMode::Refuse {
        return Err(crate::Error::Internal {
            detail: format!(
                "row key probe: the {node} reads column '{shown}', which its input does not \
                 write. Written: {written:?}. Report this statement, or run \
                 SET nodedb.row_key_probe = 'off'"
            ),
        });
    }
    Ok(())
}
