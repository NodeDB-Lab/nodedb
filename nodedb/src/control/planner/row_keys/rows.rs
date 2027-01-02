// SPDX-License-Identifier: BUSL-1.1

//! The second half of the probe: the keys a plan states against the keys its
//! gathered rows hold.
//!
//! [`probe_plan`](super::probe_plan) trusts the statement of each input. A
//! wrong statement hides a wrong read, and the rows alone can show it.

use std::collections::BTreeSet;

use nodedb_physical::physical_plan::{PhysicalPlan, QueryOp};
use nodedb_types::object_msgpack::ObjectView;

use super::emitted::{RowKeys, emitted};
use super::probe::ProbeMode;
use crate::control::planner::computed_row_key::computed_display_name;
use crate::control::server::payload_merge::payload_rows;

/// The keys that a plan states for its rows, kept until the rows are there.
pub(crate) struct StatedKeys {
    keys: RowKeys,
    mode: ProbeMode,
}

impl StatedKeys {
    /// The statement of `plan`. `None` when the probe is off, when a row can
    /// hold a key that no list names, or when `plan` is a join. A join leaves
    /// out a column with no value, so its rows prove nothing.
    ///
    /// The mode is the one of the process, `NODEDB_ROW_KEY_PROBE`: no session
    /// reaches the gather of a nested relation.
    pub(crate) fn of(plan: &PhysicalPlan) -> Option<Self> {
        let mode = ProbeMode::of_process();
        if mode == ProbeMode::Off || is_join(plan) {
            return None;
        }
        let keys = emitted(plan);
        keys.listed.is_some().then_some(Self { keys, mode })
    }

    /// Compare the statement with `rows`, one msgpack array of row maps.
    ///
    /// One row that holds a key is enough, because a stored row can leave out
    /// a field that is NULL. No row at all proves nothing.
    pub(crate) fn check(&self, rows: &[u8]) -> crate::Result<()> {
        let mut held = BTreeSet::new();
        for row in payload_rows(rows)? {
            let view = ObjectView::new(&row).map_err(codec)?;
            for field in view.fields() {
                held.insert(field.map_err(codec)?.0.to_owned());
            }
        }
        self.compare(&held)
    }

    fn compare(&self, held: &BTreeSet<String>) -> crate::Result<()> {
        if held.is_empty() {
            return Ok(());
        }
        let missing: Vec<_> = self
            .keys
            .listed
            .iter()
            .flatten()
            .filter(|key| !held.contains(key.as_str()))
            .map(|key| computed_display_name(key))
            .collect();
        if missing.is_empty() {
            return Ok(());
        }
        let held: Vec<_> = held.iter().map(|key| computed_display_name(key)).collect();
        tracing::error!(
            ?missing,
            ?held,
            "row key probe: no row holds a column that its plan states"
        );
        if self.mode != ProbeMode::Refuse {
            return Ok(());
        }
        Err(crate::Error::Internal {
            detail: format!(
                "row key probe: no row holds the columns {missing:?}, which the plan states. \
                 Held: {held:?}. Report this statement, or start the server with \
                 NODEDB_ROW_KEY_PROBE=off"
            ),
        })
    }
}

/// Whether the rows of `plan` are those of a join. A tail with no list passes
/// the rows of its input on.
fn is_join(plan: &PhysicalPlan) -> bool {
    let PhysicalPlan::Query(op) = plan else {
        return false;
    };
    match op {
        QueryOp::Exchange(exchange) => is_join(&exchange.child),
        QueryOp::UnbudgetedScan(inner) => is_join(inner),
        QueryOp::PostProcess {
            input, projection, ..
        } if projection.is_empty() => is_join(input),
        QueryOp::HashJoin { .. } | QueryOp::LateralTopK { .. } | QueryOp::LateralLoop { .. } => {
            true
        }
        _ => false,
    }
}

fn codec(error: impl std::fmt::Display) -> crate::Error {
    crate::Error::Codec {
        detail: format!("row key probe: {error}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stated(keys: &[&str], mode: ProbeMode) -> StatedKeys {
        StatedKeys {
            keys: RowKeys {
                listed: Some(keys.iter().map(|key| key.to_string()).collect()),
                bare_names: false,
            },
            mode,
        }
    }

    fn held(keys: &[&str]) -> BTreeSet<String> {
        keys.iter().map(|key| key.to_string()).collect()
    }

    #[test]
    fn a_stated_key_that_no_row_holds_is_refused() {
        let error = stated(&["id", "m"], ProbeMode::Refuse)
            .compare(&held(&["id", "n"]))
            .expect_err("m is in no row");
        assert!(error.to_string().contains("\"m\""), "{error}");
    }

    #[test]
    fn the_log_mode_lets_the_statement_run() {
        let stated = stated(&["id", "m"], ProbeMode::Log);
        assert!(stated.compare(&held(&["id"])).is_ok());
    }

    #[test]
    fn rows_that_hold_every_key_pass_and_no_row_proves_nothing() {
        let stated = stated(&["id"], ProbeMode::Refuse);
        assert!(stated.compare(&held(&["id", "more"])).is_ok());
        assert!(stated.compare(&held(&[])).is_ok());
    }
}
