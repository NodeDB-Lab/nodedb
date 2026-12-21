// SPDX-License-Identifier: BUSL-1.1

//! The count-bearing result of one write task, and the fold of every task's
//! result into the ONE command tag a statement answers with.
//!
//! Carries no pgwire wire types, so every protocol renders it its own way.
//! The payload-to-outcome readers here are the one place a Data Plane
//! count payload becomes a [`DmlOutcome`]; pgwire and native both call them.

use nodedb_physical::physical_plan::PhysicalPlan;

use crate::control::planner::calvin::write_class::{
    is_derived_side_effect, is_write_plan, plan_counts_toward_statement_tag,
};
use crate::control::server::shared::sql::staging_predicates::{
    StagedTagKind, extract_ingest_rejections, extract_kv_conflict_op, rejected_lines_notice,
    require_affected_count,
};

use super::PlanKind;

/// The verb of a request whose statements report different verbs.
pub const MIXED_VERB: &str = "MIXED";

/// The count-bearing result of one write task, before any protocol renders it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DmlOutcome {
    /// The command verb, exactly as the tag names it (`INSERT`, `UPDATE`, ...).
    pub verb: &'static str,
    /// Rows this task affected.
    pub affected: u64,
}

impl DmlOutcome {
    /// Whether this outcome reports a row count. See [`Self::verb_carries_count`].
    pub fn carries_count(&self) -> bool {
        Self::verb_carries_count(self.verb)
    }

    /// Whether `verb` reports a row count. A SQL `TRUNCATE` never does:
    /// Postgres tags it bare, and native leaves `rows_affected` unset. Every
    /// other verb carries `affected`. Both protocols read this one rule.
    pub fn verb_carries_count(verb: &str) -> bool {
        verb != "TRUNCATE"
    }
}

/// Two tasks of one statement reported verbs that cannot share one tag.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DmlFoldError {
    #[error("one statement reported two command verbs: {first} then {second}")]
    VerbMismatch {
        first: &'static str,
        second: &'static str,
    },
}

/// The one command tag a statement answers with, folded over its tasks.
///
/// Fold rules:
/// - Same verb: `affected` sums.
/// - `INSERT` mixed with `UPDATE`: verb `INSERT`, `affected` sums. This is a
///   multi-row `INSERT ... ON CONFLICT DO UPDATE` whose rows resolved
///   differently (`PlanKind::DmlResultByOp`); Postgres tags it `INSERT 0 n`.
/// - Any other verb mix in a request ([`Self::for_request`]): verb
///   [`MIXED_VERB`], `affected` sums the verbs that carry a count.
/// - Any other verb mix in one statement ([`Self::for_plans`]):
///   [`DmlFoldError::VerbMismatch`]. Never a silent pick.
/// - An opaque task (`PlanKind::Execution`) adds nothing when a DML outcome
///   is folded before or after it. Only-opaque folds render as `OK`.
/// - A task whose [`TaskTagRole`] is `Opaque` folds as an opaque task, whatever
///   outcome it reports. A derived write beside the user's own has that role:
///   a materialized-sum balance move or an implicit graph edge write. Its
///   count describes a row the statement never named.
///
/// The tag is built over the statement's full plan set
/// ([`Self::for_plans`]), because one task alone cannot tell a derived write
/// beside the user's own from a statement that is only that write.
#[derive(Debug)]
pub struct StatementTag {
    dml: Option<DmlOutcome>,
    opaque: bool,
    /// Whether the statement carries the user's own write. When it does, a
    /// derived write folds as opaque.
    has_user_write: bool,
    /// Whether any plan in the statement returns rows via `RETURNING`.
    /// When true, derived/opaque tasks never surface a trailing `OK` tag.
    has_returning: bool,
    /// Whether the tasks can come from several statements, whose verbs differ.
    several_statements: bool,
}

/// Whether one task's outcome answers the statement. Read from
/// [`StatementTag::role_of`] for the task's plan.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskTagRole {
    /// The statement's own write: its verb and count fold into the tag.
    Counts,
    /// A task whose outcome adds no verb and no count: a derived write beside
    /// the user's own, or a task whose rows answer in place of a count.
    Opaque,
}

/// What a statement's fold produced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldedTag {
    Dml(DmlOutcome),
    /// Only opaque tasks were folded. Renders as the `OK` tag.
    Opaque,
}

impl StatementTag {
    /// An empty tag for the statement that planned `plans`: every task the
    /// statement dispatches, stages or buffers.
    pub fn for_plans<'a>(plans: impl IntoIterator<Item = &'a PhysicalPlan>) -> Self {
        let mut has_user_write = false;
        let mut has_returning = false;
        for plan in plans {
            if is_write_plan(plan) && !is_derived_side_effect(plan) {
                has_user_write = true;
            }
            if matches!(super::describe_plan(plan), PlanKind::ReturningRows) {
                has_returning = true;
            }
        }
        Self {
            dml: None,
            opaque: false,
            has_user_write,
            has_returning,
            several_statements: false,
        }
    }

    /// An empty tag for a request that can hold several statements: HTTP,
    /// WebSocket RPC, NDJSON and native SQL plan its text as one task set. Its
    /// verbs can differ, and the tag answers [`MIXED_VERB`] with the summed
    /// count.
    pub fn for_request<'a>(plans: impl IntoIterator<Item = &'a PhysicalPlan>) -> Self {
        Self {
            several_statements: true,
            ..Self::for_plans(plans)
        }
    }

    /// The role of the task that runs `plan` in this statement.
    pub fn role_of(&self, plan: &PhysicalPlan) -> TaskTagRole {
        if plan_counts_toward_statement_tag(plan, self.has_user_write) {
            TaskTagRole::Counts
        } else {
            TaskTagRole::Opaque
        }
    }

    /// Fold one task's count-bearing outcome into the statement's tag. A task
    /// whose role is [`TaskTagRole::Opaque`] folds as opaque.
    pub fn fold(&mut self, role: TaskTagRole, outcome: DmlOutcome) -> Result<(), DmlFoldError> {
        if role == TaskTagRole::Opaque {
            self.fold_opaque();
            return Ok(());
        }
        let Some(current) = self.dml else {
            self.dml = Some(outcome);
            return Ok(());
        };
        self.dml = Some(match merged_verb(current.verb, outcome.verb) {
            Some(verb) => DmlOutcome {
                verb,
                affected: current.affected.saturating_add(outcome.affected),
            },
            None if self.several_statements => DmlOutcome {
                verb: MIXED_VERB,
                affected: counted(current).saturating_add(counted(outcome)),
            },
            None => {
                return Err(DmlFoldError::VerbMismatch {
                    first: current.verb,
                    second: outcome.verb,
                });
            }
        });
        Ok(())
    }

    /// Fold one opaque task: no count, no verb.
    pub fn fold_opaque(&mut self) {
        self.opaque = true;
    }

    /// The statement's tag. `None` when nothing was folded or when a
    /// `RETURNING` statement produced only opaque/derived side effects.
    pub fn finish(self) -> Option<FoldedTag> {
        match (self.dml, self.opaque) {
            (Some(outcome), _) => Some(FoldedTag::Dml(outcome)),
            (None, true) if self.has_returning => None,
            (None, true) => Some(FoldedTag::Opaque),
            (None, false) => None,
        }
    }
}

/// The outcome a write an INSTEAD OF trigger body replaced contributes: the
/// statement ran and changed nothing. A count-bearing plan keeps its verb with
/// a zero count, so the fold stays on one verb. `None` for a plan whose
/// outcome folds as opaque.
pub(crate) fn replaced_write_outcome(plan_kind: super::PlanKind) -> Option<DmlOutcome> {
    use super::PlanKind;
    match plan_kind {
        PlanKind::DmlResult(verb) => Some(DmlOutcome { verb, affected: 0 }),
        // The verb is resolved at apply time and no apply happened. The
        // statement is an `INSERT ... ON CONFLICT DO UPDATE`, so it reports
        // as `INSERT`.
        PlanKind::DmlResultByOp => Some(DmlOutcome {
            verb: "INSERT",
            affected: 0,
        }),
        PlanKind::Execution
        | PlanKind::ArraySlice
        | PlanKind::GraphRag
        | PlanKind::ReturningRows
        | PlanKind::SingleDocument
        | PlanKind::MultiRow => None,
    }
}

/// The count-bearing outcome of a staged write, from the neutral
/// [`StagedTagKind`] the staging gate decided. Verb mapping: `INSERT` /
/// `UPDATE` / `DELETE` by kind, and for a KV `InsertOnConflictUpdate` the
/// verb the stage handler resolved to.
pub(crate) fn staged_dml_outcome(kind: StagedTagKind, affected: usize) -> DmlOutcome {
    let verb = match kind {
        StagedTagKind::Insert => "INSERT",
        StagedTagKind::Update => "UPDATE",
        StagedTagKind::Delete => "DELETE",
        StagedTagKind::KvUpsert { updated: true } => "UPDATE",
        StagedTagKind::KvUpsert { updated: false } => "INSERT",
        // Matches the autocommit `DocumentOp::Upsert` / `KvOp::Put` tag
        // exactly: always the literal `UPSERT` command, regardless of
        // insert-vs-update outcome (see `describe_plan`'s `DmlResult("UPSERT")`
        // arms).
        StagedTagKind::Upsert => "UPSERT",
        // Statement-time in-transaction MERGE: the Postgres command tag for a
        // MERGE is `MERGE <total-rows-affected>` across all arms.
        StagedTagKind::Merge => "MERGE",
        // Statement-time in-transaction `UPDATE ... FROM`: an UPDATE reports the
        // Postgres `UPDATE <n>` command tag over the matched target rows.
        StagedTagKind::UpdateFromJoin => "UPDATE",
        // KV `Incr` / `IncrFloat` / `Cas` / `GetSet` never reach a tag: their
        // sole SQL surface (`SELECT KV_INCR(..)` and friends, in
        // `ddl/neutral/kv_atomic/`) reads `StagedWriteOutcome::payload`
        // directly, and both dispatch loops fold `RawPayload` as opaque. This
        // arm exists only so the match stays exhaustive against a further
        // `PhysicalPlan::Kv` caller; it names the tag a function-call
        // `SELECT` renders.
        StagedTagKind::RawPayload => "SELECT",
        // Staged `TRUNCATE`: `carries_count` is false for this verb, so the
        // wire answer is the bare `TRUNCATE` autocommit answers with.
        StagedTagKind::Truncate => "TRUNCATE",
    };
    DmlOutcome {
        verb,
        affected: affected as u64,
    }
}

/// The count-bearing outcome a `DmlResult(verb)` payload reports.
///
/// The count comes from the write, always. There is no "point operations
/// affected exactly 1 row" shortcut: a point delete or a conflicting
/// `ON CONFLICT DO NOTHING` insert is the same plan whether it touched a row
/// or not, so assuming 1 here reported rows that were never there.
///
/// A timeseries ingest answer that rejected lines raises a statement notice
/// with the collection and the count: pgwire sends it as a
/// `NoticeResponse`, and the native protocol adds it to `warnings`.
pub(crate) fn dml_outcome_from_payload(
    payload: &[u8],
    verb: &'static str,
) -> crate::Result<DmlOutcome> {
    // A verb that reports no count reads none. A staged TRUNCATE, in a
    // session transaction or a Calvin transaction, stages no count, and
    // both protocols answer it bare.
    if !DmlOutcome::verb_carries_count(verb) {
        return Ok(DmlOutcome { verb, affected: 0 });
    }
    let affected = require_affected_count(payload).map_err(|e| crate::Error::Internal {
        detail: format!("{verb} response is missing its affected count: {e}"),
    })?;
    if let Some((collection, rejected)) = extract_ingest_rejections(payload) {
        crate::control::server::shared::session::statement_notice::raise(rejected_lines_notice(
            &collection,
            rejected,
        ));
    }
    Ok(DmlOutcome { verb, affected })
}

/// The count-bearing outcome a `DmlResultByOp` payload reports.
///
/// The handler decides insert-vs-update at apply time and reports it as
/// `op`. A missing or unknown verb is a handler bug, never a default tag.
pub(crate) fn dml_outcome_by_op(payload: &[u8]) -> crate::Result<DmlOutcome> {
    let affected = require_affected_count(payload).map_err(|e| crate::Error::Internal {
        detail: format!("DmlResultByOp response is missing its affected count: {e}"),
    })?;
    let verb = match extract_kv_conflict_op(payload).as_deref() {
        Some("insert") => "INSERT",
        Some("update") => "UPDATE",
        other => {
            return Err(crate::Error::Internal {
                detail: format!(
                    "DmlResultByOp response carries no usable `op` verb \
                     (got {other:?}); the handler must report `insert` or `update`"
                ),
            });
        }
    };
    Ok(DmlOutcome { verb, affected })
}

/// The count-bearing outcome of a passthrough payload: `Some` for the
/// count-bearing kinds, `None` for an opaque `Execution`, an error for a
/// row-shaped kind (those never reach a tag).
pub(crate) fn payload_to_dml_outcome(
    payload: &[u8],
    kind: PlanKind,
) -> crate::Result<Option<DmlOutcome>> {
    match kind {
        PlanKind::Execution => Ok(None),
        PlanKind::DmlResult(verb) => dml_outcome_from_payload(payload, verb).map(Some),
        PlanKind::DmlResultByOp => dml_outcome_by_op(payload).map(Some),
        PlanKind::ArraySlice
        | PlanKind::GraphRag
        | PlanKind::ReturningRows
        | PlanKind::SingleDocument
        | PlanKind::MultiRow => Err(crate::Error::Internal {
            detail: format!("payload_to_dml_outcome cannot handle plan kind {kind:?}"),
        }),
    }
}

/// The count an outcome adds to a tag of several verbs.
fn counted(outcome: DmlOutcome) -> u64 {
    if outcome.carries_count() {
        outcome.affected
    } else {
        0
    }
}

/// Whether `plan`'s count is read from its write's reply. Each such plan of a
/// Calvin transaction adds its own count to the one reply the transaction
/// answers, and the fold reads that total once.
pub fn plan_count_reads_reply(plan: &PhysicalPlan) -> bool {
    match super::describe_plan(plan) {
        PlanKind::DmlResult(verb) => DmlOutcome::verb_carries_count(verb),
        PlanKind::DmlResultByOp => true,
        PlanKind::Execution
        | PlanKind::ArraySlice
        | PlanKind::GraphRag
        | PlanKind::ReturningRows
        | PlanKind::SingleDocument
        | PlanKind::MultiRow => false,
    }
}

/// The verb two folded outcomes share, `None` when they cannot share one.
fn merged_verb(first: &'static str, second: &'static str) -> Option<&'static str> {
    if first == second {
        return Some(first);
    }
    match (first, second) {
        ("INSERT", "UPDATE") | ("UPDATE", "INSERT") => Some("INSERT"),
        _ => None,
    }
}

#[cfg(test)]
#[path = "dml_outcome_tests.rs"]
mod tests;
