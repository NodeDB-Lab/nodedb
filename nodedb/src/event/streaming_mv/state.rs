// SPDX-License-Identifier: BUSL-1.1

//! Per-MV, per-group-key partial aggregate state.
//!
//! Supports incremental updates: each incoming event updates only the
//! affected group key's state. O(1) per event, not O(N) rescan.
//!
//! The state follows the ad-hoc aggregate rule, so a view row equals the
//! same `SELECT ... GROUP BY` over the source rows:
//!
//! - COUNT counts events.
//! - SUM / AVG take numeric inputs into an [`ExactSum`]: an integer adds
//!   exactly, a float adds Kahan-compensated. SUM is an `Integer`, a
//!   `Decimal` past `i64`, or a `Float` when any input was a float. AVG is
//!   [`ExactSum::avg_value`]: a `Float` over float input, else a `Decimal`
//!   at PostgreSQL's division scale.
//! - MIN / MAX keep the original non-null input, compared exactly by
//!   [`value_replaces`].
//! - An aggregate with no input is NULL, except COUNT, which is `0`.
//!
//! State is stored in-memory (HashMap) and persisted to redb periodically.

use std::collections::HashMap;
use std::sync::RwLock;

use nodedb_query::window::extremum::value_replaces;
use nodedb_query::{EvalError, ExactSum};
use nodedb_types::Value;

use super::types::{AggDef, AggFunction};

/// A row of aggregate results: (aggregate_name, value).
pub type AggRow = Vec<(String, Value)>;

/// MV result row: (group_key, aggregate_values, finalized).
pub type MvResultRow = (String, AggRow, bool);

/// One event's input to one aggregate.
#[derive(Debug, Clone, PartialEq)]
pub enum AggInput {
    /// The event itself, for COUNT.
    Event,
    /// The aggregate's non-null source value.
    Value(Value),
    /// The event carries no value for the aggregate.
    Absent,
}

/// Partial aggregate state for one group key.
#[derive(Debug, Clone, Default, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub struct GroupState {
    /// Inputs taken: events for COUNT, values for every other function.
    pub count: u64,
    /// Exact SUM / AVG state.
    pub sum: ExactSum,
    /// Smallest input, as received.
    pub min: Option<Value>,
    /// Largest input, as received.
    pub max: Option<Value>,
    /// Whether this bucket is finalized (all partitions have advanced past it).
    /// Once finalized, no more events will arrive for this group key.
    pub finalized: bool,
    /// Latest event_time (wall-clock ms) seen for this group key.
    /// Used to map LSN watermarks to wall-clock time for time-bucket finalization.
    pub latest_event_time: u64,
}

impl GroupState {
    /// Take one input for `func`. Returns whether the input counted: SUM /
    /// AVG take only a numeric value, MIN / MAX any value, COUNT the event.
    pub fn update(&mut self, func: AggFunction, input: &AggInput) -> bool {
        let taken = match (func, input) {
            (AggFunction::Count, AggInput::Event | AggInput::Value(_)) => true,
            (AggFunction::Count, AggInput::Absent) => false,
            (AggFunction::Sum | AggFunction::Avg, AggInput::Value(v)) => self.sum.add_value(v),
            (AggFunction::Min, AggInput::Value(v)) => {
                if value_replaces(v, self.min.as_ref(), false) {
                    self.min = Some(v.clone());
                }
                true
            }
            (AggFunction::Max, AggInput::Value(v)) => {
                if value_replaces(v, self.max.as_ref(), true) {
                    self.max = Some(v.clone());
                }
                true
            }
            _ => false,
        };
        if taken {
            self.count += 1;
        }
        taken
    }

    /// Update the latest event time for this group key.
    pub fn update_event_time(&mut self, event_time_ms: u64) {
        if event_time_ms > self.latest_event_time {
            self.latest_event_time = event_time_ms;
        }
    }

    /// Compute a specific aggregate from this state.
    pub fn compute(&self, func: AggFunction) -> Result<Value, EvalError> {
        match func {
            AggFunction::Count => i64::try_from(self.count)
                .map(Value::Integer)
                .map_err(|_| EvalError::NumericOverflow { function: "count" }),
            AggFunction::Sum => self.sum.sum(),
            AggFunction::Avg => self.sum.avg_value(),
            AggFunction::Min => Ok(self.min.clone().unwrap_or(Value::Null)),
            AggFunction::Max => Ok(self.max.clone().unwrap_or(Value::Null)),
        }
    }
}

/// In-memory aggregate state for one streaming MV.
///
/// Maps group_key (concatenated GROUP BY values) → per-aggregate-column state.
pub struct MvState {
    /// MV name.
    pub name: String,
    /// GROUP BY column names.
    pub group_by_columns: Vec<String>,
    /// Aggregate definitions.
    pub aggregates: Vec<AggDef>,
    /// Compiled WHERE filter evaluated against incoming events.
    filter: Option<nodedb_query::SqlExpr>,
    /// group_key → { agg_index → GroupState }.
    groups: RwLock<HashMap<String, Vec<GroupState>>>,
}

impl MvState {
    pub fn new(name: String, group_by_columns: Vec<String>, aggregates: Vec<AggDef>) -> Self {
        Self {
            name,
            group_by_columns,
            aggregates,
            filter: None,
            groups: RwLock::new(HashMap::new()),
        }
    }

    /// Attach the `WHERE` filter compiled from `filter_expr`.
    pub fn with_filter(mut self, filter_expr: Option<&str>) -> crate::Result<Self> {
        self.filter = filter_expr
            .map(nodedb_sql::compile_streaming_mv_filter)
            .transpose()
            .map_err(|e| crate::Error::PlanError {
                detail: format!("invalid streaming MV WHERE predicate: {e}"),
            })?;
        Ok(self)
    }

    /// Set a filter no event passes.
    pub(crate) fn admitting_no_event(mut self) -> Self {
        self.filter = Some(nodedb_query::SqlExpr::Literal(Value::Bool(false)));
        self
    }

    /// Compiled `WHERE` filter expression, if any.
    pub(crate) fn filter(&self) -> Option<&nodedb_query::SqlExpr> {
        self.filter.as_ref()
    }

    /// Update the MV state with a new event.
    ///
    /// `group_key` is the concatenated GROUP BY values (e.g., "INSERT" or "orders:INSERT").
    /// `inputs` is one input per aggregate definition.
    /// `event_time_ms` is the wall-clock timestamp of the event.
    pub fn update_with_time(&self, group_key: &str, inputs: &[AggInput], event_time_ms: u64) {
        let mut groups = self.groups.write().unwrap_or_else(|p| p.into_inner());
        let states = groups
            .entry(group_key.to_string())
            .or_insert_with(|| vec![GroupState::default(); self.aggregates.len()]);

        for ((state, agg), input) in states.iter_mut().zip(&self.aggregates).zip(inputs) {
            if state.update(agg.function, input) {
                state.update_event_time(event_time_ms);
            }
        }
    }

    /// The aggregate values of one group's states, in definition order.
    fn row(&self, states: &[GroupState]) -> Result<AggRow, EvalError> {
        self.aggregates
            .iter()
            .enumerate()
            .map(|(i, agg)| {
                let val = match states.get(i) {
                    Some(state) => state.compute(agg.function)?,
                    None => GroupState::default().compute(agg.function)?,
                };
                Ok((agg.output_name.clone(), val))
            })
            .collect()
    }

    /// Read the current aggregate results, sorted by group key.
    ///
    /// Fails with [`EvalError::NumericOverflow`] when a SUM or AVG total left
    /// the exact range.
    pub fn read_results(&self) -> Result<Vec<(String, AggRow)>, EvalError> {
        let groups = self.groups.read().unwrap_or_else(|p| p.into_inner());
        let mut results = groups
            .iter()
            .map(|(key, states)| Ok((key.clone(), self.row(states)?)))
            .collect::<Result<Vec<_>, EvalError>>()?;
        results.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(results)
    }

    /// Finalize time buckets whose latest event_time is below the watermark time.
    ///
    /// `watermark_time_ms` is the wall-clock time corresponding to the global
    /// watermark LSN. All partitions have advanced past this point, so no more
    /// events will arrive for time buckets ending before this time.
    ///
    /// Returns the number of newly finalized groups.
    pub fn finalize_buckets(&self, watermark_time_ms: u64) -> u32 {
        let mut groups = self.groups.write().unwrap_or_else(|p| p.into_inner());
        let mut finalized_count = 0u32;

        for states in groups.values_mut() {
            for state in states.iter_mut() {
                if !state.finalized
                    && state.latest_event_time > 0
                    && state.latest_event_time < watermark_time_ms
                {
                    state.finalized = true;
                    finalized_count += 1;
                }
            }
        }

        finalized_count
    }

    /// Read results with finalization status, sorted by group key.
    ///
    /// Fails like [`Self::read_results`].
    pub fn read_results_with_status(&self) -> Result<Vec<MvResultRow>, EvalError> {
        let groups = self.groups.read().unwrap_or_else(|p| p.into_inner());
        let mut results = groups
            .iter()
            .map(|(key, states)| {
                let finalized = states.iter().all(|s| s.finalized);
                Ok((key.clone(), self.row(states)?, finalized))
            })
            .collect::<Result<Vec<_>, EvalError>>()?;
        results.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(results)
    }

    /// Number of distinct group keys.
    pub fn group_count(&self) -> usize {
        let groups = self.groups.read().unwrap_or_else(|p| p.into_inner());
        groups.len()
    }

    /// Serialize all group states for persistence.
    pub fn snapshot(&self) -> Vec<(String, Vec<GroupState>)> {
        let groups = self.groups.read().unwrap_or_else(|p| p.into_inner());
        groups.iter().map(|(k, v)| (k.clone(), v.clone())).collect()
    }

    /// Restore group states from a persisted snapshot.
    pub fn restore(&self, snapshot: Vec<(String, Vec<GroupState>)>) {
        let mut groups = self.groups.write().unwrap_or_else(|p| p.into_inner());
        groups.clear();
        for (key, states) in snapshot {
            groups.insert(key, states);
        }
    }

    /// Estimated memory usage in bytes.
    pub fn estimated_memory(&self) -> usize {
        let groups = self.groups.read().unwrap_or_else(|p| p.into_inner());
        groups
            .iter()
            .map(|(k, v)| k.len() + v.len() * std::mem::size_of::<GroupState>())
            .sum::<usize>()
            + std::mem::size_of::<Self>()
    }
}

#[cfg(test)]
#[path = "state_tests.rs"]
mod tests;
