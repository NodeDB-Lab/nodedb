// SPDX-License-Identifier: Apache-2.0

//! Which kinds a set of values holds, so a `NOT IN` knows whether a probe
//! value meets an incomparable set value without a pairwise scan.

use nodedb_types::Value;
use nodedb_types::value::compare_kind::{CompareKind, TextReadings, TypedKind};

/// The kinds of the non-NULL values of one key column.
#[derive(Debug, Clone, Default)]
pub struct ColumnKinds {
    typed: [u64; 7],
    text: u64,
    /// Strings with each reading: number, instant, UUID.
    text_reading: [u64; 3],
    arrays: u64,
    cells: u64,
    unordered: u64,
}

/// The position of a readable kind in [`ColumnKinds::text_reading`].
fn reading_slot(kind: TypedKind) -> Option<usize> {
    match kind {
        TypedKind::Number => Some(0),
        TypedKind::Instant => Some(1),
        TypedKind::Uuid => Some(2),
        TypedKind::Bool | TypedKind::Bytes | TypedKind::Ulid | TypedKind::Duration => None,
    }
}

impl ColumnKinds {
    /// Count one value. NULL counts nowhere.
    pub fn add(&mut self, value: &Value) {
        match CompareKind::of(value) {
            None => {}
            Some(CompareKind::Typed(kind)) => self.typed[kind.index()] += 1,
            Some(CompareKind::Text(readings)) => {
                self.text += 1;
                for kind in [TypedKind::Number, TypedKind::Instant, TypedKind::Uuid] {
                    if let (true, Some(slot)) = (readings.reads(kind), reading_slot(kind)) {
                        self.text_reading[slot] += 1;
                    }
                }
            }
            Some(CompareKind::Array) => self.arrays += 1,
            Some(CompareKind::Cell) => self.cells += 1,
            Some(CompareKind::Unordered) => self.unordered += 1,
        }
    }

    /// Whether some counted value can be incomparable with `probe` under
    /// `sql_order`. An array against an array, or a cell against a cell,
    /// compares element by element, so either counts as possibly
    /// incomparable. `false` for a NULL probe: NULL is decided apart.
    pub fn may_be_incomparable(&self, probe: &Value) -> bool {
        let Some(kind) = CompareKind::of(probe) else {
            return false;
        };
        let typed_total: u64 = self.typed.iter().sum();
        let others = self.arrays + self.cells + self.unordered;
        match kind {
            CompareKind::Text(readings) => {
                others > 0
                    || TypedKind::ALL
                        .iter()
                        .any(|&typed| self.unreadable(readings, typed))
            }
            CompareKind::Typed(own) => {
                let same = self.typed[own.index()];
                let readable_text = reading_slot(own).map_or(0, |slot| self.text_reading[slot]);
                others > 0 || typed_total > same || self.text > readable_text
            }
            // An array or a cell compares with nothing of another kind, and
            // with its own kind element by element. Every other value
            // compares with nothing. So any counted value can be
            // incomparable with it.
            CompareKind::Array | CompareKind::Cell | CompareKind::Unordered => {
                typed_total + self.text + others > 0
            }
        }
    }

    /// Whether the column holds a typed value of `kind` that text with
    /// `readings` does not read as.
    fn unreadable(&self, readings: TextReadings, kind: TypedKind) -> bool {
        self.typed[kind.index()] > 0 && !readings.reads(kind)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn kinds(values: &[Value]) -> ColumnKinds {
        let mut kinds = ColumnKinds::default();
        for value in values {
            kinds.add(value);
        }
        kinds
    }

    #[test]
    fn a_set_of_numbers_and_numeric_text_compares_with_a_number() {
        let set = kinds(&[Value::Integer(1), Value::String("2".into()), Value::Null]);
        assert!(!set.may_be_incomparable(&Value::Integer(5)));
        assert!(!set.may_be_incomparable(&Value::String("5".into())));
        assert!(set.may_be_incomparable(&Value::String("abc".into())));
        assert!(!set.may_be_incomparable(&Value::Null));
    }

    #[test]
    fn a_bool_in_the_set_is_incomparable_with_a_number() {
        let set = kinds(&[Value::Bool(true)]);
        assert!(set.may_be_incomparable(&Value::Integer(5)));
        assert!(!set.may_be_incomparable(&Value::Bool(false)));
        let text = kinds(&[Value::String("abc".into())]);
        assert!(text.may_be_incomparable(&Value::Integer(5)));
        assert!(!text.may_be_incomparable(&Value::String("x".into())));
    }
}
