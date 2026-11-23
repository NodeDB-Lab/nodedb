// SPDX-License-Identifier: Apache-2.0

//! The valid time a document write gives the version it stores.
//!
//! Every bound is milliseconds since the Unix epoch. An interval is
//! closed-open: `[from_ms, until_ms)`. `i64::MIN` / `i64::MAX` are the
//! unbounded ends.

/// The valid interval of one stored document version.
///
/// The default is all time, `[i64::MIN, i64::MAX)`. A write that names no
/// valid time stores its row with the default.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ValidTimeBounds {
    /// The first instant the version is valid.
    pub from_ms: i64,
    /// The first instant after the version's last valid instant.
    pub until_ms: i64,
}

impl ValidTimeBounds {
    /// The interval of a version valid for all time.
    pub const ALL_TIME: Self = Self {
        from_ms: i64::MIN,
        until_ms: i64::MAX,
    };

    /// The interval `[from_ms, until_ms)`. An empty interval is refused.
    pub fn new(from_ms: i64, until_ms: i64) -> Result<Self, EmptyValidTime> {
        if from_ms >= until_ms {
            return Err(EmptyValidTime { from_ms, until_ms });
        }
        Ok(Self { from_ms, until_ms })
    }

    /// The interval `[from_ms, until_ms)`, open-ended when `until_ms` is
    /// `None`. An empty interval is refused.
    pub fn from_plan(from_ms: i64, until_ms: Option<i64>) -> Result<Self, EmptyValidTime> {
        Self::new(from_ms, until_ms.unwrap_or(i64::MAX))
    }

    /// True when the interval holds the instant `at_ms`.
    pub fn holds(&self, at_ms: i64) -> bool {
        self.from_ms <= at_ms && at_ms < self.until_ms
    }
}

/// A stored `(from_ms, until_ms)` pair as an interval. The pair skips
/// `ValidTimeBounds::new`: an empty stored interval is a delete version's.
impl From<(i64, i64)> for ValidTimeBounds {
    fn from((from_ms, until_ms): (i64, i64)) -> Self {
        Self { from_ms, until_ms }
    }
}

impl Default for ValidTimeBounds {
    fn default() -> Self {
        Self::ALL_TIME
    }
}

/// The valid-time change an UPDATE or an `ON CONFLICT DO UPDATE` makes to
/// the version it replaces.
///
/// A `None` bound keeps the bound of the replaced version. The default sets
/// neither bound, so the new version keeps the replaced version's interval.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Hash,
    Default,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ValidTimeChange {
    /// The new first valid instant, or `None` to keep the replaced one.
    pub from_ms: Option<i64>,
    /// The new end of validity, or `None` to keep the replaced one.
    pub until_ms: Option<i64>,
}

impl ValidTimeChange {
    /// True when the change sets neither bound.
    pub fn is_unchanged(&self) -> bool {
        self.from_ms.is_none() && self.until_ms.is_none()
    }

    /// The change that replaces both bounds with those of `bounds`.
    pub fn replace_with(bounds: ValidTimeBounds) -> Self {
        Self {
            from_ms: Some(bounds.from_ms),
            until_ms: Some(bounds.until_ms),
        }
    }

    /// The one change that makes `self` and then `later`. A bound `later`
    /// names wins over the one `self` names.
    pub fn then(self, later: ValidTimeChange) -> ValidTimeChange {
        ValidTimeChange {
            from_ms: later.from_ms.or(self.from_ms),
            until_ms: later.until_ms.or(self.until_ms),
        }
    }

    /// The interval of the new version that replaces a version valid over
    /// `prior`. An empty result is refused.
    pub fn apply_to(&self, prior: ValidTimeBounds) -> Result<ValidTimeBounds, EmptyValidTime> {
        ValidTimeBounds::new(
            self.from_ms.unwrap_or(prior.from_ms),
            self.until_ms.unwrap_or(prior.until_ms),
        )
    }
}

/// The valid time of one upsert row: the interval the row names and the
/// change its `DO UPDATE SET` clause makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct UpsertValidTime {
    /// The interval the row names, `None` when it names none.
    pub row: Option<ValidTimeBounds>,
    /// The valid-time change of `DO UPDATE SET`.
    pub on_conflict: ValidTimeChange,
}

impl UpsertValidTime {
    /// True when a conflict runs `DO UPDATE` assignments rather than merging
    /// the inserted row. A `DO UPDATE SET` that names only valid-time
    /// columns has no field assignment and still runs as an update.
    pub fn conflict_assigns(&self, has_field_assignments: bool) -> bool {
        has_field_assignments || !self.on_conflict.is_unchanged()
    }

    /// The change an insert of an absent key makes: the row's interval, or
    /// all time when it names none.
    pub fn on_insert(&self) -> ValidTimeChange {
        ValidTimeChange::replace_with(self.row.unwrap_or_default())
    }

    /// The change a conflict makes to the stored version. An update applies
    /// the `DO UPDATE SET` change. A merge replaces the interval with the
    /// row's, or keeps the stored one when the row names none.
    pub fn on_conflict(&self, assigns: bool) -> ValidTimeChange {
        if assigns {
            return self.on_conflict;
        }
        self.row
            .map(ValidTimeChange::replace_with)
            .unwrap_or_default()
    }
}

/// A valid interval whose start is not before its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error(
    "valid time [{from_ms}, {until_ms}) is empty: _ts_valid_from must be before _ts_valid_until"
)]
pub struct EmptyValidTime {
    /// The start the write asked for.
    pub from_ms: i64,
    /// The end the write asked for.
    pub until_ms: i64,
}

/// The valid interval of row `index` of a page that carries `bounds`, one
/// per row. A page whose `bounds` does not cover the row is refused.
pub fn row_valid_time(
    bounds: &[ValidTimeBounds],
    index: usize,
) -> Result<ValidTimeBounds, ValidTimeRowMissing> {
    bounds.get(index).copied().ok_or(ValidTimeRowMissing {
        index,
        carried: bounds.len(),
    })
}

/// A page whose valid intervals do not cover one of its rows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("page row {index} has no valid time: the page carries {carried} intervals")]
pub struct ValidTimeRowMissing {
    /// The row that has no interval.
    pub index: usize,
    /// The intervals the page carries.
    pub carried: usize,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_is_all_time() {
        assert_eq!(ValidTimeBounds::default(), ValidTimeBounds::ALL_TIME);
        assert!(ValidTimeChange::default().is_unchanged());
    }

    #[test]
    fn a_partial_change_keeps_the_other_bound() {
        let prior = ValidTimeBounds::new(10, 20).expect("non-empty");
        let change = ValidTimeChange {
            from_ms: None,
            until_ms: Some(15),
        };
        assert_eq!(
            change.apply_to(prior),
            Ok(ValidTimeBounds {
                from_ms: 10,
                until_ms: 15
            })
        );
        assert_eq!(ValidTimeChange::default().apply_to(prior), Ok(prior));
    }

    #[test]
    fn an_empty_result_is_refused() {
        let prior = ValidTimeBounds::new(10, 20).expect("non-empty");
        let change = ValidTimeChange {
            from_ms: None,
            until_ms: Some(10),
        };
        assert_eq!(
            change.apply_to(prior),
            Err(EmptyValidTime {
                from_ms: 10,
                until_ms: 10
            })
        );
        assert!(ValidTimeBounds::from_plan(5, Some(5)).is_err());
        assert_eq!(
            ValidTimeBounds::from_plan(5, None),
            Ok(ValidTimeBounds {
                from_ms: 5,
                until_ms: i64::MAX
            })
        );
    }

    #[test]
    fn an_upsert_merge_keeps_the_stored_interval_unless_the_row_names_one() {
        let named = ValidTimeBounds::new(1, 2).expect("non-empty");
        let plain = UpsertValidTime::default();
        assert!(!plain.conflict_assigns(false));
        assert!(plain.on_conflict(false).is_unchanged());
        assert_eq!(
            plain.on_insert(),
            ValidTimeChange::replace_with(ValidTimeBounds::ALL_TIME)
        );
        let with_row = UpsertValidTime {
            row: Some(named),
            on_conflict: ValidTimeChange::default(),
        };
        assert_eq!(
            with_row.on_conflict(false),
            ValidTimeChange::replace_with(named)
        );
        let closing = UpsertValidTime {
            row: Some(named),
            on_conflict: ValidTimeChange {
                from_ms: None,
                until_ms: Some(9),
            },
        };
        assert!(closing.conflict_assigns(false), "a valid-time SET assigns");
        assert_eq!(closing.on_conflict(true), closing.on_conflict);
    }

    #[test]
    fn holds_is_closed_open() {
        let bounds = ValidTimeBounds::new(10, 20).expect("non-empty");
        assert!(bounds.holds(10));
        assert!(bounds.holds(19));
        assert!(!bounds.holds(20));
        assert!(!bounds.holds(9));
    }

    #[test]
    fn a_page_row_outside_its_bounds_is_refused() {
        let bounds = [ValidTimeBounds::ALL_TIME];
        assert_eq!(row_valid_time(&bounds, 0), Ok(ValidTimeBounds::ALL_TIME));
        assert!(row_valid_time(&bounds, 1).is_err());
    }
}
