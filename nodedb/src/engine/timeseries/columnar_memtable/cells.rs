// SPDX-License-Identifier: BUSL-1.1

//! The cells of a number-like timeseries column: integer, float or time.

/// Column cells with SQL NULL.
///
/// `values` is contiguous, so a SIMD kernel reads it as one slice. A NULL cell
/// holds `T::default()` there, which means nothing: every reader asks
/// [`Self::get`], or combines [`Self::values`] with [`Self::valid`]. A stored
/// `0`, a stored 1970-01-01 and a stored NaN are values, never NULL.
///
/// `valid` is `None` while every cell is present. The first NULL creates it,
/// with one flag per cell, `false` for NULL.
#[derive(Debug, Clone, Default)]
pub struct Cells<T> {
    values: Vec<T>,
    valid: Option<Vec<bool>>,
}

impl<T: Copy + Default> Cells<T> {
    pub fn with_capacity(rows: usize) -> Self {
        Self {
            values: Vec::with_capacity(rows),
            valid: None,
        }
    }

    /// `rows` NULL cells.
    pub fn nulls(rows: usize) -> Self {
        Self {
            values: vec![T::default(); rows],
            valid: (rows > 0).then(|| vec![false; rows]),
        }
    }

    /// The cells of a value slice and its validity flags. `None` when the two
    /// differ in length.
    pub fn from_parts(values: Vec<T>, valid: Option<Vec<bool>>) -> Option<Self> {
        match valid {
            Some(valid) if valid.len() != values.len() => None,
            Some(valid) if valid.iter().all(|ok| *ok) => Some(Self::from(values)),
            valid => Some(Self { values, valid }),
        }
    }

    pub fn len(&self) -> usize {
        self.values.len()
    }

    pub fn is_empty(&self) -> bool {
        self.values.is_empty()
    }

    /// The raw values, one per row. A NULL row holds `T::default()`: use this
    /// slice for a column that never holds NULL, such as the time key, or
    /// mask it with [`Self::valid`].
    pub fn values(&self) -> &[T] {
        &self.values
    }

    /// One flag per row, `false` for NULL. `None` when no cell is NULL.
    pub fn valid(&self) -> Option<&[bool]> {
        self.valid.as_deref()
    }

    /// The cell at `row`: `None` past the end, `Some(None)` for NULL.
    pub fn get(&self, row: usize) -> Option<Option<T>> {
        let value = *self.values.get(row)?;
        let present = self
            .valid
            .as_ref()
            .is_none_or(|valid| valid.get(row).copied().unwrap_or(false));
        Some(present.then_some(value))
    }

    /// Every cell in row order, `None` for NULL.
    pub fn iter(&self) -> impl Iterator<Item = Option<T>> + '_ {
        (0..self.values.len()).map(|row| self.get(row).flatten())
    }

    pub fn push(&mut self, cell: Option<T>) {
        match (cell, &mut self.valid) {
            (Some(_), None) => {}
            (None, None) => {
                let mut valid = vec![true; self.values.len()];
                valid.push(false);
                self.valid = Some(valid);
            }
            (cell, Some(valid)) => valid.push(cell.is_some()),
        }
        self.values.push(cell.unwrap_or_default());
    }

    pub fn pop(&mut self) {
        self.values.pop();
        if let Some(valid) = &mut self.valid {
            valid.pop();
        }
    }

    pub fn truncate(&mut self, rows: usize) {
        self.values.truncate(rows);
        if let Some(valid) = &mut self.valid {
            valid.truncate(rows);
        }
    }

    /// Remove the first `rows` cells and keep the rest.
    pub fn drop_front(&mut self, rows: usize) {
        let rows = rows.min(self.values.len());
        self.values = self.values.split_off(rows);
        if let Some(valid) = &mut self.valid {
            *valid = valid.split_off(rows);
        }
    }

    /// Append every cell of `other`.
    pub fn append(&mut self, other: &Self) {
        if self.valid.is_some() || other.valid.is_some() {
            let held = self.values.len();
            let valid = self.valid.get_or_insert_with(|| vec![true; held]);
            match &other.valid {
                Some(flags) => valid.extend_from_slice(flags),
                None => valid.extend(std::iter::repeat_n(true, other.values.len())),
            }
        }
        self.values.extend_from_slice(&other.values);
    }

    /// The cells at `rows`, in that order. `None` when a row is past the end.
    pub fn pick(&self, rows: &[usize]) -> Option<Self> {
        let values = rows
            .iter()
            .map(|&row| self.values.get(row).copied())
            .collect::<Option<Vec<T>>>()?;
        let valid = match &self.valid {
            Some(valid) => Some(
                rows.iter()
                    .map(|&row| valid.get(row).copied())
                    .collect::<Option<Vec<bool>>>()?,
            ),
            None => None,
        };
        Self::from_parts(values, valid)
    }

    /// Heap bytes held.
    pub fn memory_bytes(&self) -> usize {
        self.values.capacity() * std::mem::size_of::<T>()
            + self.valid.as_ref().map_or(0, Vec::capacity)
    }
}

/// Cells that are all present.
impl<T> From<Vec<T>> for Cells<T> {
    fn from(values: Vec<T>) -> Self {
        Self {
            values,
            valid: None,
        }
    }
}

/// Equal cell by cell. The value under a NULL cell is not compared.
impl<T: Copy + Default + PartialEq> PartialEq for Cells<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

#[cfg(test)]
#[path = "cells_tests.rs"]
mod tests;
