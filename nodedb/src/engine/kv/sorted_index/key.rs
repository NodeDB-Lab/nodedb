// SPDX-License-Identifier: BUSL-1.1

//! Composite sort key encoding for sorted indexes.
//!
//! A composite key concatenates one encoded value per sort column, in column
//! order. The [`value`](super::value) encoding is order-preserving and no
//! encoded value is a prefix of another, so byte order of whole keys matches
//! the multi-column sort order.
//!
//! An ascending column stores its value bytes as-is. A descending column
//! stores every byte complemented (~byte), which reverses its order.

use std::borrow::Cow;

#[cfg(test)]
use super::value::encode_json;
use super::value::{MAX_LEADING_BYTE, encode_value, encoded_len};

/// Sort direction for a column in a sorted index.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SortDirection {
    Asc,
    Desc,
}

impl SortDirection {
    /// The byte XORed into each value byte of a column with this direction.
    fn flip(self) -> u8 {
        match self {
            SortDirection::Asc => 0x00,
            SortDirection::Desc => 0xFF,
        }
    }
}

/// Definition of one column in a composite sort key.
#[derive(Debug, Clone)]
pub struct SortColumn {
    /// Column name in the collection schema.
    pub name: String,
    /// Sort direction for this column.
    pub direction: SortDirection,
}

/// Encodes composite sort keys for a sorted index definition.
///
/// Given a list of `(column_name, direction)` pairs, produces a single
/// byte key from encoded field values such that `BTreeMap` ordering
/// matches the desired multi-column sort.
#[derive(Debug, Clone)]
pub struct SortKeyEncoder {
    columns: Vec<SortColumn>,
}

impl SortKeyEncoder {
    pub fn new(columns: Vec<SortColumn>) -> Self {
        Self { columns }
    }

    /// Number of columns in the composite key.
    pub fn column_count(&self) -> usize {
        self.columns.len()
    }

    /// Column definitions.
    pub fn columns(&self) -> &[SortColumn] {
        &self.columns
    }

    /// Encode column values into a composite sort key.
    ///
    /// `values` holds one [`value`](super::value) encoding per column, in
    /// column order.
    pub fn encode(&self, values: &[&[u8]]) -> Vec<u8> {
        debug_assert_eq!(values.len(), self.columns.len());

        let total_len: usize = values.iter().map(|v| v.len()).sum();
        let mut key = Vec::with_capacity(total_len);
        for (value, col) in values.iter().zip(&self.columns) {
            let flip = col.direction.flip();
            key.extend(value.iter().map(|byte| byte ^ flip));
        }
        key
    }

    /// The sort key of a typed document value. Backfill and write maintenance
    /// both build keys here.
    ///
    /// `None` when `document` is not an object, or a sort column is missing or
    /// holds NULL. A NULL column leaves the index the same as a missing one.
    pub fn key_for_value(&self, document: &nodedb_types::Value) -> Option<Vec<u8>> {
        let nodedb_types::Value::Object(fields) = document else {
            return None;
        };
        let mut key = Vec::new();
        for col in &self.columns {
            let flip = col.direction.flip();
            let value = fields.get(&col.name).filter(|v| !v.is_null())?;
            key.extend(encode_value(value).iter().map(|b| b ^ flip));
        }
        Some(key)
    }

    /// The sort key of a JSON document (test helper).
    #[cfg(test)]
    pub fn key_for_document(&self, document: &serde_json::Value) -> Option<Vec<u8>> {
        let fields = document.as_object()?;
        let mut key = Vec::new();
        for col in &self.columns {
            let flip = col.direction.flip();
            let value = fields.get(&col.name).filter(|v| !v.is_null())?;
            key.extend(encode_json(value).iter().map(|b| b ^ flip));
        }
        Some(key)
    }

    /// Translate an inclusive `[min, max]` range over the FIRST sort column
    /// into inclusive bounds in the encoded key space.
    ///
    /// `min` and `max` are [`value`](super::value) encodings of the leading
    /// column. Two rules of the key layout apply:
    ///
    /// * a descending leading column is complemented, which reverses order, so
    ///   the caller's `min` is the GREATER key bound and the two swap;
    /// * a composite key continues past the leading column with more column
    ///   values. The upper bound carries one byte above the first byte of any
    ///   value, so it admits every key whose leading column equals `max` and
    ///   stays below any key with a greater leading value.
    pub fn first_column_range_bounds(
        &self,
        min: Option<&[u8]>,
        max: Option<&[u8]>,
    ) -> (Option<Vec<u8>>, Option<Vec<u8>>) {
        let direction = self
            .columns
            .first()
            .map_or(SortDirection::Asc, |col| col.direction);
        let flip = direction.flip();
        let framed = |value: &[u8]| -> Vec<u8> {
            let mut out = Vec::with_capacity(value.len() + 1);
            out.extend(value.iter().map(|byte| byte ^ flip));
            out
        };

        let (lower_source, upper_source) = match direction {
            SortDirection::Asc => (min, max),
            SortDirection::Desc => (max, min),
        };
        let lower = lower_source.map(framed);
        let upper = upper_source.map(|value| {
            let mut bound = framed(value);
            bound.push(MAX_LEADING_BYTE + 1);
            bound
        });
        (lower, upper)
    }

    /// The value bytes of column `name` in `sort_key`, as they were passed to
    /// [`Self::encode`].
    ///
    /// Undoes the DESC complement. Returns `None` when the encoder has no
    /// column `name` or the key does not hold whole values up to it.
    pub fn column_value<'k>(&self, sort_key: &'k [u8], name: &str) -> Option<Cow<'k, [u8]>> {
        let mut rest = sort_key;
        for col in &self.columns {
            let flip = col.direction.flip();
            let len = encoded_len(rest, flip)?;
            let (value, tail) = rest.split_at_checked(len)?;
            if col.name == name {
                return Some(match col.direction {
                    SortDirection::Asc => Cow::Borrowed(value),
                    SortDirection::Desc => Cow::Owned(value.iter().map(|b| !b).collect()),
                });
            }
            rest = tail;
        }
        None
    }
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
