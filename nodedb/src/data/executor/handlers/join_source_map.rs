// SPDX-License-Identifier: BUSL-1.1

//! The source side of `UPDATE ... FROM` and `MERGE`, built from the rows the
//! Control Plane read and shipped. The Data Plane holds no read path for a
//! source relation, so both statements build their source here and cannot
//! diverge on decode, key equality, or duplicate handling.
//!
//! Join keys compare under the join match rule of
//! [`nodedb_query::join_match`]: the equality a WHERE `=` uses. `1`, `1.0`,
//! `'1'`, and `'1.0'` all match an integer `1`, `'1'` does not match
//! `'1.0'`, and NULL matches nothing. Keys read typed from the shipped rows
//! and the target row, so a decimal and an instant keep their kind.

use std::cell::RefCell;

use nodedb_query::join_match::{JoinBuckets, MatchScratch};
use nodedb_types::Value;

use crate::data::executor::doc_format;

/// One shipped source row.
pub(in crate::data::executor) struct SourceRow {
    /// The row's position in the shipped source: its place in source order.
    pub index: usize,
    /// The row with each column in its stored type.
    pub doc: Value,
    /// The join column's value. `None` when absent or NULL: the row joins
    /// no target row.
    key: Option<Value>,
}

/// The shipped source rows, indexed by join key.
pub(in crate::data::executor) struct JoinSource {
    statement: String,
    source_label: String,
    join_col: String,
    rows: Vec<SourceRow>,
    buckets: JoinBuckets,
    /// Match buffers every probe reuses.
    scratch: RefCell<MatchScratch>,
}

impl JoinSource {
    /// Decode the shipped rows (standard msgpack maps) and index them by
    /// `join_col`.
    ///
    /// Two rows with equal join keys are an error: each would act on the same
    /// target row, and which one wins would depend on read order. A row that
    /// fails to decode is an error too, since skipping it would silently
    /// leave target rows unjoined.
    pub(in crate::data::executor) fn build(
        statement: &str,
        source_label: &str,
        join_col: &str,
        shipped: &[Vec<u8>],
    ) -> crate::Result<Self> {
        Self::build_indexed(
            statement,
            source_label,
            join_col,
            shipped.len(),
            shipped
                .iter()
                .enumerate()
                .map(|(index, bytes)| Ok((index as u64, bytes.clone()))),
        )
    }

    /// Build a [`JoinSource`] from `(global_source_index, row_bytes)` pairs.
    ///
    /// Preserves each source row's global `index` / `id` even when indexing a
    /// single grace-hash partition so MERGE `NOT MATCHED` ordinals and
    /// join keys stay identical to the global source.
    pub(in crate::data::executor) fn build_indexed(
        statement: &str,
        source_label: &str,
        join_col: &str,
        capacity_hint: usize,
        shipped: impl Iterator<Item = crate::Result<(u64, Vec<u8>)>>,
    ) -> crate::Result<Self> {
        let mut source = Self {
            statement: statement.to_owned(),
            source_label: source_label.to_owned(),
            join_col: join_col.to_owned(),
            rows: Vec::with_capacity(capacity_hint),
            buckets: JoinBuckets::default(),
            scratch: RefCell::default(),
        };
        for item in shipped {
            let (global_index, bytes) = item?;
            let index = usize::try_from(global_index).map_err(|_| crate::Error::Internal {
                detail: format!("source row index {global_index} overflows usize"),
            })?;
            let doc = doc_format::decode_document_value(&bytes)?;
            let key = typed_key(&bytes, join_col)?.filter(|value| !value.is_null());
            if let Some(this_key) = key.as_ref() {
                if let Some(other) = source.single_match(this_key)? {
                    return Err(source.ambiguous(this_key, other));
                }
                let slot = source.rows.len();
                source.buckets.insert(slot, vec![this_key.clone()]);
            }
            source.rows.push(SourceRow { index, doc, key });
        }
        Ok(source)
    }

    /// The source row whose join key equals `target_key`, by the equality a
    /// WHERE `=` uses. `None` for an absent or NULL target key. A target key
    /// two source rows equal, such as `5` against `'5'` and `'5.0'`, is an
    /// error: the target row would match more than one source row.
    pub(in crate::data::executor) fn probe(
        &self,
        target_key: Option<&Value>,
    ) -> crate::Result<Option<&SourceRow>> {
        let Some(target) = target_key.filter(|value| !value.is_null()) else {
            return Ok(None);
        };
        Ok(self
            .single_match(target)?
            .and_then(|index| self.rows.get(index)))
    }

    /// The one filed row whose key equals `key`. Two or more is an error.
    fn single_match(&self, key: &Value) -> crate::Result<Option<usize>> {
        let mut scratch = self.scratch.borrow_mut();
        self.buckets
            .matches_into(std::slice::from_ref(key), &mut scratch);
        match scratch.hits.as_slice() {
            [] => Ok(None),
            [one] => Ok(Some(*one)),
            [first, ..] => Err(self.ambiguous(key, *first)),
        }
    }

    /// The error for a key more than one source row equals.
    fn ambiguous(&self, key: &Value, other: usize) -> crate::Error {
        let other_key = self
            .rows
            .get(other)
            .and_then(|row| row.key.as_ref())
            .map_or_else(String::new, ToString::to_string);
        crate::Error::BadRequest {
            detail: format!(
                "{}: more than one row of source '{}' has {} = '{key}' (also '{other_key}'); \
                 each target row must match at most one source row",
                self.statement, self.source_label, self.join_col
            ),
        }
    }

    /// Every source row in shipped order, joinable or not.
    pub(in crate::data::executor) fn rows(&self) -> &[SourceRow] {
        &self.rows
    }

    pub(in crate::data::executor) fn is_empty(&self) -> bool {
        self.rows.is_empty()
    }
}

/// The typed value of field `column` in a shipped row. A msgpack object
/// reads that one field, falling back to the trailing segment of a dotted
/// name (`alias.field`). Any other body decodes whole.
fn typed_key(bytes: &[u8], column: &str) -> crate::Result<Option<Value>> {
    match nodedb_types::ObjectView::new(bytes) {
        Ok(view) => {
            let map_err = |error: nodedb_types::MsgpackError| crate::Error::Serialization {
                format: "msgpack".to_string(),
                detail: error.to_string(),
            };
            if let Some(val) = view.get(column).map_err(map_err)? {
                return Ok(Some(val));
            }
            match column.rsplit_once('.') {
                Some((_, bare)) => view.get(bare).map_err(map_err),
                None => Ok(None),
            }
        }
        Err(_) => {
            let doc = doc_format::decode_document_value(bytes)?;
            if let Some(val) = doc.get(column) {
                return Ok(Some(val.clone()));
            }
            Ok(column
                .rsplit_once('.')
                .and_then(|(_, bare)| doc.get(bare))
                .cloned())
        }
    }
}

#[cfg(test)]
#[path = "join_source_map_tests.rs"]
mod tests;
