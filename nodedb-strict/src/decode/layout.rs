// SPDX-License-Identifier: Apache-2.0

//! Tuple layout helpers of `TupleDecoder`: size checks and layout errors.

use super::TupleDecoder;
use crate::error::StrictError;

impl TupleDecoder {
    pub(super) fn check_min_size_with_header(
        &self,
        tuple: &[u8],
        min: usize,
    ) -> Result<(), StrictError> {
        if !self.layout_valid {
            return Err(self.corrupt_layout());
        }
        if tuple.len() < min {
            Err(StrictError::TruncatedTuple {
                expected: min,
                got: tuple.len(),
            })
        } else {
            Ok(())
        }
    }

    pub(super) fn prefix_layout(
        &self,
        col_count: usize,
    ) -> Result<(usize, usize, usize), StrictError> {
        let header_size = 9usize
            .checked_add(col_count.div_ceil(8))
            .ok_or_else(|| self.corrupt_layout())?;
        let mut fixed_section_size = 0usize;
        let mut var_count = 0usize;
        for col in &self.schema.columns[..col_count] {
            if let Some(size) = col.column_type.fixed_size() {
                fixed_section_size = self.checked_layout_add(fixed_section_size, size)?;
            } else {
                var_count = self.checked_layout_add(var_count, 1)?;
            }
        }
        Ok((header_size, fixed_section_size, var_count))
    }

    pub(super) fn is_null_unchecked(&self, tuple: &[u8], col_idx: usize) -> bool {
        let bitmap_offset = 9usize.checked_add(col_idx / 8);
        let bitmap_byte = bitmap_offset
            .and_then(|offset| tuple.get(offset))
            .copied()
            .unwrap_or(0);
        bitmap_byte & (1 << (col_idx % 8)) != 0
    }

    pub(super) fn checked_layout_add(
        &self,
        start: usize,
        len: usize,
    ) -> Result<usize, StrictError> {
        start.checked_add(len).ok_or_else(|| self.corrupt_layout())
    }

    pub(super) fn corrupt_layout(&self) -> StrictError {
        StrictError::CorruptOffset {
            offset: u32::MAX,
            len: 0,
        }
    }

    pub(super) fn corrupt_offset(&self, offset: u32, tuple_len: usize) -> StrictError {
        StrictError::CorruptOffset {
            offset,
            len: tuple_len,
        }
    }
}
