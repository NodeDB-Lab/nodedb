// SPDX-License-Identifier: BUSL-1.1

//! The NULL flags of an integer, float or time column file.
//!
//! The flags sit in front of the codec bytes, in the same file, so a column
//! and its NULLs commit and encrypt as one:
//!
//! ```text
//! [1 byte]  0: no cell is NULL, the codec bytes follow
//!           1: the bitmap follows
//! [4 bytes] bitmap length (LE u32)          only after 1
//! [n bytes] LZ4 bitmap, bit i set: row i is present   only after 1
//! [rest]    codec bytes of every row, NULL rows included
//! ```

use std::ops::Range;

use nodedb_codec::ColumnCodec;

use super::error::SegmentError;

const ALL_PRESENT: u8 = 0;
const WITH_NULLS: u8 = 1;

/// Put the flags `valid` in front of the codec bytes `body`. `None` when no
/// cell is NULL.
pub(super) fn frame(valid: Option<&[bool]>, body: &[u8]) -> Result<Vec<u8>, SegmentError> {
    let Some(valid) = valid else {
        let mut out = Vec::with_capacity(1 + body.len());
        out.push(ALL_PRESENT);
        out.extend_from_slice(body);
        return Ok(out);
    };
    let mut bits = vec![0u8; valid.len().div_ceil(8)];
    for (row, _) in valid.iter().enumerate().filter(|(_, present)| **present) {
        bits[row / 8] |= 1 << (row % 8);
    }
    let packed = nodedb_codec::encode_bytes_pipeline(&bits, ColumnCodec::Lz4)
        .map_err(|e| SegmentError::Io(format!("encode NULL bitmap: {e}")))?;
    let len = u32::try_from(packed.len()).map_err(|_| {
        SegmentError::Io(format!(
            "NULL bitmap of {} bytes does not fit its u32 length; flush fewer rows at once",
            packed.len()
        ))
    })?;
    let mut out = Vec::with_capacity(5 + packed.len() + body.len());
    out.push(WITH_NULLS);
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(&packed);
    out.extend_from_slice(body);
    Ok(out)
}

/// The NULL flags of one column file.
pub(super) struct Validity(Option<Vec<u8>>);

/// Split a column file into its flags and its codec bytes.
pub(super) fn split(data: &[u8]) -> Result<(Validity, &[u8]), SegmentError> {
    match data.split_first() {
        Some((&ALL_PRESENT, body)) => Ok((Validity(None), body)),
        Some((&WITH_NULLS, rest)) => {
            let (len, rest) = rest
                .split_first_chunk::<4>()
                .ok_or_else(|| corrupt("ends inside its bitmap length"))?;
            let len = usize::try_from(u32::from_le_bytes(*len))
                .map_err(|_| corrupt("names a bitmap longer than memory"))?;
            let (packed, body) = rest
                .split_at_checked(len)
                .ok_or_else(|| corrupt("ends inside its bitmap"))?;
            let bits = nodedb_codec::decode_bytes_pipeline(packed, ColumnCodec::Lz4)
                .map_err(|e| corrupt(format!("does not decode: {e}")))?;
            Ok((Validity(Some(bits)), body))
        }
        Some((other, _)) => Err(corrupt(format!("starts with the unknown mark {other}"))),
        None => Err(corrupt("is empty")),
    }
}

impl Validity {
    /// The flag of each row in `rows`. `None` when no cell of the column is
    /// NULL. `Err` when the bitmap does not reach every row.
    pub(super) fn flags(&self, rows: Range<usize>) -> Result<Option<Vec<bool>>, SegmentError> {
        let Some(bits) = &self.0 else {
            return Ok(None);
        };
        rows.map(|row| {
            bits.get(row / 8)
                .map(|byte| byte & (1 << (row % 8)) != 0)
                .ok_or_else(|| corrupt(format!("has no flag for row {row}")))
        })
        .collect::<Result<Vec<bool>, _>>()
        .map(Some)
    }
}

fn corrupt(detail: impl std::fmt::Display) -> SegmentError {
    SegmentError::Corrupt(format!(
        "column NULL flags: the file {detail}; restore the partition from a backup or a replica"
    ))
}

#[cfg(test)]
#[path = "validity_tests.rs"]
mod tests;
