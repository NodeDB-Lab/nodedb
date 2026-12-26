// SPDX-License-Identifier: Apache-2.0

//! MessagePack tag constants and bounds-checked byte helpers.

pub(super) const NIL: u8 = 0xc0;
pub(super) const FALSE: u8 = 0xc2;
pub(super) const TRUE: u8 = 0xc3;
pub(super) const BIN8: u8 = 0xc4;
pub(super) const BIN16: u8 = 0xc5;
pub(super) const BIN32: u8 = 0xc6;
pub(super) const FLOAT32: u8 = 0xca;
pub(super) const FLOAT64: u8 = 0xcb;
pub(super) const UINT8: u8 = 0xcc;
pub(super) const UINT16: u8 = 0xcd;
pub(super) const UINT32: u8 = 0xce;
pub(super) const UINT64: u8 = 0xcf;
pub(super) const INT8: u8 = 0xd0;
pub(super) const INT16: u8 = 0xd1;
pub(super) const INT32: u8 = 0xd2;
pub(super) const INT64: u8 = 0xd3;
pub(super) const FIXEXT8: u8 = 0xd7;
pub(super) const FIXEXT16: u8 = 0xd8;
pub(super) const STR8: u8 = 0xd9;
pub(super) const STR16: u8 = 0xda;
pub(super) const STR32: u8 = 0xdb;
pub(super) const ARRAY16: u8 = 0xdc;
pub(super) const ARRAY32: u8 = 0xdd;
pub(super) const MAP16: u8 = 0xde;
pub(super) const MAP32: u8 = 0xdf;

#[inline(always)]
pub(super) fn get(buf: &[u8], pos: usize) -> Option<u8> {
    buf.get(pos).copied()
}

#[inline(always)]
pub(super) fn read_u16_be(buf: &[u8], pos: usize) -> Option<u16> {
    let bytes = buf.get(pos..pos.checked_add(2)?)?;
    Some(u16::from_be_bytes([bytes[0], bytes[1]]))
}

#[inline(always)]
pub(super) fn read_u32_be(buf: &[u8], pos: usize) -> Option<u32> {
    let bytes = buf.get(pos..pos.checked_add(4)?)?;
    Some(u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]))
}

#[inline(always)]
pub(super) fn read_u64_be(buf: &[u8], pos: usize) -> Option<u64> {
    let bytes = buf.get(pos..pos.checked_add(8)?)?;
    Some(u64::from_be_bytes([
        bytes[0], bytes[1], bytes[2], bytes[3], bytes[4], bytes[5], bytes[6], bytes[7],
    ]))
}

/// Return `Some(offset + header + len)` only if the buffer has enough bytes,
/// with both additions checked so a hostile `u32` length cannot overflow a
/// 32-bit `usize` before the bounds check runs.
#[inline(always)]
pub(crate) fn checked_advance_len(
    buf: &[u8],
    offset: usize,
    header: usize,
    len: usize,
) -> Option<usize> {
    let end = offset.checked_add(header)?.checked_add(len)?;
    if end <= buf.len() { Some(end) } else { None }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn checked_advance_len_rejects_usize_overflow() {
        let buf = [0u8; 16];
        assert_eq!(checked_advance_len(&buf, usize::MAX, 1, 0), None);
        assert_eq!(checked_advance_len(&buf, usize::MAX - 2, 5, 0), None);
        assert_eq!(checked_advance_len(&buf, 5, 0, usize::MAX - 3), None);
        assert_eq!(checked_advance_len(&buf, 1, 5, usize::MAX - 4), None);
        assert_eq!(checked_advance_len(&buf, 0, 5, 11), Some(16));
        assert_eq!(checked_advance_len(&buf, 0, 5, 12), None);
    }

    #[test]
    fn read_be_rejects_usize_overflow() {
        let buf = [0u8; 16];
        assert_eq!(read_u16_be(&buf, usize::MAX), None);
        assert_eq!(read_u16_be(&buf, usize::MAX - 1), None);
        assert_eq!(read_u32_be(&buf, usize::MAX - 2), None);
        assert_eq!(read_u64_be(&buf, usize::MAX - 4), None);
    }
}
