// SPDX-License-Identifier: Apache-2.0

//! Byte-level comparison and hashing for MessagePack field values.
//!
//! Operates on raw byte ranges returned by `extract_field`. Used for
//! join key matching, GROUP BY key deduplication, ORDER BY, and DISTINCT.

use std::cmp::Ordering;
use std::hash::{BuildHasher, Hasher};

use nodedb_types::read_instant;

use crate::msgpack_scan::reader::{read_integer, read_null, read_numeric, str_bounds};
use crate::numeric_cmp::cmp_numeric_total;

/// Hash the raw bytes of a MessagePack value at `range` within `buf`.
/// Uses a fast non-cryptographic hash suitable for hash joins and GROUP BY.
///
/// For canonical-encoded documents (integers in smallest form, sorted keys),
/// semantically equal values produce identical byte sequences and thus
/// identical hashes.
pub fn hash_field_bytes(buf: &[u8], range: (usize, usize)) -> u64 {
    let slice = match buf.get(range.0..range.1) {
        Some(s) => s,
        None => return 0,
    };
    let hasher_builder = std::collections::hash_map::RandomState::new();
    let mut hasher = hasher_builder.build_hasher();
    hasher.write(slice);
    hasher.finish()
}

/// Hash the raw bytes using a provided `RandomState` for consistent hashing
/// within a single query (all docs hashed with the same seed).
pub fn hash_field_bytes_with(
    buf: &[u8],
    range: (usize, usize),
    state: &std::collections::hash_map::RandomState,
) -> u64 {
    let slice = match buf.get(range.0..range.1) {
        Some(s) => s,
        None => return 0,
    };
    let mut hasher = state.build_hasher();
    hasher.write(slice);
    hasher.finish()
}

/// Compare two MessagePack values by their decoded content.
///
/// Comparison order:
/// 1. Null < Bool < Number < Instant < String < Binary < Array < Map < Ext
/// 2. Within numbers: exact numeric order; integers (`uint64` included)
///    never round through f64, an integer against a float
///    compares exactly, and NaN sorts above every number and equals NaN
/// 3. Within instants: by kind (UTC before naive), then signed epoch micros
/// 4. Within strings: lexicographic on raw bytes (valid UTF-8 guarantees
///    byte order = Unicode code-point order for ASCII/Latin-1)
/// 5. Fallback: raw byte comparison
pub fn compare_field_bytes(
    a_buf: &[u8],
    a_range: (usize, usize),
    b_buf: &[u8],
    b_range: (usize, usize),
) -> Ordering {
    let a_off = a_range.0;
    let b_off = b_range.0;

    let (a_tag, b_tag) = match (a_buf.get(a_off), b_buf.get(b_off)) {
        (Some(&a), Some(&b)) => (a, b),
        (a, b) => return a.is_some().cmp(&b.is_some()),
    };

    let a_type = type_rank(a_buf, a_off, a_tag);
    let b_type = type_rank(b_buf, b_off, b_tag);

    if a_type != b_type {
        return a_type.cmp(&b_type);
    }

    match a_type {
        RANK_NULL => Ordering::Equal,
        RANK_BOOL => {
            let a_val = a_tag == 0xc3; // true
            let b_val = b_tag == 0xc3;
            a_val.cmp(&b_val)
        }
        RANK_NUMBER => {
            // Exact: integers never round through f64. NaN sorts above
            // every number and equals NaN, so the order is total.
            match (read_numeric(a_buf, a_off), read_numeric(b_buf, b_off)) {
                (Some(a), Some(b)) => cmp_numeric_total(a, b),
                (Some(_), None) => Ordering::Greater,
                (None, Some(_)) => Ordering::Less,
                (None, None) => Ordering::Equal,
            }
        }
        RANK_INSTANT => {
            // Both sides decoded as instants by `type_rank`. Kind first, then
            // signed micros: the raw payload is not byte-comparable below 0.
            match (read_instant(a_buf, a_off), read_instant(b_buf, b_off)) {
                (Some((a_kind, a_us)), Some((b_kind, b_us))) => a_kind
                    .ext_type()
                    .cmp(&b_kind.ext_type())
                    .then(a_us.cmp(&b_us)),
                (Some(_), None) => Ordering::Greater,
                (None, Some(_)) => Ordering::Less,
                (None, None) => Ordering::Equal,
            }
        }
        RANK_STRING => {
            // Raw bytes. A string cut short has none and sorts first.
            str_bytes(a_buf, a_off).cmp(&str_bytes(b_buf, b_off))
        }
        _ => {
            // Binary, array, map, ext: raw bytes. A range outside its buffer
            // has none and sorts first.
            let a_bytes = a_buf.get(a_range.0..a_range.1);
            a_bytes.cmp(&b_buf.get(b_range.0..b_range.1))
        }
    }
}

/// The bytes of the string at `off`. `None` when it is cut short.
fn str_bytes(buf: &[u8], off: usize) -> Option<&[u8]> {
    let (start, len) = str_bounds(buf, off)?;
    let end = crate::msgpack_scan::reader::checked_advance_len(buf, start, 0, len)?;
    buf.get(start..end)
}

/// Compare two integer MessagePack values exactly, `uint64` included.
/// Useful when the caller knows both values are integers.
pub fn compare_field_i64(a_buf: &[u8], a_off: usize, b_buf: &[u8], b_off: usize) -> Ordering {
    match (read_integer(a_buf, a_off), read_integer(b_buf, b_off)) {
        (Some(a), Some(b)) => a.cmp(&b),
        (Some(_), None) => Ordering::Greater,
        (None, Some(_)) => Ordering::Less,
        (None, None) => Ordering::Equal,
    }
}

/// Check if two MessagePack values are byte-identical.
/// For canonical-encoded documents, byte equality implies semantic equality.
pub fn field_bytes_eq(
    a_buf: &[u8],
    a_range: (usize, usize),
    b_buf: &[u8],
    b_range: (usize, usize),
) -> bool {
    let a_slice = match a_buf.get(a_range.0..a_range.1) {
        Some(s) => s,
        None => return false,
    };
    let b_slice = match b_buf.get(b_range.0..b_range.1) {
        Some(s) => s,
        None => return false,
    };
    a_slice == b_slice
}

/// Check if a field value is null without extracting it.
pub fn is_field_null(buf: &[u8], range: (usize, usize)) -> bool {
    read_null(buf, range.0)
}

const RANK_NULL: u8 = 0;
const RANK_BOOL: u8 = 1;
pub(super) const RANK_NUMBER: u8 = 2;
const RANK_INSTANT: u8 = 3;
const RANK_STRING: u8 = 4;
const RANK_BINARY: u8 = 5;
const RANK_ARRAY: u8 = 6;
const RANK_MAP: u8 = 7;
const RANK_EXT: u8 = 8;
const RANK_UNKNOWN: u8 = 9;

/// Type rank of the cell at `offset`, or `None` when `offset` is out of bounds.
pub(super) fn cell_type_rank(buf: &[u8], offset: usize) -> Option<u8> {
    buf.get(offset).map(|&tag| type_rank(buf, offset, tag))
}

/// Type rank for cross-type ordering. Lower rank = sorts first.
/// Null < Bool < Number < Instant < String < Binary < Array < Map < Ext
///
/// An instant is a complete `fixext8` of type 1 / 2 at `off`. A `fixext8`
/// of any other type, or a truncated one, ranks as ext.
fn type_rank(buf: &[u8], off: usize, tag: u8) -> u8 {
    match tag {
        0xc0 => RANK_NULL,
        0xc2 | 0xc3 => RANK_BOOL,
        0x00..=0x7f | 0xe0..=0xff => RANK_NUMBER, // fixint
        0xca..=0xd3 => RANK_NUMBER,               // float/uint/int
        0xa0..=0xbf | 0xd9..=0xdb => RANK_STRING,
        0xc4..=0xc6 => RANK_BINARY,
        0x90..=0x9f | 0xdc | 0xdd => RANK_ARRAY,
        0x80..=0x8f | 0xde | 0xdf => RANK_MAP,
        0xd7 => {
            if read_instant(buf, off).is_some() {
                RANK_INSTANT
            } else {
                RANK_EXT
            }
        }
        // The decimal ext is a number. Any other 16-byte ext is an ext.
        0xd8 => {
            if read_numeric(buf, off).is_some() {
                RANK_NUMBER
            } else {
                RANK_EXT
            }
        }
        0xc7..=0xc9 | 0xd4..=0xd6 => RANK_EXT,
        _ => RANK_UNKNOWN,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn encode(v: &serde_json::Value) -> Vec<u8> {
        nodedb_types::json_msgpack::json_to_msgpack(v).expect("encode")
    }

    fn val_range(buf: &[u8]) -> (usize, usize) {
        (0, buf.len())
    }

    #[test]
    fn hash_same_bytes_same_hash() {
        let buf = encode(&json!(42));
        let state = std::collections::hash_map::RandomState::new();
        let h1 = hash_field_bytes_with(&buf, val_range(&buf), &state);
        let h2 = hash_field_bytes_with(&buf, val_range(&buf), &state);
        assert_eq!(h1, h2);
    }

    #[test]
    fn hash_different_values_likely_differ() {
        let buf1 = encode(&json!(42));
        let buf2 = encode(&json!(43));
        let state = std::collections::hash_map::RandomState::new();
        let h1 = hash_field_bytes_with(&buf1, val_range(&buf1), &state);
        let h2 = hash_field_bytes_with(&buf2, val_range(&buf2), &state);
        assert_ne!(h1, h2);
    }

    #[test]
    fn compare_integers() {
        let a = encode(&json!(10));
        let b = encode(&json!(20));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
        assert_eq!(
            compare_field_bytes(&b, val_range(&b), &a, val_range(&a)),
            Ordering::Greater
        );
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &a, val_range(&a)),
            Ordering::Equal
        );
    }

    #[test]
    fn compare_strings() {
        let a = encode(&json!("apple"));
        let b = encode(&json!("banana"));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
    }

    #[test]
    fn compare_cross_type_null_vs_number() {
        let a = encode(&json!(null));
        let b = encode(&json!(42));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
    }

    #[test]
    fn compare_cross_type_string_vs_number() {
        let a = encode(&json!(42));
        let b = encode(&json!("hello"));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
    }

    #[test]
    fn compare_booleans() {
        let a = encode(&json!(false));
        let b = encode(&json!(true));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
    }

    #[test]
    fn compare_negative_integers() {
        let a = encode(&json!(-10));
        let b = encode(&json!(-5));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
    }

    #[test]
    fn field_bytes_eq_works() {
        let a = encode(&json!("test"));
        let b = encode(&json!("test"));
        let c = encode(&json!("other"));
        assert!(field_bytes_eq(&a, val_range(&a), &b, val_range(&b)));
        assert!(!field_bytes_eq(&a, val_range(&a), &c, val_range(&c)));
    }

    #[test]
    fn is_field_null_works() {
        let null_buf = encode(&json!(null));
        let int_buf = encode(&json!(42));
        assert!(is_field_null(&null_buf, val_range(&null_buf)));
        assert!(!is_field_null(&int_buf, val_range(&int_buf)));
    }

    #[test]
    fn compare_floats() {
        let a = encode(&json!(1.5));
        let b = encode(&json!(2.5));
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
    }

    fn cmp(a: &serde_json::Value, b: &serde_json::Value) -> Ordering {
        let (a, b) = (encode(a), encode(b));
        compare_field_bytes(&a, val_range(&a), &b, val_range(&b))
    }

    #[test]
    fn integers_past_two_pow_53_compare_exactly() {
        let above = json!(9_007_199_254_740_993_i64);
        let at = json!(9_007_199_254_740_992_i64);
        assert_eq!(cmp(&above, &at), Ordering::Greater);
        assert_eq!(cmp(&at, &above), Ordering::Less);
        assert_eq!(cmp(&above, &above), Ordering::Equal);
    }

    #[test]
    fn nanosecond_timestamps_compare_exactly() {
        let t1 = json!(1_700_000_000_000_000_001_i64);
        let t2 = json!(1_700_000_000_000_000_002_i64);
        assert_eq!(cmp(&t1, &t2), Ordering::Less);
        assert_eq!(cmp(&t2, &t1), Ordering::Greater);
    }

    #[test]
    fn uint64_above_i64_max_orders_above_every_i64() {
        assert_eq!(cmp(&json!(u64::MAX), &json!(i64::MAX)), Ordering::Greater);
        assert_eq!(cmp(&json!(u64::MAX - 1), &json!(u64::MAX)), Ordering::Less);
        assert_eq!(cmp(&json!(i64::MIN), &json!(u64::MAX)), Ordering::Less);
        let (a, b) = (encode(&json!(u64::MAX)), encode(&json!(-1)));
        assert_eq!(compare_field_i64(&a, 0, &b, 0), Ordering::Greater);
    }

    #[test]
    fn integer_against_float_compares_exactly() {
        let above = json!(9_007_199_254_740_993_i64);
        let float = json!(9_007_199_254_740_992.0_f64);
        assert_eq!(cmp(&above, &float), Ordering::Greater);
        assert_eq!(cmp(&float, &above), Ordering::Less);
        assert_eq!(cmp(&json!(2), &json!(2.5)), Ordering::Less);
        assert_eq!(cmp(&json!(3), &json!(3.0)), Ordering::Equal);
    }

    /// NaN sorts above every number and equals NaN, so a sort over raw
    /// cells is total.
    #[test]
    fn nan_cells_sort_above_every_number() {
        let float = |f: f64| {
            nodedb_types::value_to_msgpack(&nodedb_types::Value::Float(f)).expect("encode float")
        };
        let nan = float(f64::NAN);
        let inf = float(f64::INFINITY);
        let max = encode(&json!(u64::MAX));
        assert_eq!(
            compare_field_bytes(&nan, val_range(&nan), &inf, val_range(&inf)),
            Ordering::Greater
        );
        assert_eq!(
            compare_field_bytes(&max, val_range(&max), &nan, val_range(&nan)),
            Ordering::Less
        );
        assert_eq!(
            compare_field_bytes(&nan, val_range(&nan), &nan, val_range(&nan)),
            Ordering::Equal
        );
        let mut cells = [nan.clone(), encode(&json!(2)), float(-1.5), nan, max];
        cells.sort_by(|a, b| compare_field_bytes(a, val_range(a), b, val_range(b)));
        assert_eq!(cells[0], float(-1.5));
        assert_eq!(cells[1], encode(&json!(2)));
        assert_eq!(cells[2], encode(&json!(u64::MAX)));
    }

    #[test]
    fn numbers_keep_cross_rank_order() {
        assert_eq!(cmp(&json!(true), &json!(u64::MAX)), Ordering::Less);
        assert_eq!(cmp(&json!(u64::MAX), &json!("")), Ordering::Less);
        assert_eq!(cmp(&json!(null), &json!(-1.5)), Ordering::Less);
    }

    #[test]
    fn compare_instants_negative_micros() {
        use nodedb_types::{InstantKind, write_instant};
        let mut a = Vec::new();
        write_instant(&mut a, InstantKind::Utc, -10);
        let mut b = Vec::new();
        write_instant(&mut b, InstantKind::Utc, -5);
        let mut c = Vec::new();
        write_instant(&mut c, InstantKind::Utc, 1);
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &b, val_range(&b)),
            Ordering::Less
        );
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &c, val_range(&c)),
            Ordering::Less
        );
        assert_eq!(
            compare_field_bytes(&c, val_range(&c), &b, val_range(&b)),
            Ordering::Greater
        );
        assert_eq!(
            compare_field_bytes(&a, val_range(&a), &a, val_range(&a)),
            Ordering::Equal
        );
    }

    #[test]
    fn compare_instant_kinds_order_utc_first() {
        use nodedb_types::{InstantKind, write_instant};
        let mut utc = Vec::new();
        write_instant(&mut utc, InstantKind::Utc, 100);
        let mut naive = Vec::new();
        write_instant(&mut naive, InstantKind::Naive, 1);
        assert_eq!(
            compare_field_bytes(&utc, val_range(&utc), &naive, val_range(&naive)),
            Ordering::Less
        );
    }

    #[test]
    fn compare_instant_vs_integer_uses_rank() {
        use nodedb_types::{InstantKind, write_instant};
        // A negative instant has a payload starting 0xff, above any fixint
        // byte. Rank places it after every number and before every string.
        let mut inst = Vec::new();
        write_instant(&mut inst, InstantKind::Naive, -1);
        let int = encode(&json!(i64::MAX));
        let s = encode(&json!(""));
        assert_eq!(
            compare_field_bytes(&int, val_range(&int), &inst, val_range(&inst)),
            Ordering::Less
        );
        assert_eq!(
            compare_field_bytes(&inst, val_range(&inst), &s, val_range(&s)),
            Ordering::Less
        );
    }

    #[test]
    fn unknown_fixext8_ranks_as_ext() {
        use nodedb_types::{InstantKind, write_instant};
        let mut inst = Vec::new();
        write_instant(&mut inst, InstantKind::Utc, 0);
        let other = [0xd7, 0x09, 0, 0, 0, 0, 0, 0, 0, 0];
        assert_eq!(
            compare_field_bytes(&inst, val_range(&inst), &other, val_range(&other)),
            Ordering::Less
        );
    }

    #[test]
    fn hash_from_extracted_field() {
        let buf = encode(&json!({"id": 42}));
        let range = crate::msgpack_scan::field::extract_field(&buf, 0, "id").unwrap();
        let h = hash_field_bytes(&buf, range);
        assert_ne!(h, 0);
    }

    #[test]
    fn truncated_str32_does_not_panic_in_compare() {
        let hostile = [0xdbu8, 0xff, 0xff, 0xff, 0xff, b'a'];
        let ok = encode(&json!("a"));
        assert_eq!(
            compare_field_bytes(&hostile, (0, hostile.len()), &ok, val_range(&ok)),
            Ordering::Less
        );
        assert_eq!(
            compare_field_bytes(&hostile, (0, 999), &hostile, (0, 999)),
            Ordering::Equal
        );
    }

    /// A cell with no readable bytes sorts before every readable cell of its
    /// type, so the order stays total.
    #[test]
    fn a_cut_cell_sorts_before_the_readable_cells_of_its_type() {
        let (a, b) = (encode(&json!("a")), encode(&json!("b")));
        let cut_str = [0xdbu8, 0xff, 0xff, 0xff, 0xff, b'a'];
        let bin = [0xc4u8, 0x01, 0x00];
        let bin2 = [0xc4u8, 0x01, 0x01];
        for (cut, cut_range, low, high) in [
            (&cut_str[..], (0, 6), &a[..], &b[..]),
            (&bin[..], (0, 999), &bin[..], &bin2[..]),
        ] {
            let cmp = |x, xr, y, yr| compare_field_bytes(x, xr, y, yr);
            assert_eq!(
                cmp(low, val_range(low), high, val_range(high)),
                Ordering::Less
            );
            for cell in [low, high] {
                assert_eq!(cmp(cut, cut_range, cell, val_range(cell)), Ordering::Less);
                assert_eq!(
                    cmp(cell, val_range(cell), cut, cut_range),
                    Ordering::Greater
                );
            }
            assert_eq!(cmp(cut, cut_range, cut, cut_range), Ordering::Equal);
        }
        assert_eq!(compare_field_bytes(&a, (9, 9), &b, (9, 9)), Ordering::Equal);
    }
}
