// SPDX-License-Identifier: BUSL-1.1

//! The key a KV secondary index files a field value under.
//!
//! A value is filed under its [`Value::eq_coerced_bucket`]. Two values a
//! WHERE `=` reports equal share a key, so an equality probe on the
//! literal's key finds every row the coerced equality accepts:
//!
//! - number, or a string that reads as one: the number's bucket `f64`;
//! - datetime, or a string that reads as an instant: its epoch microseconds;
//! - a string that reads as a UUID: its canonical text;
//! - any other string: its text;
//! - bool: its value;
//! - bytes: the bytes;
//! - duration: its microseconds;
//! - array: the key of each element, in order;
//! - ND cell: one shared key.
//!
//! One key can hold values that are not equal, such as the strings `'1'`
//! and `'1.0'`, so a probe's candidates are confirmed by the full predicate.
//! NULL, and a value that equals nothing (an object, or an array holding
//! NULL or an object), get keys no probe asks for: a composite index still
//! files the row under them.
//!
//! Every key starts with a type tag. Within the number, instant and duration
//! tags, byte order is value order.

use nodedb_types::Value;
use nodedb_types::value::coerce::EqCoercedBucket;

use crate::engine::kv::sorted_index::number;

const TAG_NULL: u8 = 0x01;
const TAG_BOOL: u8 = 0x02;
const TAG_NUMBER: u8 = 0x03;
const TAG_INSTANT: u8 = 0x04;
const TAG_TEXT: u8 = 0x05;
const TAG_CELL: u8 = 0x06;
const TAG_UNCOMPARABLE: u8 = 0x07;
const TAG_BYTES: u8 = 0x08;
const TAG_DURATION: u8 = 0x09;
const TAG_ARRAY: u8 = 0x0a;

/// The key of a NULL or absent field.
pub const NULL_KEY: &[u8] = &[TAG_NULL];

/// The key `value` is filed under.
pub fn kv_index_key(value: &Value) -> Vec<u8> {
    match value.eq_coerced_bucket() {
        Some(bucket) => bucket_key(&bucket),
        None if matches!(value, Value::Null) => NULL_KEY.to_vec(),
        None => vec![TAG_UNCOMPARABLE],
    }
}

/// The key an equality probe on `literal` reads: `None` when the literal
/// equals no value, NULL included.
pub fn kv_probe_key(literal: &Value) -> Option<Vec<u8>> {
    literal
        .eq_coerced_bucket()
        .map(|bucket| bucket_key(&bucket))
}

/// `tag` then `value` as big-endian bytes with the sign bit flipped, so
/// byte order is value order.
fn signed_key(tag: u8, value: i64) -> Vec<u8> {
    let ordered = (value as u64) ^ (1u64 << 63);
    let mut key = Vec::with_capacity(9);
    key.push(tag);
    key.extend_from_slice(&ordered.to_be_bytes());
    key
}

fn bucket_key(bucket: &EqCoercedBucket) -> Vec<u8> {
    match bucket {
        EqCoercedBucket::Bool(b) => vec![TAG_BOOL, u8::from(*b)],
        EqCoercedBucket::Number(bits) => {
            let mut key = Vec::with_capacity(1 + number::NUMBER_LEN);
            key.push(TAG_NUMBER);
            key.extend_from_slice(&number::encode_f64(f64::from_bits(*bits)));
            key
        }
        EqCoercedBucket::Instant(micros) => signed_key(TAG_INSTANT, *micros),
        EqCoercedBucket::Text(text) => {
            let mut key = Vec::with_capacity(1 + text.len());
            key.push(TAG_TEXT);
            key.extend_from_slice(text.as_bytes());
            key
        }
        EqCoercedBucket::Cell => vec![TAG_CELL],
        EqCoercedBucket::Duration(micros) => signed_key(TAG_DURATION, *micros),
        // Each element key carries a length prefix, so two arrays share a
        // key only when their element keys match one for one.
        EqCoercedBucket::Array(items) => {
            let mut key = vec![TAG_ARRAY];
            for item in items {
                let item_key = bucket_key(item);
                key.extend_from_slice(&(item_key.len() as u32).to_be_bytes());
                key.extend_from_slice(&item_key);
            }
            key
        }
        EqCoercedBucket::Bytes(bytes) => {
            let mut key = Vec::with_capacity(1 + bytes.len());
            key.push(TAG_BYTES);
            key.extend_from_slice(bytes);
            key
        }
    }
}

#[cfg(test)]
#[path = "key_tests.rs"]
mod tests;
