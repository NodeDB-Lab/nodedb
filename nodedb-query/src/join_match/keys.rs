// SPDX-License-Identifier: Apache-2.0

//! The bucket keys an equality join files and probes a row under.
//!
//! A join matches two rows when every key column pair is equal under
//! [`Value::sql_order`]. That equality is not transitive across kinds:
//! `'5' = 5` and `'5.0' = 5`, but `'5' <> '5.0'`. So no single key is exact.
//! A row files under every bucket of its key values, a probe reads every
//! bucket of its own, and each candidate is confirmed with `sql_order`.
//!
//! Bound: a column value has at most 3 buckets, one per text reading (see
//! [`Value::eq_coerced_buckets`]). A row of `k` key columns has at most
//! `3^k` keys. The readings are disjoint, so a row has one key in practice.

use std::cmp::Ordering;
use std::hash::Hasher;

use nodedb_types::Value;
use nodedb_types::value::coerce::EqCoercedBucket;

/// Most buckets one column value files under.
pub const MAX_BUCKETS_PER_VALUE: usize = 3;

/// One row's bucket key: one bucket per key column.
pub type JoinKey = Vec<EqCoercedBucket>;

/// The buckets `value` files under. Empty for NULL and for a value that
/// equals nothing.
pub fn join_bucket_keys(value: &Value) -> Vec<EqCoercedBucket> {
    value.eq_coerced_buckets()
}

/// Every key a row with key values `values` files under: the cross product
/// of each column's buckets. Empty when some column has no bucket, so the
/// row matches no row.
pub fn join_row_keys(values: &[Value]) -> Vec<JoinKey> {
    let mut keys: Vec<JoinKey> = vec![Vec::with_capacity(values.len())];
    for value in values {
        let buckets = join_bucket_keys(value);
        if buckets.is_empty() {
            return Vec::new();
        }
        let mut next = Vec::with_capacity(keys.len() * buckets.len());
        for key in &keys {
            for bucket in &buckets {
                let mut extended = key.clone();
                extended.push(bucket.clone());
                next.push(extended);
            }
        }
        keys = next;
    }
    keys
}

/// Buffers [`for_each_row_key`] reuses across rows.
#[derive(Debug, Default)]
pub struct KeyScratch {
    buckets: Vec<EqCoercedBucket>,
    /// End of each column's buckets in `buckets`.
    ends: Vec<usize>,
    /// The bucket each column is at in the current key.
    counters: Vec<usize>,
    key: JoinKey,
}

/// Visit every key a row with key values `values` files under, the keys
/// [`join_row_keys`] returns, in the same order. A row with a column that has
/// no bucket visits none. A row with one bucket per column, the usual case,
/// reads no allocation beyond the buckets themselves.
pub fn for_each_row_key<'a>(
    values: impl IntoIterator<Item = &'a Value>,
    scratch: &mut KeyScratch,
    mut visit: impl FnMut(&JoinKey),
) {
    let KeyScratch {
        buckets,
        ends,
        counters,
        key,
    } = scratch;
    buckets.clear();
    ends.clear();
    for value in values {
        let start = buckets.len();
        value.push_eq_coerced_buckets(buckets);
        if buckets.len() == start {
            return;
        }
        ends.push(buckets.len());
    }
    if buckets.len() == ends.len() {
        key.clear();
        key.append(buckets);
        visit(&*key);
        return;
    }
    counters.clear();
    counters.resize(ends.len(), 0);
    loop {
        key.clear();
        key.extend(
            counters
                .iter()
                .enumerate()
                .filter_map(|(column, &at)| buckets.get(column_start(ends, column) + at).cloned()),
        );
        visit(&*key);
        let mut column = ends.len();
        loop {
            let Some(previous) = column.checked_sub(1) else {
                return;
            };
            column = previous;
            let (Some(at), Some(&end)) = (counters.get_mut(column), ends.get(column)) else {
                return;
            };
            *at += 1;
            if column_start(ends, column) + *at < end {
                break;
            }
            *at = 0;
        }
    }
}

/// Where column `column`'s buckets start, given each column's end.
fn column_start(ends: &[usize], column: usize) -> usize {
    column
        .checked_sub(1)
        .and_then(|previous| ends.get(previous).copied())
        .unwrap_or(0)
}

/// Whether two key tuples match: every column pair orders `Equal` under
/// `sql_order`. A NULL or incomparable pair matches nothing.
pub fn join_values_match(a: &[Value], b: &[Value]) -> bool {
    a.len() == b.len()
        && a.iter()
            .zip(b)
            .all(|(x, y)| x.sql_order(y) == Some(Ordering::Equal))
}

/// The one bucket a row routes and sorts by: each column's
/// [`Value::eq_coerced_bucket`]. Two equal values share it, because a
/// string's readings are disjoint and its bucket is its one reading. `None`
/// when some column has no bucket: the row matches no row.
pub fn join_route_key(values: &[Value]) -> Option<JoinKey> {
    values.iter().map(Value::eq_coerced_bucket).collect()
}

/// Feed `key` to `hasher` as fixed bytes, so every process and node hashes
/// one key alike.
pub fn hash_join_key<H: Hasher>(hasher: &mut H, key: Option<&[EqCoercedBucket]>) {
    match key {
        None => hasher.write_u8(0),
        Some(buckets) => {
            hasher.write_u8(1);
            hasher.write_usize(buckets.len());
            for bucket in buckets {
                hash_bucket(hasher, bucket);
            }
        }
    }
}

/// [`hash_join_key`] over a route key read one column at a time: `read(i)`
/// returns column `i`'s bucket, `None` for a column with none. Every column is
/// read, so a read error surfaces whatever the other columns hold. The bytes
/// fed to `hasher` equal `hash_join_key` over the collected key.
pub fn hash_join_key_from<H: Hasher + Clone, E>(
    hasher: &mut H,
    columns: usize,
    mut read: impl FnMut(usize) -> Result<Option<EqCoercedBucket>, E>,
) -> Result<(), E> {
    let mut routed = hasher.clone();
    routed.write_u8(1);
    routed.write_usize(columns);
    let mut routable = true;
    for column in 0..columns {
        match read(column)? {
            Some(bucket) if routable => hash_bucket(&mut routed, &bucket),
            Some(_) => {}
            None => routable = false,
        }
    }
    if routable {
        *hasher = routed;
    } else {
        hasher.write_u8(0);
    }
    Ok(())
}

fn hash_bucket<H: Hasher>(hasher: &mut H, bucket: &EqCoercedBucket) {
    match bucket {
        EqCoercedBucket::Bool(b) => {
            hasher.write_u8(1);
            hasher.write_u8(u8::from(*b));
        }
        EqCoercedBucket::Number(bits) => {
            hasher.write_u8(2);
            hasher.write_u64(*bits);
        }
        EqCoercedBucket::Instant(micros) => {
            hasher.write_u8(3);
            hasher.write_i64(*micros);
        }
        EqCoercedBucket::Text(text) => {
            hasher.write_u8(4);
            hasher.write_usize(text.len());
            hasher.write(text.as_bytes());
        }
        EqCoercedBucket::Cell => hasher.write_u8(5),
        EqCoercedBucket::Duration(micros) => {
            hasher.write_u8(6);
            hasher.write_i64(*micros);
        }
        EqCoercedBucket::Array(items) => {
            hasher.write_u8(7);
            hasher.write_usize(items.len());
            for item in items {
                hash_bucket(hasher, item);
            }
        }
        EqCoercedBucket::Bytes(bytes) => {
            hasher.write_u8(8);
            hasher.write_usize(bytes.len());
            hasher.write(bytes);
        }
    }
}

/// A total order of route keys, for a sort-merge join. Rows with equal
/// route keys are adjacent once sorted. A number orders by its value, so a
/// numeric column sorts as its values do.
pub fn join_key_order(a: &[EqCoercedBucket], b: &[EqCoercedBucket]) -> Ordering {
    a.iter()
        .zip(b)
        .map(|(x, y)| bucket_order(x, y))
        .find(|order| order.is_ne())
        .unwrap_or_else(|| a.len().cmp(&b.len()))
}

fn bucket_rank(bucket: &EqCoercedBucket) -> u8 {
    match bucket {
        EqCoercedBucket::Bool(_) => 0,
        EqCoercedBucket::Number(_) => 1,
        EqCoercedBucket::Instant(_) => 2,
        EqCoercedBucket::Duration(_) => 3,
        EqCoercedBucket::Text(_) => 4,
        EqCoercedBucket::Bytes(_) => 5,
        EqCoercedBucket::Array(_) => 6,
        EqCoercedBucket::Cell => 7,
    }
}

fn bucket_order(a: &EqCoercedBucket, b: &EqCoercedBucket) -> Ordering {
    let by_kind = bucket_rank(a).cmp(&bucket_rank(b));
    if by_kind.is_ne() {
        return by_kind;
    }
    // Equal ranks mean one kind, so a pair reaches exactly one arm below.
    match (a, b) {
        (EqCoercedBucket::Bool(x), EqCoercedBucket::Bool(y)) => x.cmp(y),
        (EqCoercedBucket::Number(x), EqCoercedBucket::Number(y)) => {
            f64::from_bits(*x).total_cmp(&f64::from_bits(*y))
        }
        (EqCoercedBucket::Instant(x), EqCoercedBucket::Instant(y))
        | (EqCoercedBucket::Duration(x), EqCoercedBucket::Duration(y)) => x.cmp(y),
        (EqCoercedBucket::Text(x), EqCoercedBucket::Text(y)) => x.cmp(y),
        (EqCoercedBucket::Bytes(x), EqCoercedBucket::Bytes(y)) => x.cmp(y),
        (EqCoercedBucket::Array(x), EqCoercedBucket::Array(y)) => join_key_order(x, y),
        (EqCoercedBucket::Cell, EqCoercedBucket::Cell) => Ordering::Equal,
        // A pair of unequal ranks returned above. Naming every kind here
        // makes a new kind a compile error until it has its own arm.
        (
            EqCoercedBucket::Bool(_)
            | EqCoercedBucket::Number(_)
            | EqCoercedBucket::Instant(_)
            | EqCoercedBucket::Duration(_)
            | EqCoercedBucket::Text(_)
            | EqCoercedBucket::Bytes(_)
            | EqCoercedBucket::Array(_)
            | EqCoercedBucket::Cell,
            _,
        ) => Ordering::Equal,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &str) -> Value {
        Value::String(s.into())
    }

    #[test]
    fn text_files_under_its_reading_and_a_probe_finds_every_equal_value() {
        let five = join_row_keys(&[Value::Integer(5)]);
        assert_ne!(join_row_keys(&[text("5")]), five);
        assert_ne!(join_row_keys(&[text("5.0")]), five);
        assert_eq!(
            join_row_keys(&[Value::Decimal("5.00".parse().expect("d"))]),
            five
        );
        assert_ne!(join_row_keys(&[text("abc")]), five);
        assert!(join_row_keys(&[Value::Null]).is_empty());
        assert!(join_row_keys(&[Value::Integer(1), Value::Null]).is_empty());
    }

    #[test]
    fn a_shared_bucket_is_confirmed_by_sql_order() {
        assert!(!join_values_match(&[text("5")], &[Value::Integer(5)]));
        assert!(!join_values_match(&[text("5.0")], &[Value::Integer(5)]));
        assert!(!join_values_match(&[text("5")], &[text("5.0")]));
        assert!(!join_values_match(&[Value::Null], &[Value::Null]));
        assert!(join_values_match(
            &[Value::Integer(1), text("a")],
            &[Value::Float(1.0), text("a")]
        ));
    }

    #[test]
    fn equal_values_route_alike() {
        let route = |v: Value| {
            let mut hasher = std::hash::DefaultHasher::new();
            hash_join_key(&mut hasher, join_route_key(&[v]).as_deref());
            hasher.finish()
        };
        assert_ne!(route(text("5")), route(Value::Integer(5)));
        assert_eq!(route(Value::Integer(5)), route(Value::Float(5.0)));
        assert_ne!(route(text("abc")), route(Value::Integer(5)));
    }

    #[test]
    fn route_keys_order_numbers_by_value() {
        let key = |v: Value| join_route_key(&[v]).expect("key");
        assert!(join_key_order(&key(Value::Integer(-2)), &key(Value::Integer(1))).is_lt());
        assert!(join_key_order(&key(Value::Integer(10)), &key(Value::Float(9.5))).is_gt());
        assert!(join_key_order(&key(Value::Integer(5)), &key(Value::Float(5.0))).is_eq());
    }

    #[test]
    fn for_each_row_key_visits_the_keys_join_row_keys_returns() {
        let mut scratch = KeyScratch::default();
        for row in [
            vec![],
            vec![Value::Integer(5)],
            vec![text("5"), text("abc"), Value::Bool(true)],
            vec![Value::Integer(1), Value::Null],
            vec![text("abc"), Value::Null, Value::Integer(2)],
        ] {
            let mut seen = Vec::new();
            for_each_row_key(&row, &mut scratch, |key| seen.push(key.clone()));
            assert_eq!(seen, join_row_keys(&row), "{row:?}");
        }
    }
}
