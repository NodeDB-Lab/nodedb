use super::*;
use crate::engine::timeseries::columnar_memtable::Cells;

#[test]
fn symbol_cells_resolve_through_their_own_dictionary() {
    let mut first = SymbolDictionary::new();
    first.resolve("a", 10);
    first.resolve("b", 10);
    let mut second = SymbolDictionary::new();
    second.resolve("b", 10);
    second.resolve("a", 10);
    let ids = ColumnData::Symbol(vec![0, 1]);
    assert_eq!(
        GroupCell::of(Some(&ids), Some(&first), 0),
        GroupCell::Text("a".into())
    );
    assert_eq!(
        GroupCell::of(Some(&ids), Some(&second), 0),
        GroupCell::Text("b".into())
    );
}

#[test]
fn null_symbol_and_absent_column_are_null() {
    let dict = SymbolDictionary::new();
    let ids = ColumnData::Symbol(vec![u32::MAX]);
    assert_eq!(GroupCell::of(Some(&ids), Some(&dict), 0), GroupCell::Null);
    assert_eq!(GroupCell::of(None, None, 0), GroupCell::Null);
}

#[test]
fn integer_and_float_cells_key_by_value() {
    let ints = ColumnData::Int64(vec![7, 9].into());
    assert_eq!(GroupCell::of(Some(&ints), None, 1), GroupCell::Int(9));
    let floats = ColumnData::Float64(vec![1.5].into());
    assert_eq!(
        GroupCell::of(Some(&floats), None, 0).to_value(),
        Value::Float(1.5)
    );
    assert_eq!(GroupCell::of(Some(&floats), None, 1), GroupCell::Null);
}

/// A decimal key is one group across scales and shows the scale it was
/// first seen with.
#[test]
fn decimal_key_keeps_its_first_seen_scale() {
    let dec = |t: &str| rust_decimal::Decimal::from_str_exact(t).expect("decimal");
    let first = GroupCell::decimal(dec("1.50"));
    let later = GroupCell::decimal(dec("1.5"));
    assert_eq!(first, later);
    let hash = |cell: &GroupCell| {
        use std::hash::{Hash, Hasher};
        let mut h = std::collections::hash_map::DefaultHasher::new();
        cell.hash(&mut h);
        h.finish()
    };
    assert_eq!(hash(&first), hash(&later));
    assert_eq!(first.cmp(&later), std::cmp::Ordering::Equal);
    let mut groups = std::collections::HashMap::new();
    groups.entry(vec![first.clone()]).or_insert(0u32);
    *groups.entry(vec![later]).or_insert(0) += 1;
    assert_eq!(groups.len(), 1);
    let (key, _) = groups.iter().next().expect("one group");
    let Value::Decimal(shown) = key[0].to_value() else {
        panic!("a decimal key shows a Decimal");
    };
    assert_eq!(shown.to_string(), "1.50");
    let column = ColumnData::Decimal(vec![Some(dec("2.500"))]);
    let Value::Decimal(shown) = GroupCell::of(Some(&column), None, 0).to_value() else {
        panic!("a decimal key shows a Decimal");
    };
    assert_eq!(shown.to_string(), "2.500");
    let bytes = zerompk::to_msgpack_vec(&first).expect("encode");
    let back: GroupCell = zerompk::from_msgpack(&bytes).expect("decode");
    assert_eq!(back, first);
    assert_eq!(back.to_value(), first.to_value());
}

/// A NULL number keys as NULL, apart from `0`, and every NaN is one key apart
/// from NULL. Rejects `Int(0)` for a NULL integer.
///
/// Mutation: read `v.values().get(row)` in `GroupCell::of`.
#[test]
fn a_null_number_keys_as_null_and_a_nan_as_a_value() {
    let ints = ColumnData::Int64(Cells::nulls(1));
    assert_eq!(GroupCell::of(Some(&ints), None, 0), GroupCell::Null);
    let other_nan = f64::from_bits(f64::NAN.to_bits() | 3);
    let floats = ColumnData::Float64(vec![f64::NAN, other_nan].into());
    let first = GroupCell::of(Some(&floats), None, 0);
    assert_ne!(first, GroupCell::Null);
    assert_eq!(first, GroupCell::of(Some(&floats), None, 1));
}
