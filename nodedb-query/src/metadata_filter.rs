// SPDX-License-Identifier: Apache-2.0

//! Evaluation of `MetadataFilter` (nodedb-types) against a document.
//!
//! One evaluator serves every document shape: a field lookup closure
//! resolves top-level fields. Adapters cover JSON documents (shape sync,
//! vector post-filter), field maps (Lite edge properties) and stored
//! property objects (Origin edge properties).
//!
//! Semantics:
//! - `Eq` on a missing field matches only a `Null` value. `Ne` negates `Eq`.
//! - `Gt`/`Gte`/`Lt`/`Lte` are false when the field is missing or null, the
//!   value is null, or the pair has no order.
//! - `In` on a missing field is false. `NotIn` on a missing field is true.
//! - `In` and `NotIn` never admit a present `Null` value. `NotIn` never
//!   admits once its list holds a `Null`: SQL three-valued logic reads a
//!   comparison against `Null` as unknown, never true.
//! - `And([])` is true. `Or([])` is false.
//!
//! Coercion is [`Value::sql_order`], the rule every SQL predicate path uses:
//! - Numbers and decimals compare as numbers. A string reads as a number
//!   against a number. Integer pairs compare exactly.
//! - A typed instant compares with an instant or an ISO-8601 string by
//!   epoch microseconds.
//! - Two strings compare as text bytes. A UUID compares with the text that
//!   spells it.
//! - A bool compares only with a bool.
//! - Any other pair of different kinds is unequal and has no order. So
//!   `{"score": "n/a"}` fails `score > 5`, and an array fails every order.
//!
//! The filter is two-valued: `Ne` and `Not` negate their operand, so an
//! unequal or unordered pair passes them.

use std::borrow::Cow;
use std::cmp::Ordering;
use std::collections::HashMap;
use std::convert::Infallible;

use nodedb_types::Value;
use nodedb_types::filter::MetadataFilter;

/// A stored property object the evaluator cannot read.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PropertyMapError {
    /// The bytes are not one well-formed object: a native tagged object or a
    /// plain MessagePack map.
    #[error("property bytes are not a well-formed MessagePack object")]
    NotAMap,
    /// The map holds `field`, but its value does not decode.
    #[error("property field '{field}' does not decode")]
    Field { field: String },
}

/// Evaluate `filter` against a document whose top-level fields `lookup` resolves.
pub fn matches_metadata_filter_with<'a, F>(lookup: &F, filter: &MetadataFilter) -> bool
where
    F: Fn(&str) -> Option<Cow<'a, Value>>,
{
    let infallible = |name: &str| Ok::<_, Infallible>(lookup(name));
    match try_matches_metadata_filter_with(&infallible, filter) {
        Ok(admitted) => admitted,
        Err(never) => match never {},
    }
}

/// Evaluate `filter` against a document whose top-level fields `lookup`
/// resolves. A lookup error stops evaluation and returns that error.
pub fn try_matches_metadata_filter_with<'a, F, E>(
    lookup: &F,
    filter: &MetadataFilter,
) -> Result<bool, E>
where
    F: Fn(&str) -> Result<Option<Cow<'a, Value>>, E>,
{
    Ok(match filter {
        MetadataFilter::Eq { field, value } => equals(lookup(field)?.as_deref(), value),
        MetadataFilter::Ne { field, value } => !equals(lookup(field)?.as_deref(), value),
        MetadataFilter::Gt { field, value } => {
            ordered(lookup(field)?.as_deref(), value, |o| o == Ordering::Greater)
        }
        MetadataFilter::Gte { field, value } => {
            ordered(lookup(field)?.as_deref(), value, |o| o != Ordering::Less)
        }
        MetadataFilter::Lt { field, value } => {
            ordered(lookup(field)?.as_deref(), value, |o| o == Ordering::Less)
        }
        MetadataFilter::Lte { field, value } => {
            ordered(lookup(field)?.as_deref(), value, |o| o != Ordering::Greater)
        }
        // A present NULL value never matches `IN`, and a NULL in the list
        // never lets `IN` match through it: SQL three-valued logic reads
        // every comparison against NULL as unknown, never true. A missing
        // field stays false (`is_some_and` on `None`), unchanged.
        MetadataFilter::In { field, values } => lookup(field)?.is_some_and(|found| {
            !found.is_null() && values.iter().any(|v| !v.is_null() && filter_eq(&found, v))
        }),
        // A present NULL value never matches `NOT IN`, and a NULL anywhere
        // in the list makes every comparison against that list unknown, so
        // `NOT IN` never admits once the list holds one — even for a missing field.
        MetadataFilter::NotIn { field, values } => {
            !values.iter().any(Value::is_null)
                && lookup(field)?.is_none_or(|found| {
                    !found.is_null() && !values.iter().any(|v| filter_eq(&found, v))
                })
        }
        MetadataFilter::And(children) => {
            for child in children {
                if !try_matches_metadata_filter_with(lookup, child)? {
                    return Ok(false);
                }
            }
            true
        }
        MetadataFilter::Or(children) => {
            for child in children {
                if try_matches_metadata_filter_with(lookup, child)? {
                    return Ok(true);
                }
            }
            false
        }
        MetadataFilter::Not(inner) => !try_matches_metadata_filter_with(lookup, inner)?,
        // `MetadataFilter` is `#[non_exhaustive]`: a variant this evaluator
        // does not know admits nothing.
        _ => false,
    })
}

fn equals(found: Option<&Value>, value: &Value) -> bool {
    match found {
        Some(found) => filter_eq(found, value),
        None => value.is_null(),
    }
}

/// Equality under [`Value::sql_order`]. Two NULLs are equal.
fn filter_eq(a: &Value, b: &Value) -> bool {
    a.eq_coerced(b)
}

fn ordered(found: Option<&Value>, value: &Value, accept: impl Fn(Ordering) -> bool) -> bool {
    found
        .and_then(|found| found.sql_order(value))
        .is_some_and(accept)
}

/// `filter` against a field map (Lite edge properties).
pub fn matches_metadata_fields(fields: &HashMap<String, Value>, filter: &MetadataFilter) -> bool {
    matches_metadata_filter_with(&|name: &str| fields.get(name).map(Cow::Borrowed), filter)
}

/// Every filter of `filters` against a field map. An empty list admits.
pub fn matches_all_fields(fields: &HashMap<String, Value>, filters: &[MetadataFilter]) -> bool {
    filters.iter().all(|f| matches_metadata_fields(fields, f))
}

/// Every filter of `filters` against a stored property object: a native
/// tagged object or a plain-msgpack map, read through
/// [`nodedb_types::ObjectView`]. Decodes only the fields a filter names.
/// Empty bytes evaluate as `{}`. An empty filter list admits without reading
/// `doc`.
///
/// Bytes that are not one well-formed object, and a named field whose value
/// does not decode, are an error: a property map the predicate cannot read
/// is not a map the predicate admitted.
pub fn matches_all_msgpack(
    doc: &[u8],
    filters: &[MetadataFilter],
) -> Result<bool, PropertyMapError> {
    if filters.is_empty() {
        return Ok(true);
    }
    let view = if doc.is_empty() {
        None
    } else {
        Some(nodedb_types::ObjectView::new(doc).map_err(|_| PropertyMapError::NotAMap)?)
    };
    let lookup = |name: &str| -> Result<Option<Cow<'static, Value>>, PropertyMapError> {
        let Some(view) = view else {
            return Ok(None);
        };
        for entry in view.fields() {
            let (key, bytes) = entry.map_err(|_| PropertyMapError::NotAMap)?;
            if key == name {
                return view
                    .decode_value(bytes)
                    .map(|value| Some(Cow::Owned(value)))
                    .map_err(|_| PropertyMapError::Field {
                        field: name.to_owned(),
                    });
            }
        }
        Ok(None)
    };
    for filter in filters {
        if !try_matches_metadata_filter_with(&lookup, filter)? {
            return Ok(false);
        }
    }
    Ok(true)
}

/// `filter` against a JSON document (shape-sync predicates, vector post-filter).
pub fn matches_metadata_filter(doc: &serde_json::Value, filter: &MetadataFilter) -> bool {
    let lookup = |name: &str| doc.get(name).map(|v| Cow::Owned(Value::from(v.clone())));
    matches_metadata_filter_with(&lookup, filter)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::filter::MetadataFilter;
    use nodedb_types::value::Value;
    use serde_json::json;

    fn gt(field: &str, value: Value) -> MetadataFilter {
        MetadataFilter::Gt {
            field: field.into(),
            value,
        }
    }

    fn lt(field: &str, value: Value) -> MetadataFilter {
        MetadataFilter::Lt {
            field: field.into(),
            value,
        }
    }

    fn ne(field: &str, value: Value) -> MetadataFilter {
        MetadataFilter::Ne {
            field: field.into(),
            value,
        }
    }

    #[test]
    fn eq_match() {
        let doc = json!({"status": "active", "age": 25});
        let filter = MetadataFilter::eq("status", "active");
        assert!(matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn eq_no_match() {
        let doc = json!({"status": "inactive"});
        let filter = MetadataFilter::eq("status", "active");
        assert!(!matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn gt_numeric() {
        let doc = json!({"age": 30});
        assert!(matches_metadata_filter(
            &doc,
            &gt("age", Value::Integer(25))
        ));
    }

    #[test]
    fn and_filter() {
        let doc = json!({"status": "active", "age": 30});
        let filter = MetadataFilter::and(vec![
            MetadataFilter::eq("status", "active"),
            gt("age", Value::Integer(25)),
        ]);
        assert!(matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn or_filter() {
        let doc = json!({"status": "inactive", "age": 30});
        let filter = MetadataFilter::or(vec![
            MetadataFilter::eq("status", "active"),
            gt("age", Value::Integer(25)),
        ]);
        assert!(matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn not_filter() {
        let doc = json!({"status": "active"});
        let filter = MetadataFilter::Not(Box::new(MetadataFilter::eq("status", "inactive")));
        assert!(matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn in_filter() {
        let doc = json!({"role": "admin"});
        let filter = MetadataFilter::In {
            field: "role".into(),
            values: vec![Value::from("admin"), Value::from("superadmin")],
        };
        assert!(matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn missing_field() {
        let doc = json!({"name": "Alice"});
        let filter = MetadataFilter::eq("status", "active");
        assert!(!matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn eq_and_ne_on_missing_field_and_null() {
        let doc = json!({"present": null});
        assert!(matches_metadata_filter(
            &doc,
            &MetadataFilter::eq("absent", Value::Null)
        ));
        assert!(matches_metadata_filter(
            &doc,
            &MetadataFilter::eq("present", Value::Null)
        ));
        assert!(!matches_metadata_filter(&doc, &ne("absent", Value::Null)));
        assert!(matches_metadata_filter(
            &doc,
            &ne("absent", Value::from("x"))
        ));
        assert!(!matches_metadata_filter(
            &doc,
            &MetadataFilter::eq("absent", "x")
        ));
    }

    /// A numeric string equals the number it spells. A bool equals only a
    /// bool, never the number 1.
    #[test]
    fn eq_coerces_numeric_strings_but_not_bools() {
        let doc = json!({"n": "5", "flag": true});
        assert!(!matches_metadata_filter(
            &doc,
            &MetadataFilter::eq("n", Value::Integer(5))
        ));
        assert!(!matches_metadata_filter(
            &doc,
            &MetadataFilter::eq("flag", Value::Integer(1))
        ));
        assert!(matches_metadata_filter(
            &doc,
            &MetadataFilter::eq("flag", Value::Bool(true))
        ));
    }

    #[test]
    fn ordered_comparisons_reject_missing_and_null() {
        let doc = json!({"score": null});
        for filter in [
            gt("missing", Value::Integer(0)),
            lt("missing", Value::Integer(100)),
            MetadataFilter::Lte {
                field: "missing".into(),
                value: Value::Integer(100),
            },
            MetadataFilter::Gte {
                field: "missing".into(),
                value: Value::Integer(-100),
            },
            lt("score", Value::Integer(100)),
            gt("score", Value::Integer(-100)),
        ] {
            assert!(!matches_metadata_filter(&doc, &filter), "{filter:?}");
        }
        let doc = json!({"score": 3});
        assert!(!matches_metadata_filter(&doc, &lt("score", Value::Null)));
    }

    /// NaN sorts above every number and equals NaN, as in PostgreSQL.
    #[test]
    fn ordered_comparisons_place_nan_above_every_number() {
        let fields = HashMap::from([("score".to_owned(), Value::Float(f64::NAN))]);
        let nan_gte_nan = MetadataFilter::Gte {
            field: "score".into(),
            value: Value::Float(f64::NAN),
        };
        for filter in [gt("score", Value::Integer(0)), nan_gte_nan] {
            assert!(matches_metadata_fields(&fields, &filter), "{filter:?}");
        }
        let nan_lte_zero = MetadataFilter::Lte {
            field: "score".into(),
            value: Value::Integer(0),
        };
        for filter in [lt("score", Value::Integer(0)), nan_lte_zero] {
            assert!(!matches_metadata_fields(&fields, &filter), "{filter:?}");
        }
    }

    #[test]
    fn in_and_not_in_on_missing_field() {
        let doc = json!({});
        let values = vec![Value::from("a")];
        assert!(!matches_metadata_filter(
            &doc,
            &MetadataFilter::In {
                field: "k".into(),
                values: values.clone(),
            }
        ));
        assert!(matches_metadata_filter(
            &doc,
            &MetadataFilter::NotIn {
                field: "k".into(),
                values,
            }
        ));
    }

    #[test]
    fn in_and_not_in_never_admit_through_a_null() {
        // A present NULL value never matches `IN`, list or no NULL in it.
        let present_null = json!({"w": null});
        assert!(!matches_metadata_filter(
            &present_null,
            &MetadataFilter::In {
                field: "w".into(),
                values: vec![Value::Integer(1), Value::Null],
            }
        ));
        assert!(!matches_metadata_filter(
            &present_null,
            &MetadataFilter::In {
                field: "w".into(),
                values: vec![Value::Integer(1)],
            }
        ));
        // A present NULL value never matches `NOT IN` either.
        assert!(!matches_metadata_filter(
            &present_null,
            &MetadataFilter::NotIn {
                field: "w".into(),
                values: vec![Value::Integer(1)],
            }
        ));
        // A NULL anywhere in the list makes `NOT IN` unknown for a present
        // non-NULL value that matches nothing else in the list.
        let present_five = json!({"w": 5});
        assert!(!matches_metadata_filter(
            &present_five,
            &MetadataFilter::NotIn {
                field: "w".into(),
                values: vec![Value::Integer(1), Value::Null],
            }
        ));
        // A NULL anywhere in the list excludes a missing field as well.
        let missing = json!({});
        assert!(!matches_metadata_filter(
            &missing,
            &MetadataFilter::NotIn {
                field: "w".into(),
                values: vec![Value::Integer(1), Value::Null],
            }
        ));
        // With no NULL in the list, a present non-NULL, non-matching value
        // still admits `NOT IN`.
        assert!(matches_metadata_filter(
            &present_five,
            &MetadataFilter::NotIn {
                field: "w".into(),
                values: vec![Value::Integer(1)],
            }
        ));
        // A present value that matches a non-NULL list member still admits
        // `IN`, NULL elsewhere in the list notwithstanding.
        assert!(matches_metadata_filter(
            &present_five,
            &MetadataFilter::In {
                field: "w".into(),
                values: vec![Value::Integer(5), Value::Null],
            }
        ));
    }

    #[test]
    fn empty_and_admits_empty_or_rejects() {
        let doc = json!({});
        assert!(matches_metadata_filter(
            &doc,
            &MetadataFilter::And(Vec::new())
        ));
        assert!(!matches_metadata_filter(
            &doc,
            &MetadataFilter::Or(Vec::new())
        ));
    }

    #[test]
    fn nested_not() {
        let doc = json!({"score": 9});
        let filter = MetadataFilter::Not(Box::new(MetadataFilter::Not(Box::new(gt(
            "score",
            Value::Integer(5),
        )))));
        assert!(matches_metadata_filter(&doc, &filter));
        let filter = MetadataFilter::Not(Box::new(MetadataFilter::Or(vec![
            lt("score", Value::Integer(5)),
            MetadataFilter::eq("score", Value::Integer(9)),
        ])));
        assert!(!matches_metadata_filter(&doc, &filter));
    }

    #[test]
    fn msgpack_matches_field_map() {
        let fields = HashMap::from([
            ("score".to_owned(), Value::Integer(9)),
            ("kind".to_owned(), Value::from("road")),
            ("closed".to_owned(), Value::Bool(false)),
        ]);
        let bytes = nodedb_types::json_msgpack::value_to_msgpack(&Value::Object(fields.clone()))
            .expect("encode");
        let cases = [
            vec![gt("score", Value::Integer(5))],
            vec![lt("score", Value::Integer(5))],
            vec![
                MetadataFilter::In {
                    field: "kind".into(),
                    values: vec![Value::from("road"), Value::from("rail")],
                },
                MetadataFilter::Not(Box::new(MetadataFilter::eq("closed", true))),
            ],
            vec![MetadataFilter::eq("missing", Value::Null)],
            vec![lt("missing", Value::Integer(5))],
            Vec::new(),
        ];
        for filters in cases {
            assert_eq!(
                matches_all_msgpack(&bytes, &filters),
                Ok(matches_all_fields(&fields, &filters)),
                "{filters:?}"
            );
        }
    }

    /// A native tagged object filters on its typed values: a Decimal compares
    /// as a number, a UUID as text.
    #[test]
    fn a_native_object_filters_on_its_typed_values() {
        let id = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
        let fields = HashMap::from([
            (
                "price".to_owned(),
                Value::Decimal("12.50".parse().expect("decimal")),
            ),
            ("id".to_owned(), id.clone()),
        ]);
        let bytes = zerompk::to_msgpack_vec(&Value::Object(fields)).expect("encode");
        assert_eq!(
            matches_all_msgpack(&bytes, &[gt("price", Value::Integer(12))]),
            Ok(true)
        );
        assert_eq!(
            matches_all_msgpack(&bytes, &[gt("price", Value::Integer(13))]),
            Ok(false)
        );
        assert_eq!(
            matches_all_msgpack(&bytes, &[MetadataFilter::eq("id", id)]),
            Ok(true)
        );
    }

    #[test]
    fn empty_msgpack_evaluates_as_empty_object() {
        assert_eq!(
            matches_all_msgpack(&[], &[MetadataFilter::eq("missing", Value::Null)]),
            Ok(true)
        );
        assert_eq!(
            matches_all_msgpack(&[], &[lt("score", Value::Integer(5))]),
            Ok(false)
        );
        assert_eq!(matches_all_msgpack(&[], &[]), Ok(true));
    }

    /// `{"score": 9}` with the value's tag replaced by the reserved `0xc1`.
    fn corrupt_score_map() -> Vec<u8> {
        let mut bytes =
            nodedb_types::json_msgpack::json_to_msgpack(&json!({"score": 9})).expect("encode");
        let last = bytes.len() - 1;
        bytes[last] = 0xc1;
        bytes
    }

    #[test]
    fn a_named_field_that_does_not_decode_is_an_error() {
        let bytes = corrupt_score_map();
        let result = matches_all_msgpack(&bytes, &[gt("score", Value::Integer(5))]);
        assert!(result.is_err(), "{result:?}");
        assert_eq!(
            matches_all_msgpack(&bytes, &[]),
            Ok(true),
            "no filter reads nothing"
        );
    }

    #[test]
    fn bytes_that_are_not_a_map_are_an_error() {
        let list = nodedb_types::json_msgpack::json_to_msgpack(&json!([1, 2])).expect("encode");
        assert_eq!(
            matches_all_msgpack(&list, &[MetadataFilter::eq("k", Value::Null)]),
            Err(PropertyMapError::NotAMap)
        );
        // A map header that claims more entries than the bytes hold.
        assert_eq!(
            matches_all_msgpack(&[0x82, 0xa1, b'k', 0x01], &[gt("k", Value::Integer(0))]),
            Err(PropertyMapError::NotAMap)
        );
    }

    #[test]
    fn integers_past_two_pow_53_filter_exactly() {
        let fields = HashMap::from([("ts".to_owned(), Value::Integer(9_007_199_254_740_993))]);
        let at = Value::Integer(9_007_199_254_740_992);
        assert!(!matches_metadata_fields(
            &fields,
            &MetadataFilter::eq("ts", at.clone())
        ));
        assert!(matches_metadata_fields(&fields, &gt("ts", at.clone())));
        assert!(!matches_metadata_fields(&fields, &lt("ts", at)));
    }

    /// Each pair of different kinds outside the coercions has no order.
    #[test]
    fn ordered_comparisons_across_kinds_are_unordered() {
        let fields = HashMap::from([
            ("text".to_owned(), Value::from("n/a")),
            ("list".to_owned(), Value::Array(vec![Value::Integer(9)])),
            ("num".to_owned(), Value::Integer(9)),
            (
                "obj".to_owned(),
                Value::Object(HashMap::from([("a".to_owned(), Value::Integer(1))])),
            ),
            ("flag".to_owned(), Value::Bool(true)),
        ]);
        let unordered = [
            ("text", Value::Integer(5)),
            ("list", Value::Integer(5)),
            ("num", Value::from("abc")),
            ("num", Value::Array(vec![Value::Integer(1)])),
            ("obj", Value::Integer(0)),
            ("obj", Value::from("a")),
            ("list", Value::from("a")),
            ("flag", Value::from("yes")),
        ];
        for (field, value) in unordered {
            for filter in [
                gt(field, value.clone()),
                lt(field, value.clone()),
                MetadataFilter::Gte {
                    field: field.into(),
                    value: value.clone(),
                },
                MetadataFilter::Lte {
                    field: field.into(),
                    value: value.clone(),
                },
            ] {
                assert!(!matches_metadata_fields(&fields, &filter), "{filter:?}");
            }
        }
    }

    /// The readings order the same pairs that compare equal. A bool reads
    /// as no number.
    #[test]
    fn coerced_kinds_order_and_compare_alike() {
        let fields = HashMap::from([
            ("n".to_owned(), Value::from("10")),
            ("flag".to_owned(), Value::Bool(true)),
            ("name".to_owned(), Value::from("bob")),
            (
                "id".to_owned(),
                Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into()),
            ),
        ]);
        assert!(!matches_metadata_fields(
            &fields,
            &gt("n", Value::Integer(9))
        ));
        assert!(!matches_metadata_fields(
            &fields,
            &MetadataFilter::eq("n", Value::Integer(10))
        ));
        assert!(!matches_metadata_fields(
            &fields,
            &gt("flag", Value::Integer(0))
        ));
        assert!(!matches_metadata_fields(
            &fields,
            &MetadataFilter::eq("flag", Value::Integer(1))
        ));
        assert!(matches_metadata_fields(
            &fields,
            &gt("flag", Value::Bool(false))
        ));
        assert!(matches_metadata_fields(
            &fields,
            &gt("name", Value::from("alice"))
        ));
        assert!(matches_metadata_fields(
            &fields,
            &lt("name", Value::from("carol"))
        ));
        let id = Value::from("550e8400-e29b-41d4-a716-446655440000");
        assert!(matches_metadata_fields(
            &fields,
            &MetadataFilter::eq("id", id.clone())
        ));
        assert!(matches_metadata_fields(
            &fields,
            &MetadataFilter::Gte {
                field: "id".into(),
                value: id,
            }
        ));
    }

    #[test]
    fn a_non_numeric_string_fails_a_numeric_order_over_msgpack() {
        let bytes =
            nodedb_types::json_msgpack::json_to_msgpack(&json!({"score": "n/a"})).expect("encode");
        assert_eq!(
            matches_all_msgpack(&bytes, &[gt("score", Value::Integer(5))]),
            Ok(false)
        );
        assert_eq!(
            matches_all_msgpack(&bytes, &[lt("score", Value::Integer(5))]),
            Ok(false)
        );
    }

    /// Pinning invariant: MetadataFilter keeps its own two-valued NULL rules
    /// (`Eq NULL` matches a missing field, `Ne` and `Not` negate two-valued
    /// booleans), independent of SQL three-valued logic in `crate::truth`.
    #[test]
    fn pinning_metadata_filter_keeps_two_valued_null_rules() {
        let missing_doc = HashMap::from([("other".to_owned(), Value::Integer(1))]);
        let null_doc = HashMap::from([("k".to_owned(), Value::Null)]);
        let eq_null = MetadataFilter::eq("k", Value::Null);
        let ne_null = ne("k", Value::Null);
        let not_gt = MetadataFilter::Not(Box::new(gt("k", Value::Integer(5))));

        assert!(matches_metadata_fields(&missing_doc, &eq_null));
        assert!(matches_metadata_fields(&null_doc, &eq_null));
        assert!(!matches_metadata_fields(&missing_doc, &ne_null));
        assert!(!matches_metadata_fields(&null_doc, &ne_null));
        assert!(matches_metadata_fields(&missing_doc, &not_gt));
        assert!(matches_metadata_fields(&null_doc, &not_gt));
        assert!(matches_metadata_fields(
            &missing_doc,
            &ne("k", Value::Integer(5))
        ));
    }
}
