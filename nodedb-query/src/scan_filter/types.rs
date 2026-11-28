// SPDX-License-Identifier: Apache-2.0

//! `ScanFilter` record, its wire codec, and per-row evaluation against a
//! `nodedb_types::Value` document.

use crate::expr::{EvalError, SqlExpr};

use super::like;
use super::op::FilterOp;

/// A single filter predicate for document scan evaluation.
///
/// Supports simple comparison operators (eq, ne, gt, gte, lt, lte, contains,
/// is_null, is_not_null), disjunctive groups via the `"or"` operator, and
/// full SqlExpr predicates via `FilterOp::Expr` for anything the planner
/// cannot reduce to a simple `(field, op, value)` — scalar functions in
/// WHERE, non-literal IN lists, column arithmetic, `NOT(...)`, etc.
///
/// OR representation: `{"op": "or", "clauses": [[filter1, filter2], [filter3]]}`
/// means `(filter1 AND filter2) OR filter3`. Each clause is an AND-group;
/// the document matches if ANY clause group fully matches.
///
/// Wire form (zerompk): `[field, op_name, value, clauses, expr]`. `op_name`
/// is the `FilterOp::as_str` tag and decodes through `FilterOp::parse`, so
/// an unknown name is a decode error. `value` is the tagged
/// `nodedb_types::Value` encoding, the same form `SqlExpr::Literal` uses:
/// every variant, including `DateTime` / `NaiveDateTime` / `Bytes` /
/// `Decimal`, arrives typed. The serde derive is a JSON rendering; it never
/// crosses the bridge.
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct ScanFilter {
    #[serde(default)]
    pub field: String,
    pub op: FilterOp,
    #[serde(default)]
    pub value: nodedb_types::Value,
    /// Disjunctive clause groups for OR predicates.
    /// Each inner Vec is an AND-group. The document matches if ANY group matches.
    #[serde(default)]
    pub clauses: Vec<Vec<ScanFilter>>,
    /// Expression predicate payload. Only meaningful when `op == FilterOp::Expr`;
    /// must be `None` for every other operator.
    #[serde(default)]
    pub expr: Option<SqlExpr>,
}

impl ScanFilter {
    /// The stored fields `filters` read, each once. A dotted path names its
    /// top-level field as well as the path, so a row that keeps only these
    /// fields still answers the filters.
    pub fn referenced_fields(filters: &[ScanFilter]) -> Vec<String> {
        let mut fields = Vec::new();
        for filter in filters {
            filter.collect_fields(&mut fields);
        }
        fields
    }

    fn collect_fields(&self, fields: &mut Vec<String>) {
        let mut add = |name: &str| {
            if !name.is_empty() && !fields.iter().any(|f| f == name) {
                fields.push(name.to_owned());
            }
        };
        add(&self.field);
        if let Some((top, _)) = self.field.split_once('.') {
            add(top);
        }
        if let Some(expr) = &self.expr {
            for column in crate::expr_parse::referenced_columns(expr) {
                add(&column);
            }
        }
        for group in &self.clauses {
            for clause in group {
                clause.collect_fields(fields);
            }
        }
    }
}

impl zerompk::ToMessagePack for ScanFilter {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_array_len(5)?;
        self.field.write(writer)?;
        writer.write_string(self.op.as_str())?;
        self.value.write(writer)?;
        self.clauses.write(writer)?;
        self.expr.write(writer)
    }
}

impl<'a> zerompk::FromMessagePack<'a> for ScanFilter {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        reader.check_array_len(5)?;
        let field = String::read(reader)?;
        let op = FilterOp::parse(&reader.read_string()?)?;
        let value = nodedb_types::Value::read(reader)?;
        let clauses = Vec::<Vec<ScanFilter>>::read(reader)?;
        let expr = Option::<SqlExpr>::read(reader)?;
        Ok(Self {
            field,
            op,
            value,
            clauses,
            expr,
        })
    }
}

impl ScanFilter {
    /// Evaluate an AND-group of filters, short-circuiting on the first
    /// `false` or the first evaluation error — same semantics as
    /// `group.iter().all(|f| f.matches_value(doc))` had before filter
    /// evaluation could fail. `pub` so the many call
    /// sites across the `nodedb` crate that would otherwise write
    /// `filters.iter().all(|f| f.matches_value(doc))` have a drop-in
    /// replacement instead of each hand-rolling the same short-circuit loop.
    pub fn all_match_value(
        group: &[ScanFilter],
        doc: &nodedb_types::Value,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        for f in group {
            if !f.matches_value(doc, crs)? {
                return Ok(false);
            }
        }
        Ok(true)
    }

    /// Evaluate this filter against a `nodedb_types::Value` document.
    ///
    /// Same semantics as `matches()` but operates on the native Value type
    /// instead of serde_json::Value, avoiding lossy JSON roundtrips.
    ///
    /// Returns `Err(EvalError::DivisionByZero)` when the filter is (or
    /// contains, via an `OR` group) a `FilterOp::Expr` predicate whose
    /// expression divides or takes a modulus by zero.
    /// This is the deliberate WHERE-clause behavior: a predicate like
    /// `10 / denom > 1` must fail the whole query with SQLSTATE `22012`,
    /// matching Postgres, rather than evaluate to `Value::Null`/`false`
    /// (silently filtering the row out) when `denom` is `0`.
    ///
    /// Geo functions in an expression filter resolve SRIDs through `crs`.
    pub fn matches_value(
        &self,
        doc: &nodedb_types::Value,
        crs: &nodedb_crs::CrsContext<'_>,
    ) -> Result<bool, EvalError> {
        match self.op {
            FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => return Ok(true),
            FilterOp::Or => {
                for clause in &self.clauses {
                    if Self::all_match_value(clause, doc, crs)? {
                        return Ok(true);
                    }
                }
                return Ok(false);
            }
            FilterOp::Expr => {
                return match &self.expr {
                    Some(expr) => Ok(crate::value_ops::is_truthy(&expr.eval(doc, crs)?)),
                    None => Ok(false),
                };
            }
            FilterOp::Eq
            | FilterOp::Ne
            | FilterOp::Gt
            | FilterOp::Gte
            | FilterOp::Lt
            | FilterOp::Lte
            | FilterOp::Contains
            | FilterOp::Like
            | FilterOp::NotLike
            | FilterOp::Ilike
            | FilterOp::NotIlike
            | FilterOp::In
            | FilterOp::NotIn
            | FilterOp::IsNull
            | FilterOp::IsNotNull
            | FilterOp::ArrayContains
            | FilterOp::ArrayContainsAll
            | FilterOp::ArrayOverlap
            | FilterOp::GtColumn
            | FilterOp::GteColumn
            | FilterOp::LtColumn
            | FilterOp::LteColumn
            | FilterOp::EqColumn
            | FilterOp::NeColumn => {}
        }

        // A bare name also reaches a qualified field (`amount` reads
        // `orders.amount`), as the binary matcher's suffix lookup does. The
        // field reads as absent, and so NULL, only when neither exists.
        let field_val = match doc
            .get(&self.field)
            .or_else(|| field_by_suffix(doc, &self.field))
        {
            Some(v) => v,
            None => return Ok(self.op == FilterOp::IsNull),
        };

        Ok(match self.op {
            FilterOp::MatchAll | FilterOp::Exists | FilterOp::NotExists => true,
            FilterOp::Or | FilterOp::Expr => false,
            FilterOp::Eq
            | FilterOp::Ne
            | FilterOp::Gt
            | FilterOp::Gte
            | FilterOp::Lt
            | FilterOp::Lte => order_passes(self.op, field_val.sql_order(&self.value)),
            FilterOp::Contains => {
                if let (Some(s), Some(pattern)) = (field_val.as_str(), self.value.as_str()) {
                    s.contains(pattern)
                } else {
                    false
                }
            }
            FilterOp::Like => {
                if let (Some(s), Some(pattern)) = (field_val.as_str(), self.value.as_str()) {
                    like::sql_like_match(s, pattern, false)
                } else {
                    false
                }
            }
            FilterOp::NotLike => {
                if let (Some(s), Some(pattern)) = (field_val.as_str(), self.value.as_str()) {
                    !like::sql_like_match(s, pattern, false)
                } else {
                    false
                }
            }
            FilterOp::Ilike => {
                if let (Some(s), Some(pattern)) = (field_val.as_str(), self.value.as_str()) {
                    like::sql_like_match(s, pattern, true)
                } else {
                    false
                }
            }
            FilterOp::NotIlike => {
                if let (Some(s), Some(pattern)) = (field_val.as_str(), self.value.as_str()) {
                    !like::sql_like_match(s, pattern, true)
                } else {
                    false
                }
            }
            FilterOp::In => {
                if let Some(mut iter) = self.value.as_array_iter() {
                    iter.any(|v| sql_eq(v, field_val))
                } else {
                    false
                }
            }
            FilterOp::NotIn => not_in(&self.value, |v| field_val.sql_order(v), field_val.is_null()),
            FilterOp::IsNull => field_val.is_null(),
            FilterOp::IsNotNull => !field_val.is_null(),
            FilterOp::ArrayContains => {
                if let Some(arr) = field_val.as_array() {
                    arr.iter().any(|v| sql_eq(&self.value, v))
                } else {
                    false
                }
            }
            FilterOp::ArrayContainsAll => {
                if let (Some(field_arr), Some(mut needles)) =
                    (field_val.as_array(), self.value.as_array_iter())
                {
                    needles.all(|needle| field_arr.iter().any(|v| sql_eq(needle, v)))
                } else {
                    false
                }
            }
            FilterOp::ArrayOverlap => {
                if let (Some(field_arr), Some(mut needles)) =
                    (field_val.as_array(), self.value.as_array_iter())
                {
                    needles.any(|needle| field_arr.iter().any(|v| sql_eq(needle, v)))
                } else {
                    false
                }
            }
            FilterOp::GtColumn
            | FilterOp::GteColumn
            | FilterOp::LtColumn
            | FilterOp::LteColumn
            | FilterOp::EqColumn
            | FilterOp::NeColumn => {
                let other_col = match &self.value {
                    nodedb_types::Value::String(s) => s.as_str(),
                    _ => return Ok(false),
                };
                let other_val = match doc
                    .get(other_col)
                    .or_else(|| field_by_suffix(doc, other_col))
                {
                    Some(v) => v,
                    None => return Ok(false),
                };
                column_compare(self.op, field_val, other_val)
            }
        })
    }
}

/// SQL `a = b` as a filter decides it: true only when
/// [`nodedb_types::Value::sql_order`] orders the pair `Equal`. NULL or an
/// incomparable pair is unknown, so the row does not pass.
pub(crate) fn sql_eq(a: &nodedb_types::Value, b: &nodedb_types::Value) -> bool {
    a.sql_order(b) == Some(std::cmp::Ordering::Equal)
}

/// Whether a comparison operator passes for a pair ordered `order`. `None`
/// is NULL or incomparable: the predicate is unknown, so the row does not
/// pass. `<>` passes only for an ordered, unequal pair.
pub(crate) fn order_passes(op: FilterOp, order: Option<std::cmp::Ordering>) -> bool {
    use std::cmp::Ordering;
    let Some(order) = order else {
        return false;
    };
    match op {
        FilterOp::Eq | FilterOp::EqColumn => order == Ordering::Equal,
        FilterOp::Ne | FilterOp::NeColumn => order != Ordering::Equal,
        FilterOp::Gt | FilterOp::GtColumn => order == Ordering::Greater,
        FilterOp::Gte | FilterOp::GteColumn => order != Ordering::Less,
        FilterOp::Lt | FilterOp::LtColumn => order == Ordering::Less,
        FilterOp::Lte | FilterOp::LteColumn => order != Ordering::Greater,
        FilterOp::Contains
        | FilterOp::Like
        | FilterOp::NotLike
        | FilterOp::Ilike
        | FilterOp::NotIlike
        | FilterOp::In
        | FilterOp::NotIn
        | FilterOp::IsNull
        | FilterOp::IsNotNull
        | FilterOp::ArrayContains
        | FilterOp::ArrayContainsAll
        | FilterOp::ArrayOverlap
        | FilterOp::MatchAll
        | FilterOp::Exists
        | FilterOp::NotExists
        | FilterOp::Or
        | FilterOp::Expr => false,
    }
}

/// SQL `field NOT IN (list)` as a filter decides it. `order` orders the
/// field against one list element. A NULL field, or a list element with no
/// order (NULL or an incomparable kind) and no equal element, makes the
/// predicate unknown, so the row does not pass. A `list` that is no array
/// holds no element, and every non-NULL field passes.
pub(crate) fn not_in(
    list: &nodedb_types::Value,
    mut order: impl FnMut(&nodedb_types::Value) -> Option<std::cmp::Ordering>,
    field_is_null: bool,
) -> bool {
    if field_is_null {
        return false;
    }
    let Some(iter) = list.as_array_iter() else {
        return true;
    };
    let mut unknown = false;
    for element in iter {
        match order(element) {
            Some(std::cmp::Ordering::Equal) => return false,
            Some(_) => {}
            None => unknown = true,
        }
    }
    !unknown
}

/// Evaluate a column-vs-column operator over two cells of the same row,
/// through [`order_passes`]. Any other operator has no column form and
/// matches nothing. A NULL cell on either side fails every operator.
pub(crate) fn column_compare(
    op: FilterOp,
    left: &nodedb_types::Value,
    right: &nodedb_types::Value,
) -> bool {
    match op {
        FilterOp::GtColumn
        | FilterOp::GteColumn
        | FilterOp::LtColumn
        | FilterOp::LteColumn
        | FilterOp::EqColumn
        | FilterOp::NeColumn => order_passes(op, left.sql_order(right)),
        FilterOp::Eq
        | FilterOp::Ne
        | FilterOp::Gt
        | FilterOp::Gte
        | FilterOp::Lt
        | FilterOp::Lte
        | FilterOp::Contains
        | FilterOp::Like
        | FilterOp::NotLike
        | FilterOp::Ilike
        | FilterOp::NotIlike
        | FilterOp::In
        | FilterOp::NotIn
        | FilterOp::IsNull
        | FilterOp::IsNotNull
        | FilterOp::ArrayContains
        | FilterOp::ArrayContainsAll
        | FilterOp::ArrayOverlap
        | FilterOp::MatchAll
        | FilterOp::Exists
        | FilterOp::NotExists
        | FilterOp::Or
        | FilterOp::Expr => false,
    }
}

/// The field a bare name reaches in a row keyed `qualifier.column`: the
/// value under a key ending in `.name`. When several qualifiers carry the
/// name, the smallest key wins, so the choice does not depend on map order.
/// `None` for a qualified name, and when no key carries it.
fn field_by_suffix<'a>(
    doc: &'a nodedb_types::Value,
    name: &str,
) -> Option<&'a nodedb_types::Value> {
    if name.is_empty() || name.contains('.') {
        return None;
    }
    let nodedb_types::Value::Object(map) = doc else {
        return None;
    };
    map.iter()
        .filter(|(key, _)| {
            key.strip_suffix(name)
                .is_some_and(|qualifier| qualifier.ends_with('.') && qualifier.len() > 1)
        })
        .min_by(|(a, _), (b, _)| a.cmp(b))
        .map(|(_, value)| value)
}

#[cfg(test)]
mod tests {
    use super::*;
    use nodedb_types::Value;
    use nodedb_types::datetime::NdbDateTime;

    fn round_trip(filter: &ScanFilter) -> ScanFilter {
        let bytes = zerompk::to_msgpack_vec(filter).expect("encode");
        zerompk::from_msgpack(&bytes).expect("decode")
    }

    fn compare(op: FilterOp, value: Value) -> ScanFilter {
        ScanFilter {
            field: "captured_at".into(),
            op,
            value,
            clauses: Vec::new(),
            expr: None,
        }
    }

    #[test]
    fn naive_instant_crosses_the_bridge_typed() {
        let at = NdbDateTime::from_micros(1_583_402_400_000_000);
        let back = round_trip(&compare(FilterOp::Gte, Value::NaiveDateTime(at)));
        assert_eq!(back.op, FilterOp::Gte);
        assert_eq!(back.field, "captured_at");
        assert_eq!(back.value, Value::NaiveDateTime(at));
    }

    #[test]
    fn utc_instant_crosses_the_bridge_typed() {
        let at = NdbDateTime::from_micros(-86_400_000_000);
        let back = round_trip(&compare(FilterOp::Lt, Value::DateTime(at)));
        assert_eq!(back.value, Value::DateTime(at));
    }

    #[test]
    fn bytes_cross_the_bridge_as_bytes() {
        let back = round_trip(&compare(FilterOp::Eq, Value::Bytes(vec![0, 159, 146, 150])));
        assert_eq!(back.value, Value::Bytes(vec![0, 159, 146, 150]));
    }

    #[test]
    fn nested_clauses_keep_typed_values() {
        let at = NdbDateTime::from_micros(1_000_000);
        let filter = ScanFilter {
            field: String::new(),
            op: FilterOp::Or,
            value: Value::Null,
            clauses: vec![
                vec![compare(FilterOp::Gt, Value::NaiveDateTime(at))],
                vec![compare(
                    FilterOp::In,
                    Value::Array(vec![Value::DateTime(at)]),
                )],
            ],
            expr: None,
        };
        let back = round_trip(&filter);
        assert_eq!(back.op, FilterOp::Or);
        assert_eq!(back.clauses[0][0].value, Value::NaiveDateTime(at));
        assert_eq!(
            back.clauses[1][0].value,
            Value::Array(vec![Value::DateTime(at)])
        );
    }

    #[test]
    fn every_operator_name_round_trips_through_the_wire() {
        for name in [
            "eq",
            "ne",
            "gt",
            "gte",
            "lt",
            "lte",
            "contains",
            "like",
            "not_like",
            "ilike",
            "not_ilike",
            "in",
            "not_in",
            "is_null",
            "is_not_null",
            "array_contains",
            "array_contains_all",
            "array_overlap",
            "match_all",
            "exists",
            "not_exists",
            "or",
            "expr",
            "gt_col",
            "gte_col",
            "lt_col",
            "lte_col",
            "eq_col",
            "ne_col",
        ] {
            let op = FilterOp::parse(name).expect(name);
            let back = round_trip(&compare(op, Value::Null));
            assert_eq!(back.op, op, "{name}");
            assert_eq!(back.op.as_str(), name);
        }
    }

    /// Msgpack `fixarray` header for `len` elements (`len < 16`).
    fn fixarray(len: u8) -> u8 {
        0x90 | len
    }

    /// The wire bytes of a filter carrying operator name `op`, built from
    /// the same fragments `ScanFilter::write` emits so the layout matches.
    fn wire_with_op(op: &str) -> Vec<u8> {
        let mut buf = vec![fixarray(5)];
        buf.extend(zerompk::to_msgpack_vec(&"tags".to_string()).expect("field"));
        buf.extend(zerompk::to_msgpack_vec(&op.to_string()).expect("op"));
        buf.extend(zerompk::to_msgpack_vec(&Value::Null).expect("value"));
        buf.push(fixarray(0));
        buf.extend(zerompk::to_msgpack_vec(&None::<SqlExpr>).expect("expr"));
        buf
    }

    #[test]
    fn unknown_operator_fails_the_decode_naming_the_operator() {
        let err =
            zerompk::from_msgpack::<ScanFilter>(&wire_with_op("any_in")).expect_err("unknown");
        let text = err.to_string();
        assert!(text.contains("any_in"), "{text}");
        assert!(text.contains("unknown filter operator"), "{text}");

        let ok: ScanFilter = zerompk::from_msgpack(&wire_with_op("array_overlap")).expect("known");
        assert_eq!(ok.op, FilterOp::ArrayOverlap);
    }

    #[test]
    fn unknown_operator_inside_a_clause_fails_the_whole_set() {
        let mut buf = vec![fixarray(1), fixarray(5)];
        buf.extend(zerompk::to_msgpack_vec(&String::new()).expect("field"));
        buf.extend(zerompk::to_msgpack_vec(&"or".to_string()).expect("op"));
        buf.extend(zerompk::to_msgpack_vec(&Value::Null).expect("value"));
        buf.push(fixarray(1));
        buf.push(fixarray(1));
        buf.extend_from_slice(&wire_with_op("any_in"));
        buf.extend(zerompk::to_msgpack_vec(&None::<SqlExpr>).expect("expr"));
        let err = zerompk::from_msgpack::<Vec<ScanFilter>>(&buf).expect_err("unknown");
        assert!(err.to_string().contains("any_in"), "{err}");
    }

    /// The hand-built bytes decode when the operator is known, which pins
    /// the layout the malformed cases rely on.
    #[test]
    fn hand_built_wire_matches_the_codec_layout() {
        let filter = ScanFilter {
            field: "tags".into(),
            op: FilterOp::Eq,
            value: Value::Null,
            clauses: Vec::new(),
            expr: None,
        };
        let encoded = zerompk::to_msgpack_vec(&filter).expect("encode");
        assert_eq!(encoded, wire_with_op("eq"));
    }

    fn crs() -> nodedb_crs::CrsContext<'static> {
        nodedb_crs::CrsContext::builtin_only()
    }

    /// A row with `a` NULL, `b` 5, and no `m`.
    fn null_row() -> Value {
        Value::Object(
            [
                ("a".to_string(), Value::Null),
                ("b".to_string(), Value::Integer(5)),
                ("s".to_string(), Value::String("x".into())),
            ]
            .into_iter()
            .collect(),
        )
    }

    fn on(field: &str, op: FilterOp, value: Value) -> ScanFilter {
        ScanFilter {
            field: field.into(),
            op,
            value,
            clauses: Vec::new(),
            expr: None,
        }
    }

    fn passes(filter: &ScanFilter) -> bool {
        filter.matches_value(&null_row(), &crs()).unwrap()
    }

    /// An expression predicate that evaluates to NULL rejects the row, and
    /// so does its negation.
    #[test]
    fn expr_filter_rejects_a_null_predicate() {
        let expr = |text: &str| ScanFilter {
            field: String::new(),
            op: FilterOp::Expr,
            value: Value::Null,
            clauses: Vec::new(),
            expr: Some(crate::expr_parse::parse_generated_expr(text).unwrap().0),
        };
        for text in [
            "a + 1 > 6",
            "NOT (a + 1 > 6)",
            "m > 6",
            "NOT (m > 6)",
            "a + 0 IN (10, NULL)",
            "b + 0 NOT IN (10, NULL)",
            "a BETWEEN 1 AND 20",
            "s LIKE NULL",
        ] {
            assert!(!passes(&expr(text)), "{text}");
        }
        assert!(passes(&expr("b + 1 > 5")));
        assert!(passes(&expr("(a + 1 > 6) IS NULL")));
        assert!(passes(&expr("a + 1 > 6 OR b = 5")));
    }

    /// A NULL field or a NULL literal fails every comparison operator.
    #[test]
    fn null_operand_fails_every_comparison() {
        for op in [
            FilterOp::Eq,
            FilterOp::Ne,
            FilterOp::Gt,
            FilterOp::Gte,
            FilterOp::Lt,
            FilterOp::Lte,
        ] {
            assert!(!passes(&on("a", op, Value::Integer(5))), "a {op:?} 5");
            assert!(!passes(&on("a", op, Value::Null)), "a {op:?} NULL");
            assert!(!passes(&on("b", op, Value::Null)), "b {op:?} NULL");
            assert!(!passes(&on("m", op, Value::Integer(5))), "m {op:?} 5");
        }
        assert!(passes(&on("b", FilterOp::Ne, Value::Integer(4))));
        assert!(passes(&on("a", FilterOp::IsNull, Value::Null)));
        assert!(passes(&on("m", FilterOp::IsNull, Value::Null)));
        assert!(!passes(&on("a", FilterOp::IsNotNull, Value::Null)));
        assert!(!passes(&on(
            "a",
            FilterOp::NotLike,
            Value::String("x%".into())
        )));
    }

    /// `IN` never matches a NULL. `NOT IN` fails a NULL field. Against a
    /// list holding NULL, `NOT IN` fails a field with no match as unknown
    /// and a field with a match as false.
    #[test]
    fn in_and_not_in_with_null() {
        let list = |items: Vec<Value>| Value::Array(items);
        let with_null = list(vec![Value::Integer(10), Value::Null]);
        let plain = list(vec![Value::Integer(10), Value::Integer(11)]);
        assert!(!passes(&on("a", FilterOp::In, with_null.clone())));
        assert!(!passes(&on("b", FilterOp::In, with_null.clone())));
        assert!(!passes(&on("a", FilterOp::NotIn, plain.clone())));
        assert!(!passes(&on("b", FilterOp::NotIn, with_null)));
        assert!(passes(&on("b", FilterOp::NotIn, plain)));
        let matched = list(vec![Value::Integer(5), Value::Null]);
        assert!(passes(&on("b", FilterOp::In, matched.clone())));
        assert!(!passes(&on("b", FilterOp::NotIn, matched)));
    }

    /// A column-vs-column comparison fails when either cell is NULL.
    #[test]
    fn column_compare_fails_on_null() {
        for op in [
            FilterOp::EqColumn,
            FilterOp::NeColumn,
            FilterOp::GtColumn,
            FilterOp::GteColumn,
            FilterOp::LtColumn,
            FilterOp::LteColumn,
        ] {
            assert!(
                !passes(&on("a", op, Value::String("b".into()))),
                "a {op:?} b"
            );
            assert!(
                !passes(&on("b", op, Value::String("a".into()))),
                "b {op:?} a"
            );
            assert!(
                !passes(&on("a", op, Value::String("a".into()))),
                "a {op:?} a"
            );
        }
        assert!(passes(&on(
            "b",
            FilterOp::EqColumn,
            Value::String("b".into())
        )));
    }

    /// An array predicate never matches a NULL element against a NULL needle.
    #[test]
    fn array_predicates_never_match_null() {
        let row = Value::Object(
            [(
                "tags".to_string(),
                Value::Array(vec![Value::Null, Value::Integer(1)]),
            )]
            .into_iter()
            .collect(),
        );
        let check =
            |op: FilterOp, value: Value| on("tags", op, value).matches_value(&row, &crs()).unwrap();
        assert!(!check(FilterOp::ArrayContains, Value::Null));
        assert!(!check(
            FilterOp::ArrayOverlap,
            Value::Array(vec![Value::Null])
        ));
        assert!(!check(
            FilterOp::ArrayContainsAll,
            Value::Array(vec![Value::Null, Value::Integer(1)])
        ));
        assert!(check(FilterOp::ArrayContains, Value::Integer(1)));
    }

    /// An `IS [NOT] DISTINCT FROM` expression filter treats NULL as a value.
    #[test]
    fn expr_filter_is_distinct_from_matches_null() {
        use crate::expr::{BinaryOp, SqlExpr};
        let distinct = |op: BinaryOp, field: &str, value: Value| ScanFilter {
            field: String::new(),
            op: FilterOp::Expr,
            value: Value::Null,
            clauses: Vec::new(),
            expr: Some(SqlExpr::BinaryOp {
                left: Box::new(SqlExpr::Column(field.into())),
                op,
                right: Box::new(SqlExpr::Literal(value)),
            }),
        };
        for (field, value, is_distinct) in [
            ("a", Value::Null, false),
            ("m", Value::Null, false),
            ("a", Value::Integer(5), true),
            ("b", Value::Null, true),
            ("b", Value::Integer(5), false),
            ("b", Value::Integer(4), true),
        ] {
            assert_eq!(
                passes(&distinct(BinaryOp::IsDistinctFrom, field, value.clone())),
                is_distinct,
                "{field} IS DISTINCT FROM {value:?}"
            );
            assert_eq!(
                passes(&distinct(BinaryOp::IsNotDistinctFrom, field, value.clone())),
                !is_distinct,
                "{field} IS NOT DISTINCT FROM {value:?}"
            );
        }
    }
}
