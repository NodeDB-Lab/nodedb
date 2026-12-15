// SPDX-License-Identifier: BUSL-1.1

//! Reserved-edge-field overrides parsed from an UPDATE's SET clause.

use nodedb_physical::physical_plan::UpdateValue;

/// How a single reserved edge field (`_from` / `_to` / `_type`) is affected by
/// an UPDATE's SET clause.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FieldUpdate {
    /// Field not present in the SET clause — its value is preserved.
    Unchanged,
    /// Field SET to a literal string value.
    Set(String),
    /// Field SET to null (or a non-string literal) — the edge field is removed.
    Cleared,
}

/// How the numeric `weight` field is affected by an UPDATE's SET clause.
///
/// Weight is numeric (not a string), so it gets its own enum rather than reusing
/// [`FieldUpdate`]: `Set` carries an `f64`, and `Cleared` (null / non-numeric)
/// reverts the edge to the default unit weight.
#[derive(Debug, Clone, PartialEq)]
pub enum WeightUpdate {
    /// `weight` not present in the SET clause — its value is preserved.
    Unchanged,
    /// `weight` SET to a finite numeric literal.
    Set(f64),
    /// `weight` SET to null (or a non-numeric / non-finite literal) — the edge
    /// reverts to the default unit weight.
    Cleared,
}

/// The reserved-edge-field overrides parsed from an UPDATE's SET clause.
#[derive(Debug, Clone, PartialEq)]
pub struct EdgeFieldOverrides {
    pub from: FieldUpdate,
    pub to: FieldUpdate,
    pub label: FieldUpdate,
    pub weight: WeightUpdate,
}

/// Parse the reserved-edge-field overrides (`_from`, `_to`, `_type`) from an
/// UPDATE's SET assignments.
///
/// For each reserved string field (`_from`/`_to`/`_type`) found: a `Literal`
/// that decodes (as `extract_edge` reads an edge field) to a string yields
/// [`FieldUpdate::Set`]; a null or non-string literal yields
/// [`FieldUpdate::Cleared`]; an absent field stays [`FieldUpdate::Unchanged`].
/// The numeric `weight` field is decoded the way `extract_edge` decodes it: a
/// finite f64 (from a Float, Integer or Decimal literal) yields
/// [`WeightUpdate::Set`]; a null / non-numeric / non-finite literal yields
/// [`WeightUpdate::Cleared`]; an absent field stays [`WeightUpdate::Unchanged`].
/// An `Expr` assignment to one of the three reserved STRING fields returns a
/// typed internal error — defensively, since the `convert_update` planner gate
/// rejects it at plan time, this is never expected to fire but must never panic.
pub fn parse_edge_field_overrides(
    updates: &[(String, UpdateValue)],
) -> crate::Result<EdgeFieldOverrides> {
    let mut overrides = EdgeFieldOverrides {
        from: FieldUpdate::Unchanged,
        to: FieldUpdate::Unchanged,
        label: FieldUpdate::Unchanged,
        weight: WeightUpdate::Unchanged,
    };
    for (field, val) in updates {
        // `weight` is numeric — decode it into its own override enum, not the
        // string-typed `FieldUpdate` slots.
        if field == "weight" {
            overrides.weight = match val {
                UpdateValue::Literal(bytes) => match decode_literal_weight(bytes) {
                    Some(w) => WeightUpdate::Set(w),
                    None => WeightUpdate::Cleared,
                },
                // An expression `weight` update can't be reconciled into the
                // mirrored edge here; reject defensively (the planner gate
                // already blocks it at plan time).
                UpdateValue::Expr(_) => {
                    return Err(crate::Error::BadRequest {
                        detail: "expression updates to the reserved edge field 'weight' are not \
                                 supported on edge-bearing collections; use a literal value"
                            .to_string(),
                    });
                }
            };
            continue;
        }
        let slot = match field.as_str() {
            "_from" => &mut overrides.from,
            "_to" => &mut overrides.to,
            "_type" => &mut overrides.label,
            _ => continue,
        };
        *slot = match val {
            UpdateValue::Literal(bytes) => match decode_literal_string(bytes) {
                Some(s) => FieldUpdate::Set(s),
                None => FieldUpdate::Cleared,
            },
            UpdateValue::Expr(_) => {
                return Err(crate::Error::BadRequest {
                    detail: format!(
                        "expression updates to reserved edge fields (_from, _to, _type) \
                         are not supported on edge-bearing collections (field '{field}'); \
                         use a literal value"
                    ),
                });
            }
        };
    }
    Ok(overrides)
}

/// Decode a standard-msgpack literal value, returning `Some(s)` only when it is
/// a string, as `extract_edge` reads an edge field.
fn decode_literal_string(bytes: &[u8]) -> Option<String> {
    match nodedb_types::value_from_msgpack(bytes).ok()? {
        nodedb_types::Value::String(s) => Some(s),
        _ => None,
    }
}

/// Decode a standard-msgpack literal value into a FINITE f64, returning `None`
/// for null / non-numeric / non-finite. Reads the weight as `extract_edge`
/// does (`nodedb_graph::property_weight`: Integer, Float or Decimal).
fn decode_literal_weight(bytes: &[u8]) -> Option<f64> {
    let decoded = nodedb_types::value_from_msgpack(bytes).ok()?;
    nodedb_graph::property_weight(&decoded).filter(|w| w.is_finite())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lit_str(s: &str) -> UpdateValue {
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &rmpv::Value::String(s.into())).expect("encode");
        UpdateValue::Literal(buf)
    }

    fn lit_null() -> UpdateValue {
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &rmpv::Value::Nil).expect("encode");
        UpdateValue::Literal(buf)
    }

    fn lit_f64(w: f64) -> UpdateValue {
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &rmpv::Value::F64(w)).expect("encode");
        UpdateValue::Literal(buf)
    }

    fn lit_int(i: i64) -> UpdateValue {
        let mut buf = Vec::new();
        rmpv::encode::write_value(&mut buf, &rmpv::Value::Integer(i.into())).expect("encode");
        UpdateValue::Literal(buf)
    }

    #[test]
    fn parse_set_endpoints_and_label() {
        let updates = vec![
            ("_from".to_string(), lit_str("x")),
            ("_to".to_string(), lit_str("y")),
            ("_type".to_string(), lit_str("ROAD")),
            ("other".to_string(), lit_str("z")),
        ];
        let ov = parse_edge_field_overrides(&updates).expect("parse");
        assert_eq!(ov.from, FieldUpdate::Set("x".to_string()));
        assert_eq!(ov.to, FieldUpdate::Set("y".to_string()));
        assert_eq!(ov.label, FieldUpdate::Set("ROAD".to_string()));
        assert_eq!(ov.weight, WeightUpdate::Unchanged);
    }

    #[test]
    fn parse_null_is_cleared_and_absent_is_unchanged() {
        let updates = vec![("_from".to_string(), lit_null())];
        let ov = parse_edge_field_overrides(&updates).expect("parse");
        assert_eq!(ov.from, FieldUpdate::Cleared);
        assert_eq!(ov.to, FieldUpdate::Unchanged);
        assert_eq!(ov.label, FieldUpdate::Unchanged);
        assert_eq!(ov.weight, WeightUpdate::Unchanged);
    }

    #[test]
    fn parse_weight_set_float_and_int() {
        let ov =
            parse_edge_field_overrides(&[("weight".to_string(), lit_f64(2.5))]).expect("parse");
        assert_eq!(ov.weight, WeightUpdate::Set(2.5));

        let ov = parse_edge_field_overrides(&[("weight".to_string(), lit_int(3))]).expect("parse");
        assert_eq!(ov.weight, WeightUpdate::Set(3.0));
    }

    #[test]
    fn parse_weight_null_or_nonnumeric_is_cleared() {
        let ov = parse_edge_field_overrides(&[("weight".to_string(), lit_null())]).expect("parse");
        assert_eq!(ov.weight, WeightUpdate::Cleared);

        // A non-numeric literal (string) for `weight` clears it.
        let ov =
            parse_edge_field_overrides(&[("weight".to_string(), lit_str("heavy"))]).expect("parse");
        assert_eq!(ov.weight, WeightUpdate::Cleared);
    }

    #[test]
    fn parse_weight_expr_is_rejected() {
        use nodedb_query::expr::SqlExpr;
        let updates = vec![(
            "weight".to_string(),
            UpdateValue::Expr(SqlExpr::Column("other".to_string())),
        )];
        assert!(parse_edge_field_overrides(&updates).is_err());
    }

    #[test]
    fn parse_expr_on_edge_field_is_rejected() {
        use nodedb_query::expr::SqlExpr;
        let updates = vec![(
            "_to".to_string(),
            UpdateValue::Expr(SqlExpr::Column("other".to_string())),
        )];
        assert!(parse_edge_field_overrides(&updates).is_err());
    }

    #[test]
    fn parse_expr_on_non_edge_field_is_ignored() {
        use nodedb_query::expr::SqlExpr;
        let updates = vec![(
            "score".to_string(),
            UpdateValue::Expr(SqlExpr::Column("other".to_string())),
        )];
        let ov = parse_edge_field_overrides(&updates).expect("parse");
        assert_eq!(ov.from, FieldUpdate::Unchanged);
    }
}
