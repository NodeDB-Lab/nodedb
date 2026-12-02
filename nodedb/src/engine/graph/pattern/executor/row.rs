// SPDX-License-Identifier: BUSL-1.1

//! Reads and writes on a typed [`BindingRow`].
//!
//! A variable is unbound (absent), bound to `Value::Null` (an `OPTIONAL
//! MATCH` that found nothing), or bound to a node name or edge text.
//!
//! A row also carries hidden keys: an edge variable's property object,
//! captured where the edge is traversed, and each ORDER BY key, evaluated
//! before projection so the coordinator can sort merged rows by a key the
//! RETURN list does not project. A hidden key opens with a NUL byte, which
//! no MATCH variable name holds, so it never collides with a binding. The
//! coordinator strips every hidden key before a row reaches a client.

use nodedb_types::Value;

use super::types::BindingRow;

/// What a row binds a variable to.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Bound<'r> {
    /// The row does not bind the variable.
    Unbound,
    /// The variable is bound to SQL NULL: it matched nothing.
    Null,
    /// The variable is bound to this node name or edge text.
    Text(&'r str),
}

/// What `row` binds `var` to. A value that is not text, as only a projected
/// column holds, reads as `Null`: it names no node.
pub(super) fn lookup<'r>(row: &'r BindingRow, var: &str) -> Bound<'r> {
    match row.get(var) {
        None => Bound::Unbound,
        Some(Value::String(text)) => Bound::Text(text),
        Some(_) => Bound::Null,
    }
}

/// Bind `var` to `text` unless the row already binds it.
pub(super) fn bind_text(row: &mut BindingRow, var: &str, text: &str) {
    row.entry(var.to_string())
        .or_insert_with(|| Value::String(text.to_string()));
}

/// The prefix of a hidden edge-property key.
const EDGE_PROPERTIES_PREFIX: &str = "\u{0}edge-properties:";

/// The hidden key carrying edge variable `var`'s property object.
pub(super) fn edge_properties_key(var: &str) -> String {
    format!("{EDGE_PROPERTIES_PREFIX}{var}")
}

/// The property object `row` carries for edge variable `var`. `None` when
/// the row binds no edge to `var` or captured none.
pub(super) fn edge_properties<'r>(row: &'r BindingRow, var: &str) -> Option<&'r Value> {
    row.get(&edge_properties_key(var))
}

/// The prefix every hidden key opens with.
const HIDDEN_PREFIX: char = '\u{0}';

/// The prefix of a hidden ORDER BY key.
const ORDER_KEY_PREFIX: &str = "\u{0}order:";

/// The prefix of a hidden match-identity key.
///
/// Non-`DISTINCT` projections attach each visible pre-projection binding under
/// this prefix so the coordinator's shard-overlap deduplication tells distinct
/// matches apart even when their projected columns are equal.
const MATCH_KEY_PREFIX: &str = "\u{0}match:";

/// The hidden key carrying the row's value for ORDER BY column `index`.
pub(super) fn order_key(index: usize) -> String {
    format!("{ORDER_KEY_PREFIX}{index}")
}

/// Capture the visible bindings of `source` under [`MATCH_KEY_PREFIX`].
pub(super) fn capture_match_keys(source: &BindingRow) -> Vec<(String, Value)> {
    source
        .iter()
        .filter(|(name, _)| !name.starts_with(HIDDEN_PREFIX))
        .map(|(name, value)| (format!("{MATCH_KEY_PREFIX}{name}"), value.clone()))
        .collect()
}

/// The prefix of the hidden key an unnamed part of a pattern leaves.
const ANONYMOUS_PREFIX: &str = "\u{0}anonymous:";

/// The hidden key carrying a match's identity: every binding the row held
/// before projection.
const MATCH_IDENTITY_KEY: &str = "\u{0}match";

/// What an unnamed part of a pattern triple matched.
#[derive(Debug, Clone, Copy)]
pub(super) enum Unnamed {
    Source,
    Destination,
    Edge,
}

impl Unnamed {
    fn tag(self) -> &'static str {
        match self {
            Unnamed::Source => "src",
            Unnamed::Destination => "dst",
            Unnamed::Edge => "edge",
        }
    }
}

/// Record on `row` what the unnamed `part` of triple `triple_idx` matched.
///
/// A named variable is a binding, so it already tells two matches apart. An
/// unnamed node, or an edge with no variable and no type, leaves no binding.
/// Two matches that differ only there would then look alike once the RETURN
/// list drops the rest, and the coordinator would merge them as one shard
/// answered twice.
pub(super) fn bind_unnamed(row: &mut BindingRow, triple_idx: usize, part: Unnamed, matched: &str) {
    row.insert(
        format!("{ANONYMOUS_PREFIX}{triple_idx}:{}", part.tag()),
        Value::String(matched.to_string()),
    );
}

/// The entries of `row` that identify its match: every binding and unnamed
/// slot, and none of the property or ORDER BY keys that ride along.
pub(super) fn match_bindings(row: &BindingRow) -> BindingRow {
    row.iter()
        .filter(|(key, _)| {
            !key.starts_with(EDGE_PROPERTIES_PREFIX)
                && !key.starts_with(ORDER_KEY_PREFIX)
                && key.as_str() != MATCH_IDENTITY_KEY
        })
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

/// Carry the identity of a match on its projected `row`, as a hidden key.
///
/// The coordinator merges the rows of every core and shard, and drops a row
/// equal to an earlier one. Without this key, two matches whose projected
/// rows are equal merge into one. A row that already shows every binding of
/// its match needs no key.
pub(super) fn attach_match_identity(row: &mut BindingRow, bindings: BindingRow) {
    if bindings
        .iter()
        .all(|(key, value)| row.get(key) == Some(value))
    {
        return;
    }
    row.insert(MATCH_IDENTITY_KEY.to_string(), Value::Object(bindings));
}
/// Remove every hidden key: a row that reaches a client carries its
/// bindings or projected columns only.
pub(super) fn strip_hidden(row: &mut BindingRow) {
    row.retain(|key, _| !key.starts_with(HIDDEN_PREFIX));
}

/// [`row_fingerprint`] of the row's visible entries only, for DISTINCT.
pub(super) fn visible_fingerprint(row: &BindingRow) -> crate::Result<Vec<u8>> {
    let mut visible = row.clone();
    strip_hidden(&mut visible);
    row_fingerprint(&visible)
}

/// A byte image of `row` that two rows share exactly when they hold the
/// same entries. The tagged encoding of an object sorts its keys at every
/// level, so `HashMap` order does not reach it.
pub fn row_fingerprint(row: &BindingRow) -> crate::Result<Vec<u8>> {
    zerompk::to_msgpack_vec(&Value::Object(row.clone())).map_err(|e| crate::Error::Codec {
        detail: format!("MATCH row fingerprint: {e}"),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_row_tells_unbound_null_and_text_apart() {
        let mut row = BindingRow::new();
        row.insert("n".into(), Value::Null);
        bind_text(&mut row, "a", "alice");
        bind_text(&mut row, "a", "bob");
        assert_eq!(lookup(&row, "a"), Bound::Text("alice"), "a binding is kept");
        assert_eq!(lookup(&row, "n"), Bound::Null);
        assert_eq!(lookup(&row, "x"), Bound::Unbound);
    }

    #[test]
    fn equal_rows_share_a_fingerprint_in_any_order() {
        let mut a = BindingRow::new();
        let mut b = BindingRow::new();
        for (k, v) in [("x", 1), ("y", 2), ("z", 3)] {
            a.insert(k.into(), Value::Integer(v));
        }
        for (k, v) in [("z", 3), ("y", 2), ("x", 1)] {
            b.insert(k.into(), Value::Integer(v));
        }
        assert_eq!(row_fingerprint(&a).unwrap(), row_fingerprint(&b).unwrap());
        b.insert("x".into(), Value::Integer(9));
        assert_ne!(row_fingerprint(&a).unwrap(), row_fingerprint(&b).unwrap());
    }

    #[test]
    fn hidden_edge_properties_are_stripped() {
        let mut row = BindingRow::new();
        bind_text(&mut row, "r", "a|L|b");
        row.insert(edge_properties_key("r"), Value::Object(Default::default()));
        assert!(edge_properties(&row, "r").is_some());
        row.insert(order_key(0), Value::Integer(1));
        assert_ne!(
            visible_fingerprint(&row).unwrap(),
            row_fingerprint(&row).unwrap()
        );
        strip_hidden(&mut row);
        assert_eq!(row.len(), 1);
        assert!(edge_properties(&row, "r").is_none());
    }

    #[test]
    fn hidden_match_keys_preserve_fingerprint_and_strip() {
        let mut source = BindingRow::new();
        bind_text(&mut source, "a", "alice");
        bind_text(&mut source, "b", "bob");
        source.insert(edge_properties_key("r"), Value::Object(Default::default()));

        let mut projected = BindingRow::from([("a.id".to_string(), Value::Null)]);
        projected.extend(capture_match_keys(&source));
        assert!(projected.contains_key("\u{0}match:a"));
        assert!(projected.contains_key("\u{0}match:b"));
        assert!(!projected.contains_key("\u{0}match:\u{0}edge-properties:r"));

        let mut other_source = BindingRow::new();
        bind_text(&mut other_source, "a", "carol");
        bind_text(&mut other_source, "b", "dave");
        let mut other_projected = BindingRow::from([("a.id".to_string(), Value::Null)]);
        other_projected.extend(capture_match_keys(&other_source));

        assert_ne!(
            row_fingerprint(&projected).unwrap(),
            row_fingerprint(&other_projected).unwrap(),
            "distinct matches must keep distinct fingerprints across projection"
        );
        assert_eq!(
            visible_fingerprint(&projected).unwrap(),
            visible_fingerprint(&other_projected).unwrap(),
            "DISTINCT must ignore hidden match keys"
        );

        strip_hidden(&mut projected);
        assert_eq!(projected.len(), 1);
        assert_eq!(projected["a.id"], Value::Null);
    }

    /// The bindings of one match before projection.
    fn bindings(entries: &[(&str, &str)]) -> BindingRow {
        entries
            .iter()
            .map(|(k, v)| ((*k).to_string(), Value::String((*v).to_string())))
            .collect()
    }

    #[test]
    fn two_matches_that_project_alike_keep_distinct_fingerprints() {
        let first = bindings(&[("a", "x"), ("b", "d")]);
        let second = bindings(&[("a", "y"), ("b", "d")]);
        let mut row_one = bindings(&[("b", "d")]);
        let mut row_two = bindings(&[("b", "d")]);
        attach_match_identity(&mut row_one, match_bindings(&first));
        attach_match_identity(&mut row_two, match_bindings(&second));
        assert_ne!(
            row_fingerprint(&row_one).unwrap(),
            row_fingerprint(&row_two).unwrap()
        );
        assert_eq!(
            visible_fingerprint(&row_one).unwrap(),
            visible_fingerprint(&row_two).unwrap(),
            "DISTINCT still sees one row"
        );
        strip_hidden(&mut row_one);
        assert_eq!(row_one, bindings(&[("b", "d")]));
    }

    #[test]
    fn a_row_that_shows_every_binding_carries_no_identity() {
        let mut row = bindings(&[("a", "x"), ("b", "d")]);
        let before = row.clone();
        attach_match_identity(&mut row, match_bindings(&before));
        assert_eq!(row, before);
    }

    #[test]
    fn an_unnamed_part_of_the_pattern_leaves_a_hidden_slot() {
        let mut row = bindings(&[("b", "d")]);
        bind_unnamed(&mut row, 0, Unnamed::Source, "c");
        let mut shown = bindings(&[("b", "d")]);
        attach_match_identity(&mut shown, match_bindings(&row));
        assert!(
            shown.contains_key(MATCH_IDENTITY_KEY),
            "the unnamed source is not in the visible row"
        );
        let mut other = bindings(&[("b", "d")]);
        bind_unnamed(&mut other, 0, Unnamed::Source, "b");
        let mut other_shown = bindings(&[("b", "d")]);
        attach_match_identity(&mut other_shown, match_bindings(&other));
        assert_ne!(
            row_fingerprint(&shown).unwrap(),
            row_fingerprint(&other_shown).unwrap()
        );
    }

    #[test]
    fn property_and_order_keys_are_not_part_of_the_identity() {
        let mut row = bindings(&[("a", "x")]);
        row.insert(edge_properties_key("r"), Value::Object(Default::default()));
        row.insert(order_key(0), Value::Integer(1));
        assert_eq!(match_bindings(&row), bindings(&[("a", "x")]));
    }
}
