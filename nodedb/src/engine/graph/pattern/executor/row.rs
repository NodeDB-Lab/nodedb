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

/// The prefix of a hidden edge-id key.
const EDGE_ID_PREFIX: &str = "\u{0}edge-id:";

/// The hidden key carrying edge variable `var`'s parallel-edge identifier.
pub(super) fn edge_id_key(var: &str) -> String {
    format!("{EDGE_ID_PREFIX}{var}")
}

/// Record a non-empty `edge_id` on `row` for bound edge variable `var`.
/// Default `""` edges omit the key so single-edge rows keep zero overhead.
pub(super) fn bind_edge_id(row: &mut BindingRow, var: &str, edge_id: &str) {
    if !edge_id.is_empty() {
        row.insert(edge_id_key(var), Value::String(edge_id.to_string()));
    }
}

/// The explicit parallel-edge id `row` carries for edge variable `var`.
pub(super) fn edge_id<'r>(row: &'r BindingRow, var: &str) -> Option<&'r str> {
    match row.get(&edge_id_key(var)) {
        Some(Value::String(id)) => Some(id.as_str()),
        _ => None,
    }
}

/// The prefix every hidden key opens with.
const HIDDEN_PREFIX: char = '\u{0}';

/// The prefix of a hidden ORDER BY key.
const ORDER_KEY_PREFIX: &str = "\u{0}order:";

/// The hidden key carrying the row's value for ORDER BY column `index`.
pub(super) fn order_key(index: usize) -> String {
    format!("{ORDER_KEY_PREFIX}{index}")
}

/// The prefix of the hidden key an unnamed part of a pattern leaves.
const ANONYMOUS_PREFIX: &str = "\u{0}anonymous:";

/// The hidden key carrying a match's identity: every binding the row held
/// before projection.
const MATCH_IDENTITY_KEY: &str = "\u{0}match";

/// The hidden key holding the crossed physical edges `(collection, src, label, dst, edge_id)`
/// of an in-progress multi-triple chain for TRAIL deduplication.
const TRAIL_KEY: &str = "\u{0}trail";

/// True when `row` has already crossed `(collection, src, label, dst, edge_id)`
/// in the current pattern chain.
pub(super) fn trail_contains_edge(
    row: &BindingRow,
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
) -> bool {
    let Some(Value::Array(items)) = row.get(TRAIL_KEY) else {
        return false;
    };
    items.iter().any(|item| match item {
        Value::Array(parts) if parts.len() == 5 => {
            parts[0].as_str() == Some(collection)
                && parts[1].as_str() == Some(src)
                && parts[2].as_str() == Some(label)
                && parts[3].as_str() == Some(dst)
                && parts[4].as_str() == Some(edge_id)
        }
        _ => false,
    })
}

/// Append `(collection, src, label, dst, edge_id)` to `row`'s TRAIL state.
pub(super) fn record_trail_edge(
    row: &mut BindingRow,
    collection: &str,
    src: &str,
    label: &str,
    dst: &str,
    edge_id: &str,
) {
    let entry = Value::Array(vec![
        Value::String(collection.to_string()),
        Value::String(src.to_string()),
        Value::String(label.to_string()),
        Value::String(dst.to_string()),
        Value::String(edge_id.to_string()),
    ]);
    match row.get_mut(TRAIL_KEY) {
        Some(Value::Array(items)) => items.push(entry),
        _ => {
            row.insert(TRAIL_KEY.to_string(), Value::Array(vec![entry]));
        }
    }
}

/// Remove the transient TRAIL state once a pattern chain has finished.
pub(super) fn clear_trail(row: &mut BindingRow) {
    row.remove(TRAIL_KEY);
}

/// What an unnamed part of a pattern triple matched.
#[derive(Debug, Clone, Copy)]
pub(super) enum Unnamed {
    Source,
    Destination,
    Edge,
    EdgeId,
    Direction,
    Collection,
}

impl Unnamed {
    fn tag(self) -> &'static str {
        match self {
            Unnamed::Source => "src",
            Unnamed::Destination => "dst",
            Unnamed::Edge => "edge",
            Unnamed::EdgeId => "eid",
            Unnamed::Direction => "dir",
            Unnamed::Collection => "coll",
        }
    }
}

/// Restore on `row` each unnamed binding `input` held that a later chain or
/// clause overwrote, and move the later one to its own key.
///
/// Unnamed keys are numbered within one chain, so two chains collide. A join
/// compares every key of its input row, and reads the collision as a mismatch.
pub(super) fn keep_earlier_unnamed(input: &BindingRow, row: &mut BindingRow) {
    for (key, earlier) in input {
        if !key.starts_with(ANONYMOUS_PREFIX) {
            continue;
        }
        let Some(later) = row.insert(key.clone(), earlier.clone()) else {
            continue;
        };
        if later != *earlier {
            let mut scope = 1;
            while row.contains_key(&format!("{key}:{scope}")) {
                scope += 1;
            }
            row.insert(format!("{key}:{scope}"), later);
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

/// The entries of `row` that identify its match: every binding, edge-id, and
/// unnamed slot, and none of the property, ORDER BY, or transient trail keys.
pub(super) fn match_bindings(row: &BindingRow) -> BindingRow {
    row.iter()
        .filter(|(key, _)| {
            !key.starts_with(EDGE_PROPERTIES_PREFIX)
                && !key.starts_with(ORDER_KEY_PREFIX)
                && key.as_str() != MATCH_IDENTITY_KEY
                && key.as_str() != TRAIL_KEY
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
#[path = "row_tests.rs"]
mod tests;
