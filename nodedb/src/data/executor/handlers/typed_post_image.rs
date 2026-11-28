// SPDX-License-Identifier: BUSL-1.1

//! The typed post-image an UPDATE stores, carried beside its JSON copy.
//!
//! Typeguards, generated columns and the declared-column rule run on a JSON
//! document. JSON has no decimal, instant or UUID kind, so a row encoded
//! from that copy turns each such field into text. The update paths keep
//! the typed row next to the JSON copy and record a baseline of the JSON.
//! After the JSON passes, a field whose JSON they changed takes the new
//! value, and every other field keeps its typed value.

use nodedb_physical::physical_plan::DeclaredColumn;
use nodedb_types::Value;

use crate::data::executor::strict_format::coerce_declared_row;

/// Set `field` to `value` in the typed row, its JSON copy and the baseline,
/// so the reconcile step keeps the assigned value typed.
pub(in crate::data::executor) fn assign_typed(
    post: &mut Value,
    json: &mut serde_json::Value,
    baseline: &mut serde_json::Value,
    field: &str,
    value: Value,
) {
    let rendered = serde_json::Value::from(value.clone());
    if let Some(baseline) = baseline.as_object_mut() {
        baseline.insert(field.to_string(), rendered.clone());
    }
    if let Some(json) = json.as_object_mut() {
        json.insert(field.to_string(), rendered);
    }
    if let Value::Object(fields) = post {
        fields.insert(field.to_string(), value);
    }
}

/// Bring the typed post-image in line with its JSON copy after the JSON-only
/// passes. `baseline` is the JSON each field held before those passes. A
/// field whose JSON the passes changed, or added, takes the JSON's value; a
/// field the JSON dropped is dropped. A field the passes left alone keeps
/// its typed value.
fn reconcile_post_image(post: &mut Value, baseline: &serde_json::Value, json: &serde_json::Value) {
    let (Value::Object(typed), Some(json)) = (post, json.as_object()) else {
        return;
    };
    typed.retain(|field, _| json.contains_key(field));
    for (field, value) in json {
        let unchanged =
            typed.contains_key(field) && baseline.get(field).is_some_and(|before| before == value);
        if !unchanged {
            typed.insert(field.clone(), Value::from(value.clone()));
        }
    }
}

/// [`reconcile_post_image`], then the declared-column rule on the typed row:
/// a declared field the JSON passes left as text reads back as its type.
pub(in crate::data::executor) fn finish_post_image(
    post: &mut Value,
    baseline: &serde_json::Value,
    json: &serde_json::Value,
    declared: &[DeclaredColumn],
) -> crate::Result<()> {
    reconcile_post_image(post, baseline, json);
    if let Value::Object(fields) = post {
        coerce_declared_row(fields, declared)?;
    }
    Ok(())
}

/// Keep only the fields `keep` accepts, in the typed row and its JSON copy.
pub(in crate::data::executor) fn retain_fields(
    post: &mut Value,
    json: &mut serde_json::Value,
    keep: impl Fn(&String) -> bool,
) {
    if let Value::Object(fields) = post {
        fields.retain(|field, _| keep(field));
    }
    if let Some(fields) = json.as_object_mut() {
        fields.retain(|field, _| keep(field));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_untouched_typed_field_keeps_its_type_and_a_changed_one_follows_json() {
        let uuid = Value::Uuid("550e8400-e29b-41d4-a716-446655440000".into());
        let mut post = Value::Object(
            [
                ("u".to_string(), uuid.clone()),
                ("n".to_string(), Value::Integer(1)),
                ("gone".to_string(), Value::Integer(2)),
            ]
            .into(),
        );
        let baseline = serde_json::json!({
            "u": "550e8400-e29b-41d4-a716-446655440000",
            "n": 1,
            "gone": 2,
        });
        let json = serde_json::json!({
            "u": "550e8400-e29b-41d4-a716-446655440000",
            "n": 5,
            "added": true,
        });
        reconcile_post_image(&mut post, &baseline, &json);
        assert_eq!(post.get("u"), Some(&uuid));
        assert_eq!(post.get("n"), Some(&Value::Integer(5)));
        assert_eq!(post.get("added"), Some(&Value::Bool(true)));
        assert_eq!(post.get("gone"), None);
    }

    #[test]
    fn an_assigned_decimal_stays_typed_through_the_json_passes() {
        let decimal = Value::Decimal("1.50".parse().expect("decimal"));
        let mut post = Value::Object([("d".to_string(), Value::Integer(1))].into());
        let mut json = serde_json::Value::from(post.clone());
        let mut baseline = json.clone();
        assign_typed(&mut post, &mut json, &mut baseline, "d", decimal.clone());
        finish_post_image(&mut post, &baseline, &json, &[]).expect("finish");
        assert!(matches!(post.get("d"), Some(Value::Decimal(d)) if d.to_string() == "1.50"));
    }
}
