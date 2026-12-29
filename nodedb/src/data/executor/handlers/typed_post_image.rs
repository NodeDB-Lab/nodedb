// SPDX-License-Identifier: BUSL-1.1

//! Helpers keeping an UPDATE's typed post-image in sync with its identity-guard
//! JSON mirror during field assignment and rewrite-schema field retention.

use nodedb_types::Value;

/// Set `field` to `value` in the typed row, its JSON copy and the baseline.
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
#[path = "typed_post_image_tests.rs"]
mod tests;
