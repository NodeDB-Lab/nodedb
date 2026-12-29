// SPDX-License-Identifier: BUSL-1.1

//! Helpers that build an UPDATE's typed post-image. The JSON copy of the row
//! takes the assignments too, for the identity guard that reads it.

use nodedb_types::Value;

/// Set `field` to `value` in the typed row and its JSON copy.
pub(in crate::data::executor) fn assign_typed(
    post: &mut Value,
    json: &mut serde_json::Value,
    field: &str,
    value: Value,
) {
    if let Some(json) = json.as_object_mut() {
        json.insert(field.to_string(), serde_json::Value::from(value.clone()));
    }
    if let Value::Object(fields) = post {
        fields.insert(field.to_string(), value);
    }
}

/// Keep only the fields `keep` accepts.
pub(in crate::data::executor) fn retain_fields(post: &mut Value, keep: impl Fn(&String) -> bool) {
    if let Value::Object(fields) = post {
        fields.retain(|field, _| keep(field));
    }
}

#[cfg(test)]
#[path = "typed_post_image_tests.rs"]
mod tests;
