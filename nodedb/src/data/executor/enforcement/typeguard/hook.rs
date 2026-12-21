// SPDX-License-Identifier: BUSL-1.1

//! The one call every write path makes to apply a schemaless collection's
//! typeguards to the body it stores.
//!
//! Every write form reaches it on the Data Plane: SQL `INSERT … VALUES`, the
//! `{ }` form, `INSERT … SELECT`, UPSERT, UPDATE, MERGE, native puts and
//! batches, and transaction staging. The Data Plane is the one place that holds
//! every row a write stores, an UPDATE's post-image included.

use std::collections::HashMap;

use nodedb_types::Value;

use super::check::check_type_guards;
use super::compiled::CompiledTypeGuard;
use super::inject::inject_defaults;
use crate::bridge::envelope::ErrorCode;

/// Which fields one write puts in scope for validation.
#[derive(Debug, Clone, Copy)]
pub enum GuardScope<'a> {
    /// INSERT, PUT, the UPSERT insert arm: the whole document.
    Document,
    /// UPDATE, the UPSERT merge arm, the MERGE update arm: the assigned
    /// fields plus every field a guard injected. A row written before a guard
    /// existed stays updatable on its other fields.
    Assigned(&'a [String]),
    /// Redo replay and derived writes: inject only. The write's commit already
    /// judged it, and a redo record carries the submitted body, so the stored
    /// row is derived the same way again.
    InjectOnly,
}

/// Apply `guards` to `doc`, the body one write stores.
///
/// DEFAULT fills an absent or null field and VALUE always overwrites. Then
/// REQUIRED, type and CHECK run over the scope. A non-object body carries no
/// field a guard names and is left for the encoder to judge.
pub fn enforce_type_guards(
    guards: &[CompiledTypeGuard],
    doc: &mut serde_json::Value,
    scope: GuardScope<'_>,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<(), ErrorCode> {
    if guards.is_empty() {
        return Ok(());
    }
    let serde_json::Value::Object(map) = doc else {
        return Ok(());
    };
    let mut fields: HashMap<String, Value> = map
        .iter()
        .map(|(name, value)| (name.clone(), Value::from(value.clone())))
        .collect();
    let injected = inject_defaults(guards, &mut fields, crs)?;
    let in_scope: Option<Vec<String>> = match scope {
        GuardScope::Document => None,
        GuardScope::Assigned(assigned) => Some(
            assigned
                .iter()
                .cloned()
                .chain(injected.iter().cloned())
                .collect(),
        ),
        GuardScope::InjectOnly => {
            write_back(map, &fields, &injected);
            return Ok(());
        }
    };
    check_type_guards(
        guards,
        &Value::Object(fields.clone()),
        in_scope.as_deref(),
        crs,
    )?;
    write_back(map, &fields, &injected);
    Ok(())
}

/// Write only the injected fields back, so every other field keeps its
/// original form.
fn write_back(
    map: &mut serde_json::Map<String, serde_json::Value>,
    fields: &HashMap<String, Value>,
    injected: &[String],
) {
    for name in injected {
        if let Some(value) = fields.get(name) {
            map.insert(name.clone(), serde_json::Value::from(value.clone()));
        }
    }
}

#[cfg(test)]
#[path = "hook_tests.rs"]
mod tests;
