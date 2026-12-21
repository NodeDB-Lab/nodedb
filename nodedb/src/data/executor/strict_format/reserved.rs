// SPDX-License-Identifier: BUSL-1.1

//! Refusal of a write body field that names a strict tuple's reserved
//! temporal slot.

use nodedb_physical::physical_plan::StorageMode;
use nodedb_types::columnar::schema::is_reserved_bitemporal_column;

use crate::data::executor::enforcement::typeguard::GuardScope;

/// Refuse a strict write whose submitted fields name a reserved temporal
/// column. `fields` holds the body's field names. `scope` decides which of
/// them the write submits: the whole body, the assigned fields, or none for
/// a redo that re-derives its body.
///
/// The encoder fills the reserved slots from the version stamp. A body field
/// with the same name never reaches storage, so the write is refused rather
/// than dropping it.
pub(crate) fn refuse_reserved_strict_field<'a>(
    mode: &StorageMode,
    collection: &str,
    scope: GuardScope<'_>,
    fields: impl IntoIterator<Item = &'a String>,
) -> crate::Result<()> {
    if !matches!(mode, StorageMode::Strict { .. }) {
        return Ok(());
    }
    let reserved = match scope {
        GuardScope::Document => fields
            .into_iter()
            .find(|name| is_reserved_bitemporal_column(name))
            .cloned(),
        GuardScope::Assigned(assigned) => assigned
            .iter()
            .find(|name| is_reserved_bitemporal_column(name))
            .cloned(),
        GuardScope::InjectOnly => None,
    };
    match reserved {
        Some(column) => Err(crate::Error::ReservedStrictField {
            collection: collection.to_string(),
            column,
        }),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "reserved_tests.rs"]
mod tests;
