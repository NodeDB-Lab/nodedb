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
mod tests {
    use super::*;
    use nodedb_types::columnar::{ColumnDef, ColumnType, StrictSchema};

    fn strict() -> StorageMode {
        StorageMode::Strict {
            schema: StrictSchema::new(vec![ColumnDef::required("id", ColumnType::String)])
                .expect("schema"),
        }
    }

    fn names(list: &[&str]) -> Vec<String> {
        list.iter().map(|name| name.to_string()).collect()
    }

    #[test]
    fn a_document_body_naming_a_reserved_slot_is_refused() {
        for column in ["__valid_from_ms", "__valid_until_ms", "__system_from_ms"] {
            let fields = names(&["id", column]);
            let err = refuse_reserved_strict_field(&strict(), "t", GuardScope::Document, &fields)
                .expect_err("refused");
            assert!(
                matches!(err, crate::Error::ReservedStrictField { column: ref c, .. } if c == column),
                "{err:?}"
            );
        }
    }

    #[test]
    fn an_update_refuses_only_an_assigned_reserved_slot() {
        let fields = names(&["id", "__valid_from_ms"]);
        let kept = names(&["id"]);
        assert!(
            refuse_reserved_strict_field(&strict(), "t", GuardScope::Assigned(&kept), &fields)
                .is_ok()
        );
        let assigned = names(&["__valid_until_ms"]);
        assert!(
            refuse_reserved_strict_field(&strict(), "t", GuardScope::Assigned(&assigned), &fields)
                .is_err()
        );
    }

    #[test]
    fn a_schemaless_body_and_a_redo_are_not_judged() {
        let fields = names(&["__valid_from_ms"]);
        assert!(
            refuse_reserved_strict_field(
                &StorageMode::Schemaless,
                "t",
                GuardScope::Document,
                &fields
            )
            .is_ok()
        );
        assert!(
            refuse_reserved_strict_field(&strict(), "t", GuardScope::InjectOnly, &fields).is_ok()
        );
    }
}
