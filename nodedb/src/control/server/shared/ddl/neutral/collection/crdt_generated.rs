// SPDX-License-Identifier: BUSL-1.1

//! The CRDT collection rule for `GENERATED ALWAYS AS (expr)` fields.

use crate::control::server::shared::ddl::result::DdlError;

/// Refuse a generated field on a CRDT collection.
///
/// Every replica merges a CRDT collection's state on its own. A server-computed
/// field diverges from the replica that produced the delta. It also goes stale
/// under per-field last-writer-wins. A field that is not generated is accepted.
pub(crate) fn refuse_crdt_generated_field(
    crdt: bool,
    field_name: &str,
    is_generated: bool,
) -> Result<(), DdlError> {
    if !crdt || !is_generated {
        return Ok(());
    }
    Err(DdlError::new(
        "0A000",
        format!(
            "field '{field_name}': GENERATED ALWAYS AS is not supported on a CRDT collection; \
             its state is merged by every replica"
        ),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_field_on_crdt_is_refused() {
        let e = refuse_crdt_generated_field(true, "tax", true).expect_err("must refuse");
        assert_eq!(e.sqlstate, "0A000");
        assert_eq!(
            e.message,
            "field 'tax': GENERATED ALWAYS AS is not supported on a CRDT collection; its state \
             is merged by every replica"
        );
    }

    #[test]
    fn generated_field_on_non_crdt_is_accepted() {
        assert!(refuse_crdt_generated_field(false, "tax", true).is_ok());
    }

    #[test]
    fn plain_field_on_crdt_is_accepted() {
        assert!(refuse_crdt_generated_field(true, "price", false).is_ok());
    }
}
