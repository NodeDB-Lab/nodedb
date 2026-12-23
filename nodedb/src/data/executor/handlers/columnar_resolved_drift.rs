// SPDX-License-Identifier: BUSL-1.1

//! The check a resolved columnar write runs before its first change: every
//! row the Control Plane read is still there, at the version it read.

use nodedb_columnar::pk_index::encode_pk;
use nodedb_types::Value;

use crate::bridge::envelope::ErrorCode;

/// Check that each key of `pks` is bound, at its version in
/// `expected_versions` when the write names versions. `OllpRetryRequired`
/// asks the caller to resolve again.
pub(in crate::data::executor) fn check_resolved_drift<'a>(
    engine: &nodedb_columnar::MutationEngine,
    pks: impl ExactSizeIterator<Item = &'a Value>,
    expected_versions: Option<&[i64]>,
    op_name: &str,
) -> Result<(), ErrorCode> {
    match expected_versions {
        Some(versions) => {
            if pks.len() != versions.len() {
                return Err(ErrorCode::Internal {
                    detail: format!(
                        "columnar resolved {op_name}: row count ({}) differs from expected_versions ({})",
                        pks.len(),
                        versions.len()
                    ),
                });
            }
            for (pk, &expected) in pks.zip(versions) {
                let pk_bytes = encode_pk(pk);
                if engine.row_sys_from_by_pk(&pk_bytes) != Some(expected) {
                    return Err(ErrorCode::OllpRetryRequired);
                }
            }
        }
        None => {
            for pk in pks {
                let pk_bytes = encode_pk(pk);
                if engine.pk_index().get(&pk_bytes).is_none() {
                    return Err(ErrorCode::OllpRetryRequired);
                }
            }
        }
    }
    Ok(())
}
