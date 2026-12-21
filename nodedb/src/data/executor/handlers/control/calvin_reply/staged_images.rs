// SPDX-License-Identifier: BUSL-1.1

//! Turn the rows a Calvin `RETURNING` plan staged into the images its stage
//! response carries.

use nodedb_types::Value;

use crate::bridge::envelope::ErrorCode;
use crate::data::executor::handlers::rls_eval::rls_check_value;
use crate::data::executor::response_codec::{StagedImageRow, StagedPlanImages};

/// The rows a `RETURNING` plan wrote, in write order: each row's stable
/// identity bytes beside its full source document.
#[derive(Debug, Default)]
pub(super) struct PlanRows {
    pub keys: Vec<Vec<u8>>,
    pub docs: Vec<Value>,
}

impl PlanRows {
    pub(super) fn push(&mut self, key: Vec<u8>, doc: Value) {
        self.keys.push(key);
        self.docs.push(doc);
    }

    /// Rows that carry no key, as timeseries points. Each row's key is its
    /// ordinal, big-endian.
    pub(super) fn keyed_by_ordinal(docs: Vec<Value>) -> Result<Self, ErrorCode> {
        let keys = (0..docs.len())
            .map(|ordinal| ordinal_of(ordinal).map(|ordinal| ordinal.to_be_bytes().to_vec()))
            .collect::<Result<Vec<_>, ErrorCode>>()?;
        Ok(Self { keys, docs })
    }
}

/// The images of the plan at slice index `plan`. A row the read policy
/// `rls_filters` hides carries no image, and the rest keep their ordinals.
pub(super) fn plan_images(
    plan: u32,
    collection: &str,
    rls_filters: &[u8],
    rows: PlanRows,
    crs: &nodedb_crs::CrsContext<'_>,
) -> Result<StagedPlanImages, ErrorCode> {
    let PlanRows { keys, docs } = rows;
    if keys.len() != docs.len() {
        return Err(ErrorCode::Internal {
            detail: format!(
                "calvin RETURNING: plan {plan} on '{collection}' staged {} keys for {} rows",
                keys.len(),
                docs.len()
            ),
        });
    }
    let mut images = Vec::with_capacity(docs.len());
    for (ordinal, (key, doc)) in keys.into_iter().zip(docs).enumerate() {
        if !matches!(doc, Value::Object(_)) {
            return Err(ErrorCode::Internal {
                detail: format!(
                    "calvin RETURNING: row {ordinal} of plan {plan} on '{collection}' is not \
                     an object"
                ),
            });
        }
        if !rls_check_value(rls_filters, &doc, crs) {
            continue;
        }
        images.push(StagedImageRow {
            key,
            ordinal: ordinal_of(ordinal)?,
            fields: doc,
        });
    }
    Ok(StagedPlanImages {
        plan,
        collection: collection.to_owned(),
        rows: images,
        rejected: 0,
    })
}

fn ordinal_of(ordinal: usize) -> Result<u32, ErrorCode> {
    u32::try_from(ordinal).map_err(|_| ErrorCode::Internal {
        detail: format!("calvin RETURNING: row ordinal {ordinal} exceeds u32"),
    })
}

#[cfg(test)]
#[path = "staged_images_tests.rs"]
mod tests;
