// SPDX-License-Identifier: BUSL-1.1

//! The `RETURNING` images a Calvin stage answers with.
//!
//! A stage response carries one entry per local plan that carries
//! `RETURNING`. Each row is the full source image the plan staged, before
//! projection, with the caller's read policy applied. The participant leader
//! keys the entries by plan index and evaluates the response from them.

use nodedb_types::Value;

/// Every `RETURNING` plan's images of one stage, in plan order.
#[derive(Debug, Clone, Default, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct StagedReturningImages {
    pub plans: Vec<StagedPlanImages>,
}

/// The images one `RETURNING` plan staged.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct StagedPlanImages {
    /// Index of the plan in the stage's local plan slice.
    pub plan: u32,
    /// The collection the plan writes, as the Data Plane keys it.
    pub collection: String,
    /// The rows the read policy shows, in the order the plan wrote them.
    pub rows: Vec<StagedImageRow>,
    /// The lines a timeseries ingest rejects, as its install counts them.
    /// Zero for every other plan.
    pub rejected: u64,
}

/// One row image of a `RETURNING` plan.
#[derive(Debug, Clone, PartialEq, zerompk::ToMessagePack, zerompk::FromMessagePack)]
#[msgpack(map)]
pub(crate) struct StagedImageRow {
    /// The row's stable identity bytes. Never a user-visible field.
    pub key: Vec<u8>,
    /// The row's position among every row the plan wrote, counted before the
    /// read policy hides any.
    pub ordinal: u32,
    /// The full source row: a `Value::Object` in its tagged encoding, so
    /// every value keeps its type.
    pub fields: Value,
}

#[cfg(test)]
#[path = "stage_images_tests.rs"]
mod tests;
