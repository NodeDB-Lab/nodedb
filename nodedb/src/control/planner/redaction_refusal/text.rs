// SPDX-License-Identifier: BUSL-1.1

//! Refusal of full-text reads over a redacted column.
//!
//! A text match and a BM25 score are computed in the Data Plane over the
//! stored text, which is never redacted. `WHERE text_match(ssn, '123')`
//! selects rows by the stored `ssn`, and `bm25_score(ssn, '123')` returns a
//! number derived from it, so masking the result rows protects nothing. The
//! whole-document index (`text_match(*, q)`) reads every text field, so any
//! rule on the collection covers it.

use nodedb_physical::physical_plan::{TextOp, TextScoreSpec};
use nodedb_types::QualifiedCollection;

use super::lookup::RefusalCtx;

/// Refuse a text op that reads a redacted column. Exhaustive over [`TextOp`]
/// so a new text operation forces a decision here.
pub(super) fn refuse_text_op(op: &TextOp, ctx: &RefusalCtx<'_>) -> crate::Result<()> {
    match op {
        TextOp::Search {
            collection,
            field,
            scores,
            ..
        }
        | TextOp::PhraseSearch {
            collection,
            field,
            scores,
            ..
        } => {
            refuse_text_field(ctx, collection, field.as_deref(), "text_match")?;
            refuse_scores(ctx, collection, scores)
        }
        TextOp::BM25ScoreScan {
            collection, scores, ..
        } => refuse_scores(ctx, collection, scores),
        TextOp::HybridSearch {
            collection,
            text_field,
            ..
        }
        | TextOp::HybridSearchTriple {
            collection,
            text_field,
            ..
        } => refuse_text_field(ctx, collection, text_field.as_deref(), "the text leg"),
        // Index writes, analyzer configuration, and an index rebuild return
        // no column values.
        TextOp::FtsIndexDoc { .. }
        | TextOp::FtsDeleteDoc { .. }
        | TextOp::SetTextConfig { .. }
        | TextOp::RebuildIndex { .. } => Ok(()),
    }
}

fn refuse_scores(
    ctx: &RefusalCtx<'_>,
    collection: &QualifiedCollection,
    scores: &[TextScoreSpec],
) -> crate::Result<()> {
    scores.iter().try_for_each(|spec| {
        refuse_text_field(ctx, collection, spec.field.as_deref(), "bm25_score")
    })
}

/// Refuse when `field` is redacted, or when `field` is `None` (the
/// whole-document index) and any rule covers the collection.
fn refuse_text_field(
    ctx: &RefusalCtx<'_>,
    collection: &QualifiedCollection,
    field: Option<&str>,
    reader: &str,
) -> crate::Result<()> {
    let collection = collection.as_str();
    if collection.is_empty() {
        return Ok(());
    }
    match field {
        Some(field) if ctx.field_is_redacted(collection, field) => Err(ctx.refusal(format!(
            "column '{field}' on '{collection}' is redacted for this role: {reader} over a \
             redacted column is not permitted — the match and score are computed over the \
             stored text, so masking the result would not protect it"
        ))),
        Some(_) => Ok(()),
        None if ctx.collection_is_redacted(collection) => Err(ctx.refusal(format!(
            "'{collection}' has redacted columns for this role: {reader} over the whole \
             document is not permitted — it reads every text column, including the \
             redacted ones"
        ))),
        None => Ok(()),
    }
}

#[cfg(test)]
#[path = "text_tests.rs"]
mod tests;
