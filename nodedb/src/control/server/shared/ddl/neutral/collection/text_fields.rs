// SPDX-License-Identifier: BUSL-1.1

//! The fields a collection's full-text inverted index holds, and the analysis
//! it applies, derived from the catalog's full-text index records.

use std::collections::HashMap;

use nodedb_physical::physical_plan::TextFieldSet;

use crate::bootstrap::constraint_reconcile::CollectionSource;
use crate::control::security::catalog::{
    IndexKind, IndexRecordState, StoredCollection, StoredIndexRecord,
};

/// The full-text field set of `coll`, read from its own index records.
///
/// A `Building` or inactive record names indexed fields: a write during an
/// index build must already index the new field. A `Dropping` record names
/// nothing, so no write indexes a field a `DROP INDEX` is removing.
pub(crate) fn text_field_set<S: CollectionSource + ?Sized>(
    catalog: &S,
    coll: &StoredCollection,
) -> crate::Result<TextFieldSet> {
    let records =
        catalog.index_records_for_collection(coll.database_id, coll.tenant_id, &coll.name)?;
    text_field_set_of(
        records
            .iter()
            .filter(|record| record.collection == coll.name),
    )
}

/// The full-text field set of every collection `records` names, keyed by
/// collection name. A collection with no full-text record is absent.
///
/// A boot seed lists a tenant's records once and reads every collection's
/// set from this map. Records of one collection that name different
/// analysis are an error.
pub(crate) fn text_field_sets_by_collection(
    records: &[StoredIndexRecord],
) -> crate::Result<HashMap<String, TextFieldSet>> {
    let mut grouped: HashMap<&str, Vec<&StoredIndexRecord>> = HashMap::new();
    for record in records {
        if record.kind == IndexKind::FullText {
            grouped
                .entry(record.collection.as_str())
                .or_default()
                .push(record);
        }
    }
    grouped
        .into_iter()
        .map(|(collection, records)| Ok((collection.to_string(), text_field_set_of(records)?)))
        .collect()
}

/// The field set of the full-text records among `records`.
///
/// A `Building` record names indexed fields. A `Ready` record names indexed
/// and readable fields. A `Dropping` record counts for neither. Records that
/// name different analysis are an error.
fn text_field_set_of<'a>(
    records: impl IntoIterator<Item = &'a StoredIndexRecord>,
) -> crate::Result<TextFieldSet> {
    let records: Vec<&StoredIndexRecord> = records.into_iter().collect();
    let (analyzer, fuzzy_default) = super::text_analysis::analysis_of(records.iter().copied())?;
    let mut indexed = Vec::new();
    let mut readable = Vec::new();
    for record in records {
        if record.kind != IndexKind::FullText {
            continue;
        }
        match record.state {
            IndexRecordState::Ready => readable.extend(record.fields.iter().cloned()),
            IndexRecordState::Building => indexed.extend(record.fields.iter().cloned()),
            IndexRecordState::Dropping => {}
        }
    }
    Ok(TextFieldSet::new(indexed, readable).with_analysis(analyzer, fuzzy_default))
}

#[cfg(test)]
#[path = "text_fields_tests.rs"]
mod tests;
