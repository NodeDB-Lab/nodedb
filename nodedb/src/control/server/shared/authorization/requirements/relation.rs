//! The grant-store name of a requirement's relation.

use nodedb_types::{CollectionKey, CollectionKeyError, DatabaseId};

/// The grant-store name of a relation a requirement names in `database_id`.
///
/// A plan collection carries its database's qualifier. A provider relation,
/// such as a catalog table or a continuous aggregate, is named bare. Both
/// resolve through [`CollectionKey::from_relation_name`].
pub fn relation_grant_name(
    database_id: DatabaseId,
    name: &str,
) -> Result<&str, CollectionKeyError> {
    CollectionKey::from_relation_name(database_id, name).map(|key| key.name())
}

#[cfg(test)]
#[path = "relation_tests.rs"]
mod tests;
