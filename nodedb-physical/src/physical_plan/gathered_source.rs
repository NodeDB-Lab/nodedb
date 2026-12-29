// SPDX-License-Identifier: Apache-2.0

//! Where the rows of a coordinator-gathered
//! [`crate::physical_plan::QueryOp::ProviderScan`] were read from.

/// One resource the plan behind a gathered `ProviderScan` read.
///
/// The coordinator replaces a gathered child plan (a join input, a
/// post-processed body, an aggregate input, a set-operation branch) with a
/// `ProviderScan` of its rows. The task is authorized again after that
/// replacement. Each source keeps the requirement the child had, so that
/// check demands what the check of the child demanded.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub enum GatheredSource {
    /// The child read this collection. It requires Read on it.
    Collection(String),
    /// The child emitted a stored column under another name. It adds no
    /// requirement: the collection it was read from is a source of its own.
    Renamed(RenamedColumn),
    /// The child read no collection at this point, such as constant rows.
    /// It requires tenant-wide Read.
    Tenant,
    /// The child emitted merged join rows keyed `qualifier.column`. It adds
    /// no authorization requirement; the execution handlers expose left-wins
    /// bare column names for lookup and evaluation without sniffing row keys.
    ///
    /// It names the qualifier of every join side. An unmatched row of an outer
    /// join holds no key of the missing side, so the row alone cannot tell a
    /// column of that side, which is NULL, from a name no side owns.
    MergedJoin(Vec<String>),
}

/// A stored column a plan emits under another name.
///
/// A redaction rule names the stored column. The rows of the plan carry the
/// value under `output`, so the masking pass needs this record to find it.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct RenamedColumn {
    /// The name the rows carry the value under. A column of a join side is
    /// qualified with that side's name.
    pub output: String,
    /// The collection that stores the column, qualified for its database.
    pub collection: String,
    /// The stored column.
    pub column: String,
}

impl RenamedColumn {
    /// Whether a row holds this column under `key`.
    ///
    /// Two qualified names match only when they are equal. A name without a
    /// qualifier matches by its column part, so a row that drops or adds the
    /// qualifier cannot hide the value.
    pub fn is_under(&self, key: &str) -> bool {
        if self.output == key {
            return true;
        }
        match (self.output.rsplit_once('.'), key.rsplit_once('.')) {
            (Some((_, output)), None) => output == key,
            (None, Some((_, column))) => self.output == column,
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::RenamedColumn;

    fn renamed(output: &str) -> RenamedColumn {
        RenamedColumn {
            output: output.into(),
            collection: "people".into(),
            column: "ssn".into(),
        }
    }

    #[test]
    fn a_bare_name_matches_by_column_and_a_qualified_name_matches_its_side() {
        assert!(renamed("s").is_under("s"));
        assert!(renamed("s").is_under("u.s"));
        assert!(renamed("u.s").is_under("s"));
        assert!(renamed("u.s").is_under("u.s"));
        assert!(!renamed("u.s").is_under("b.s"));
        assert!(!renamed("s").is_under("name"));
    }
}
