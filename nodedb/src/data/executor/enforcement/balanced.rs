// SPDX-License-Identifier: BUSL-1.1

//! BALANCED constraint: at the end of a write boundary, for each distinct
//! group_key value, `SUM(amount WHERE entry_type = debit_value)` must equal
//! `SUM(amount WHERE entry_type = credit_value)`.
//!
//! The boundary is a single transaction (cross-transaction balance is an
//! application concern), and an autocommit statement IS a transaction — so a
//! statement that writes one leg of a journal on its own is unbalanced by the
//! definition and is refused.
//!
//! Every mutation a boundary performs contributes, with the sign of its effect
//! on the stored set: an INSERT adds its post-image, a DELETE subtracts its
//! pre-image, and an UPDATE does both. A boundary that only ever added would
//! let a transaction remove one leg of a balanced journal and still pass, which
//! is the same "unbalanced ledger" state the constraint exists to refuse.

use rust_decimal::Decimal;
use std::collections::BTreeMap;

use crate::data::executor::enforcement::images::RowImages;
use nodedb_physical::physical_plan::BalancedDef;

/// One row image's signed contribution to a boundary's balance.
pub struct BalancedEntry {
    /// Value of the group_key column (e.g. journal_id).
    pub group_key: String,
    /// Value of the entry_type column (e.g. "DEBIT" or "CREDIT").
    pub entry_type: String,
    /// Monetary amount, NEGATIVE for a pre-image the boundary removed.
    pub amount: Decimal,
}

impl BalancedEntry {
    /// The same entry as the removal of the row it describes.
    fn negated(self) -> Self {
        Self {
            group_key: self.group_key,
            entry_type: self.entry_type,
            amount: -self.amount,
        }
    }
}

/// The signed entries one write contributes to its boundary's balance.
///
/// The mutation shape decides the signs, which is why this takes [`RowImages`]
/// rather than a document plus a flag: a caller cannot describe a delete as an
/// insert, and an update always carries both legs — the old contribution out,
/// the new one in.
///
/// A new row that is a debit or a credit and holds a group key or an amount
/// the definition cannot read is refused: its leg has no weight, so no sum
/// over the group is true. A stored row like that counted for nothing, and
/// its removal counts for nothing.
pub(in crate::data::executor) fn entries_for(
    collection: &str,
    def: &BalancedDef,
    images: &RowImages<'_>,
) -> crate::Result<Vec<BalancedEntry>> {
    let removed = |doc| {
        read_entry(def, doc)
            .ok()
            .flatten()
            .map(BalancedEntry::negated)
    };
    let added = |doc| {
        read_entry(def, doc).map_err(|unreadable| crate::Error::BalanceViolation {
            collection: collection.to_string(),
            detail: format!(
                "column '{}' of a debit or credit row holds {}, which is no {}",
                unreadable.column, unreadable.value, unreadable.expected
            ),
        })
    };
    Ok(match images {
        RowImages::Insert { new_doc } => added(new_doc)?.into_iter().collect(),
        RowImages::Delete { old_doc } => removed(old_doc).into_iter().collect(),
        RowImages::Update { old_doc, new_doc } => removed(old_doc)
            .into_iter()
            .chain(added(new_doc)?)
            .collect(),
    })
}

/// A present field of a debit or credit row that the definition cannot read.
#[derive(Debug)]
struct UnreadableLeg {
    column: String,
    value: String,
    expected: &'static str,
}

/// The text a group key or an entry type is compared by, one text for equal
/// values: the document index's rule.
fn key_text(value: &nodedb_types::Value) -> Option<String> {
    match value {
        nodedb_types::Value::String(text) => Some(text.clone()),
        other => crate::engine::document::store::index_value_text(other),
    }
}

/// Read a balanced entry from a typed document.
///
/// `None` when a required field is missing or NULL, or when the entry type is
/// neither the debit nor the credit value: the row is not part of a group.
fn read_entry(
    def: &BalancedDef,
    doc: &nodedb_types::Value,
) -> Result<Option<BalancedEntry>, UnreadableLeg> {
    let nodedb_types::Value::Object(obj) = doc else {
        return Ok(None);
    };
    let field = |column: &str| obj.get(column).filter(|value| !value.is_null());
    let unreadable = |column: &str, value: &nodedb_types::Value, expected| UnreadableLeg {
        column: column.to_string(),
        value: value.to_string(),
        expected,
    };

    let Some(entry_type) = field(&def.entry_type_column)
        .and_then(key_text)
        .filter(|kind| *kind == def.debit_value || *kind == def.credit_value)
    else {
        return Ok(None);
    };
    let (Some(group), Some(amount)) = (field(&def.group_key_column), field(&def.amount_column))
    else {
        return Ok(None);
    };
    Ok(Some(BalancedEntry {
        group_key: key_text(group)
            .ok_or_else(|| unreadable(&def.group_key_column, group, "scalar group key"))?,
        entry_type,
        amount: crate::query::value_to_decimal(amount)
            .ok_or_else(|| unreadable(&def.amount_column, amount, "number"))?,
    }))
}

/// Validate the balanced constraint across every entry a boundary produced.
///
/// Groups entries by `group_key`, then for each group checks that
/// `SUM(debit amounts) == SUM(credit amounts)`. Returns the violation of the
/// first unbalanced group in group-key byte order, or `Ok(())` if all groups
/// are balanced. The order is fixed, so every replica names the same group.
pub fn check_balanced(
    collection: &str,
    def: &BalancedDef,
    entries: &[BalancedEntry],
) -> crate::Result<()> {
    // Group by group_key → (debit_sum, credit_sum), in key byte order.
    let mut groups: BTreeMap<&str, (Decimal, Decimal)> = BTreeMap::new();

    for entry in entries {
        let (debit_sum, credit_sum) = groups.entry(&entry.group_key).or_default();
        if entry.entry_type == def.debit_value {
            add_to_group_sum(collection, &entry.group_key, debit_sum, entry.amount)?;
        } else if entry.entry_type == def.credit_value {
            add_to_group_sum(collection, &entry.group_key, credit_sum, entry.amount)?;
        }
    }

    for (group_key, (debit_sum, credit_sum)) in groups {
        if let Some(violation) = group_violation(collection, group_key, debit_sum, credit_sum) {
            return Err(violation);
        }
    }

    Ok(())
}

/// Add `amount` to one side of group `group_key`. A sum outside the DECIMAL
/// range is refused, because no comparison of the two sides holds for it.
pub(in crate::data::executor) fn add_to_group_sum(
    collection: &str,
    group_key: &str,
    sum: &mut Decimal,
    amount: Decimal,
) -> crate::Result<()> {
    *sum = sum
        .checked_add(amount)
        .ok_or_else(|| crate::Error::NumericValueOutOfRange {
            detail: format!(
                "BALANCED sum of group '{group_key}' in '{collection}' is out of the DECIMAL range"
            ),
        })?;
    Ok(())
}

/// The refusal of group `group_key` of `collection` when its summed debits
/// differ from its summed credits. `None` when they match.
pub(in crate::data::executor) fn group_violation(
    collection: &str,
    group_key: &str,
    debit_sum: Decimal,
    credit_sum: Decimal,
) -> Option<crate::Error> {
    (debit_sum != credit_sum).then(|| crate::Error::BalanceViolation {
        collection: collection.to_string(),
        detail: format!("group '{group_key}': debits {debit_sum} != credits {credit_sum}"),
    })
}

#[cfg(test)]
#[path = "balanced_tests.rs"]
mod tests;
