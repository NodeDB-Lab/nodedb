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
pub(in crate::data::executor) fn entries_for(
    def: &BalancedDef,
    images: &RowImages<'_>,
) -> Vec<BalancedEntry> {
    match images {
        RowImages::Insert { new_doc } => extract_entry_value(def, new_doc).into_iter().collect(),
        RowImages::Delete { old_doc } => extract_entry_value(def, old_doc)
            .map(BalancedEntry::negated)
            .into_iter()
            .collect(),
        RowImages::Update { old_doc, new_doc } => extract_entry_value(def, old_doc)
            .map(BalancedEntry::negated)
            .into_iter()
            .chain(extract_entry_value(def, new_doc))
            .collect(),
    }
}

/// Render a scalar typed group key (`TEXT`, `INT`, `UUID`, `ULID`, `BOOL`) to
/// its canonical text form, aligned with materialized-sum and period-lock keys.
fn value_group_key(value: &nodedb_types::Value) -> Option<String> {
    match value {
        nodedb_types::Value::String(s)
        | nodedb_types::Value::Uuid(s)
        | nodedb_types::Value::Ulid(s) => Some(s.clone()),
        nodedb_types::Value::Integer(i) => Some(i.to_string()),
        nodedb_types::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Render a scalar JSON group key (`string`, exact integer, `bool`) to text.
fn json_group_key(value: &serde_json::Value) -> Option<String> {
    match value {
        serde_json::Value::String(s) => Some(s.clone()),
        serde_json::Value::Number(n) if n.is_i64() || n.is_u64() => Some(n.to_string()),
        serde_json::Value::Bool(b) => Some(b.to_string()),
        _ => None,
    }
}

/// Extract a balanced entry from a typed document using the constraint definition.
///
/// Returns `None` if any required field is missing (the row is not part of
/// the balanced group and is ignored by the constraint).
pub fn extract_entry_value(def: &BalancedDef, doc: &nodedb_types::Value) -> Option<BalancedEntry> {
    let nodedb_types::Value::Object(obj) = doc else {
        return None;
    };

    let group_key = obj.get(&def.group_key_column).and_then(value_group_key)?;

    let entry_type = match obj.get(&def.entry_type_column)? {
        nodedb_types::Value::String(s) => s.clone(),
        _ => return None,
    };

    let amount = crate::query::value_to_decimal(obj.get(&def.amount_column)?)?;

    Some(BalancedEntry {
        group_key,
        entry_type,
        amount,
    })
}

/// Extract a balanced entry from a JSON document using the constraint definition.
///
/// Returns `None` if any required field is missing (the row is not part of
/// the balanced group and is ignored by the constraint).
pub fn extract_entry(def: &BalancedDef, doc: &serde_json::Value) -> Option<BalancedEntry> {
    let obj = doc.as_object()?;

    let group_key = obj.get(&def.group_key_column).and_then(json_group_key)?;

    let entry_type = obj
        .get(&def.entry_type_column)?
        .as_str()
        .map(String::from)?;

    let amount = extract_decimal(obj.get(&def.amount_column)?)?;

    Some(BalancedEntry {
        group_key,
        entry_type,
        amount,
    })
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
        // Unknown entry_type values are ignored (not debits or credits).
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

/// Extract a Decimal from a JSON value (number or string).
fn extract_decimal(v: &serde_json::Value) -> Option<Decimal> {
    match v {
        serde_json::Value::Number(n) => {
            // Try i64 first (exact), then f64 (lossy but common in JSON).
            if let Some(i) = n.as_i64() {
                Some(Decimal::from(i))
            } else {
                n.as_f64().and_then(|f| Decimal::try_from(f).ok())
            }
        }
        serde_json::Value::String(s) => s.parse::<Decimal>().ok(),
        _ => None,
    }
}

#[cfg(test)]
#[path = "balanced_tests.rs"]
mod tests;
