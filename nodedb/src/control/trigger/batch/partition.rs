// SPDX-License-Identifier: BUSL-1.1

//! Branch partitioning for RowAtATime triggers.
//!
//! When a trigger has row-dependent control flow (different DML targets per
//! IF branch), the batch is partitioned by the branch predicate. Each partition
//! is dispatched separately with its own bindings.
//!
//! Circuit breaker: if partitioning produces more than `max_partitions` groups,
//! fall back to row-at-a-time to avoid memory spikes.

use super::collector::TriggerBatchRow;

/// Default maximum partitions before circuit breaker triggers.
pub const DEFAULT_MAX_PARTITIONS: usize = 32;

/// A partition of rows that share the same branch path.
#[derive(Debug)]
pub struct BatchPartition {
    /// Partition key (e.g., the value that determined the branch).
    pub key: String,
    /// Indices into the original batch for rows in this partition.
    pub row_indices: Vec<usize>,
}

/// Result of partitioning a batch.
pub enum PartitionResult {
    /// Partitioning succeeded within the circuit breaker limit.
    Partitions(Vec<BatchPartition>),
    /// Too many partitions — fall back to row-at-a-time execution.
    CircuitBroken { partition_count: usize },
}

/// Partition a batch of rows by a key extracted from each row.
///
/// `key_fn` maps each row to a partition key (e.g., the branch a row takes
/// in an IF/ELSE trigger body). Rows with the same key go to the same partition.
///
/// If the number of unique keys exceeds `max_partitions`, returns
/// `CircuitBroken` and the caller should fall back to row-at-a-time.
pub fn partition_batch<F>(
    rows: &[TriggerBatchRow],
    max_partitions: usize,
    key_fn: F,
) -> PartitionResult
where
    F: Fn(&TriggerBatchRow) -> String,
{
    let mut partitions: std::collections::HashMap<String, Vec<usize>> =
        std::collections::HashMap::new();

    for (idx, row) in rows.iter().enumerate() {
        let key = key_fn(row);
        partitions.entry(key).or_default().push(idx);

        // Early exit if we exceed the limit.
        if partitions.len() > max_partitions {
            return PartitionResult::CircuitBroken {
                partition_count: partitions.len(),
            };
        }
    }

    let result = partitions
        .into_iter()
        .map(|(key, row_indices)| BatchPartition { key, row_indices })
        .collect();

    PartitionResult::Partitions(result)
}

/// Partition rows by a field value from NEW fields.
///
/// Convenience wrapper: extracts `field_name` from each row's NEW fields
/// and emits a type-tagged key so values of different types (or missing vs
/// null/string) never collide.
pub fn partition_by_field(
    rows: &[TriggerBatchRow],
    field_name: &str,
    max_partitions: usize,
) -> PartitionResult {
    partition_batch(rows, max_partitions, |row| {
        row.new_fields()
            .and_then(|m| m.get(field_name))
            .map(typed_partition_key)
            .unwrap_or_else(|| "missing".to_string())
    })
}

fn typed_partition_key(value: &nodedb_types::Value) -> String {
    match value {
        nodedb_types::Value::Null => "null".to_string(),
        nodedb_types::Value::Bool(b) => format!("bool:{b}"),
        nodedb_types::Value::Integer(i) => format!("int:{i}"),
        nodedb_types::Value::Float(f) => format!("float:{:016x}", f.to_bits()),
        nodedb_types::Value::String(s) => format!("str:{s}"),
        other => format!("other:{}", other.to_sql_literal()),
    }
}

#[cfg(test)]
#[path = "partition_tests.rs"]
mod tests;
