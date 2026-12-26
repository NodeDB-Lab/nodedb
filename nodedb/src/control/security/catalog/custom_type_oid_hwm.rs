// SPDX-License-Identifier: BUSL-1.1

//! Durable OID allocator for the `_system.custom_type_oid_hwm` table.
//!
//! Singleton table — one row keyed `"global"` holding the highest custom-type
//! OID ever assigned. A pgwire client reads an OID as the identity of one type,
//! so two distinct types must never share one. The counter therefore spans
//! every database and tenant, and `DROP TYPE` never lowers it.
//!
//! This is the same durable-counter idiom the tenant-id allocator uses; see
//! [`super::tenant_id_hwm`]. Assignment takes the max of this counter and the
//! OIDs present in `_system.custom_types`, so a catalog restored from a backup
//! self-heals on the next assignment instead of colliding with a stored type.
//!
//! [`SystemCatalog::put_custom_type_assigning_oid`] is the sole authority on
//! which OID a type carries. It ignores the OID on the record handed to it and
//! derives the value from stored state alone. In cluster mode it runs from the
//! metadata applier on every node, in identical log order, over identical redb
//! state, so every node computes the same OID for the same entry. Two `CREATE
//! TYPE` statements that race on two nodes reach the log in some order, and
//! the second one to apply is assigned past the first on every node at once.

use redb::ReadableTable;

use super::custom_types::{StoredCustomType, custom_type_key};
use super::types::{CUSTOM_TYPES, SystemCatalog, catalog_err};

/// Redb table: singleton `"global"` -> highest assigned custom-type OID (`u32`).
pub(super) const CUSTOM_TYPE_OID_HWM: redb::TableDefinition<&str, u32> =
    redb::TableDefinition::new("_system.custom_type_oid_hwm");

/// Singleton row key.
const HWM_KEY: &str = "global";

/// Floor for user-defined type OIDs. PostgreSQL built-in OIDs end well below
/// 10000 and extension OIDs start at 16384, so 70000 leaves both ranges clear.
/// The first assigned OID is `USER_TYPE_OID_BASE + 1`.
pub const USER_TYPE_OID_BASE: u32 = 70_000;

impl SystemCatalog {
    /// Write a custom type, assigning its OID.
    ///
    /// The `oid` on `def` is ignored. A proposing node cannot know which OID a
    /// type will carry, because a concurrent statement on another node reaches
    /// the log first as often as not. The value comes from stored state, which
    /// every node holds identically at a given log position.
    ///
    /// A type that already exists keeps the OID it was assigned: `ALTER TYPE
    /// ADD VALUE` ships a full record, and a pgwire client that cached the old
    /// OID must keep resolving the same type. A type that does not exist is
    /// assigned an OID strictly greater than every stored OID and than the
    /// counter, and the counter advances to it.
    ///
    /// Returns the record as written. The caller registers that record, not
    /// the one it passed in — only this method knows the assigned OID.
    pub fn put_custom_type_assigning_oid(
        &self,
        def: &StoredCustomType,
    ) -> crate::Result<StoredCustomType> {
        let key = custom_type_key(def.database_id, def.tenant_id, &def.name);
        let write_txn = self
            .db
            .begin_write()
            .map_err(|e| catalog_err("custom_type_oid_hwm write txn", e))?;
        let effective;
        {
            let mut types = write_txn
                .open_table(CUSTOM_TYPES)
                .map_err(|e| catalog_err("open custom_types", e))?;
            let existing_oid = types
                .get(key.as_str())
                .map_err(|e| catalog_err("get custom type", e))?
                .map(|v| {
                    zerompk::from_msgpack::<StoredCustomType>(v.value())
                        .map_err(|e| catalog_err("deserialize custom type", e))
                })
                .transpose()?
                .map(|t| t.oid);

            let oid = match existing_oid {
                Some(oid) => oid,
                None => {
                    let mut hwm = write_txn
                        .open_table(CUSTOM_TYPE_OID_HWM)
                        .map_err(|e| catalog_err("open custom_type_oid_hwm", e))?;
                    let stored = hwm
                        .get(HWM_KEY)
                        .map_err(|e| catalog_err("get custom_type_oid_hwm", e))?
                        .map(|v| v.value())
                        .unwrap_or(0);
                    let mut floor = stored.max(USER_TYPE_OID_BASE);
                    for entry in types
                        .range(..)
                        .map_err(|e| catalog_err("range custom_types", e))?
                    {
                        let (_, value) = entry.map_err(|e| catalog_err("read custom type", e))?;
                        let t = zerompk::from_msgpack::<StoredCustomType>(value.value())
                            .map_err(|e| catalog_err("deserialize custom type", e))?;
                        floor = floor.max(t.oid);
                    }
                    let assigned = next_oid(floor)?;
                    hwm.insert(HWM_KEY, assigned)
                        .map_err(|e| catalog_err("insert custom_type_oid_hwm", e))?;
                    assigned
                }
            };

            effective = StoredCustomType { oid, ..def.clone() };
            let bytes = zerompk::to_msgpack_vec(&effective)
                .map_err(|e| catalog_err("serialize custom type", e))?;
            types
                .insert(key.as_str(), bytes.as_slice())
                .map_err(|e| catalog_err("insert custom type", e))?;
        }
        write_txn
            .commit()
            .map_err(|e| catalog_err("custom_type_oid_hwm commit", e))?;
        Ok(effective)
    }
}

/// The OID that follows `floor`, or a typed error when the range is spent.
///
/// OIDs are `u32` and a wrap would hand a live type's identity to a new one,
/// which is the exact defect the counter exists to prevent. The range is
/// refused instead.
fn next_oid(floor: u32) -> crate::Result<u32> {
    floor.checked_add(1).ok_or(crate::Error::LimitExceeded {
        limit_name: "custom_type_oid",
        value: floor as u64,
        max: (u32::MAX - 1) as u64,
    })
}

#[cfg(test)]
#[path = "custom_type_oid_hwm_tests.rs"]
mod tests;
