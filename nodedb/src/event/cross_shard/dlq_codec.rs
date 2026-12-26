// SPDX-License-Identifier: BUSL-1.1

//! MessagePack form of a cross-shard DLQ entry.
//!
//! An entry is a positional array. The first 14 slots hold the fields every
//! stored entry carries. Slot 15 holds `database_id`. An entry with 14 slots
//! predates database scoping and decodes into the default database.

use nodedb_types::DatabaseId;
use zerompk::{FromMessagePack, Read, ToMessagePack, Write};

use super::CrossShardDlqEntry;

/// Slots of an entry stored before database scoping.
const UNSCOPED_SLOTS: usize = 14;
/// Slots of an entry that carries `database_id`.
const SCOPED_SLOTS: usize = UNSCOPED_SLOTS + 1;

impl ToMessagePack for CrossShardDlqEntry {
    fn write<W: Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        writer.write_array_len(SCOPED_SLOTS)?;
        writer.write_u64(self.entry_id)?;
        writer.write_u64(self.tenant_id)?;
        writer.write_string(&self.source_collection)?;
        writer.write_string(&self.sql)?;
        writer.write_u32(self.source_vshard)?;
        writer.write_u32(self.target_vshard)?;
        writer.write_u64(self.target_node)?;
        writer.write_u64(self.source_lsn)?;
        writer.write_u64(self.source_sequence)?;
        writer.write_string(&self.origin)?;
        writer.write_string(&self.error)?;
        writer.write_u32(self.retry_count)?;
        writer.write_u64(self.created_at)?;
        writer.write_boolean(self.resolved)?;
        writer.write_u64(self.database_id)
    }
}

impl<'a> FromMessagePack<'a> for CrossShardDlqEntry {
    fn read<R: Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        let slots = reader.read_array_len()?;
        if slots != UNSCOPED_SLOTS && slots != SCOPED_SLOTS {
            return Err(zerompk::Error::ArrayLengthMismatch {
                expected: SCOPED_SLOTS,
                actual: slots,
            });
        }
        let entry_id = reader.read_u64()?;
        let tenant_id = reader.read_u64()?;
        let source_collection = reader.read_string()?.into_owned();
        let sql = reader.read_string()?.into_owned();
        let source_vshard = reader.read_u32()?;
        let target_vshard = reader.read_u32()?;
        let target_node = reader.read_u64()?;
        let source_lsn = reader.read_u64()?;
        let source_sequence = reader.read_u64()?;
        let origin = reader.read_string()?.into_owned();
        let error = reader.read_string()?.into_owned();
        let retry_count = reader.read_u32()?;
        let created_at = reader.read_u64()?;
        let resolved = reader.read_boolean()?;
        let database_id = if slots == SCOPED_SLOTS {
            reader.read_u64()?
        } else {
            DatabaseId::DEFAULT.as_u64()
        };
        Ok(Self {
            entry_id,
            database_id,
            tenant_id,
            source_collection,
            sql,
            source_vshard,
            target_vshard,
            target_node,
            source_lsn,
            source_sequence,
            origin,
            error,
            retry_count,
            created_at,
            resolved,
        })
    }
}
