// SPDX-License-Identifier: BUSL-1.1

//! CdcEvent: the formatted event that change stream consumers read.
//!
//! Each event contains full context — consumers never need to fetch
//! from storage to process the event.

use nodedb_types::json_msgpack::JsonValue;
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize};
use sonic_rs;

use super::rls::CachedMsgpack;
use crate::types::DatabaseId;

/// A formatted CDC event ready for consumer delivery.
#[derive(Debug, Clone, Deserialize)]
pub struct CdcEvent {
    /// Monotonic sequence within this stream's partition.
    pub sequence: u64,
    /// Partition ID (vShard). Events within a partition are strictly ordered.
    pub partition: u32,
    /// Collection that was written.
    pub collection: String,
    /// Operation type: "INSERT", "UPDATE", or "DELETE".
    pub op: String,
    /// Row identifier.
    pub row_id: String,
    /// Wall-clock time of the event (epoch milliseconds).
    /// Used for time-bucket grouping; ordering uses LSN, not wall-clock.
    pub event_time: u64,
    /// Local WAL LSN of the write. Differs between replicas.
    pub lsn: u64,
    /// Position index of the write: the data-group Raft log index in a
    /// cluster, equal on every replica. See [`super::offset`].
    pub index: u64,
    /// Position epoch of the partition. See [`super::offset`].
    pub epoch: u64,
    /// Database that owns the collection.
    pub database_id: DatabaseId,
    /// Tenant ID.
    pub tenant_id: u64,
    /// Where the write came from, such as `user` or `restore`. A consumer
    /// tells a restored row from a client write by it.
    pub source: crate::event::EventSource,
    /// New row value (for INSERT and UPDATE). JSON bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_value: Option<serde_json::Value>,
    /// Old row value (for UPDATE and DELETE). JSON bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old_value: Option<serde_json::Value>,
    /// Lazy MessagePack encoding of `new_value` (per-instance, never cloned).
    #[serde(skip, default)]
    pub new_value_mp: CachedMsgpack,
    /// Lazy MessagePack encoding of `old_value` (per-instance, never cloned).
    #[serde(skip, default)]
    pub old_value_mp: CachedMsgpack,
    /// Schema version of the collection at the time of the event.
    /// Incremented on ALTER TABLE / schema changes. Consumers can detect
    /// schema changes by watching this field.
    pub schema_version: u64,
    /// Per-field diffs for UPDATE operations.
    /// Present when both `old_value` and `new_value` are available and differ.
    /// Each entry describes a single field-level change with its dot-path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field_diffs: Option<Vec<super::super::field_diff::FieldDiff>>,
    /// `_ts_system` from the row payload. `None` for non-bitemporal
    /// collections; consumers using bitemporal CDC see strictly monotonic
    /// values across events for a given (collection, partition).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub system_time_ms: Option<i64>,
    /// `_ts_valid_from` from the row payload. `None` for non-bitemporal
    /// collections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub valid_time_ms: Option<i64>,
}

impl CdcEvent {
    /// Lossless offset for this event.
    pub const fn position(&self) -> super::offset::CdcOffset {
        super::offset::CdcOffset::at(self.epoch, self.index, self.sequence)
    }

    /// Canonical `<epoch>:<index>:<sequence>` token accepted by
    /// `COMMIT OFFSET`.
    pub fn offset_token(&self) -> String {
        self.position().token()
    }

    /// Serialize to JSON bytes.
    pub fn to_json_bytes(&self) -> Vec<u8> {
        sonic_rs::to_vec(self).unwrap_or_default()
    }

    /// Serialize to MessagePack bytes.
    pub fn to_msgpack_bytes(&self) -> Vec<u8> {
        zerompk::to_msgpack_vec(self).unwrap_or_default()
    }
}

/// JSON consumers receive the canonical offset alongside the position fields.
/// The token is derived at serialization time so it cannot drift from
/// `epoch`, `index` or `sequence` in memory or over the cluster MessagePack
/// payload.
impl Serialize for CdcEvent {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        let field_count = 14
            + usize::from(self.new_value.is_some())
            + usize::from(self.old_value.is_some())
            + usize::from(self.field_diffs.is_some())
            + usize::from(self.system_time_ms.is_some())
            + usize::from(self.valid_time_ms.is_some());
        let mut state = serializer.serialize_struct("CdcEvent", field_count)?;
        state.serialize_field("sequence", &self.sequence)?;
        state.serialize_field("partition", &self.partition)?;
        state.serialize_field("collection", &self.collection)?;
        state.serialize_field("op", &self.op)?;
        state.serialize_field("row_id", &self.row_id)?;
        state.serialize_field("event_time", &self.event_time)?;
        state.serialize_field("lsn", &self.lsn)?;
        state.serialize_field("index", &self.index)?;
        state.serialize_field("epoch", &self.epoch)?;
        state.serialize_field("offset", &self.offset_token())?;
        state.serialize_field("database_id", &self.database_id)?;
        state.serialize_field("tenant_id", &self.tenant_id)?;
        state.serialize_field("source", &self.source)?;
        state.serialize_field("schema_version", &self.schema_version)?;
        if let Some(value) = &self.new_value {
            state.serialize_field("new_value", value)?;
        }
        if let Some(value) = &self.old_value {
            state.serialize_field("old_value", value)?;
        }
        if let Some(diffs) = &self.field_diffs {
            state.serialize_field("field_diffs", diffs)?;
        }
        if let Some(time) = self.system_time_ms {
            state.serialize_field("system_time_ms", &time)?;
        }
        if let Some(time) = self.valid_time_ms {
            state.serialize_field("valid_time_ms", &time)?;
        }
        state.end()
    }
}

// ─── zerompk impls for CdcEvent ───────────────────────────────────────────

impl zerompk::ToMessagePack for CdcEvent {
    fn write<W: zerompk::Write>(&self, writer: &mut W) -> zerompk::Result<()> {
        let field_count = 13
            + usize::from(self.new_value.is_some())
            + usize::from(self.old_value.is_some())
            + usize::from(self.field_diffs.is_some())
            + usize::from(self.system_time_ms.is_some())
            + usize::from(self.valid_time_ms.is_some());
        writer.write_map_len(field_count)?;
        writer.write_string("sequence")?;
        writer.write_u64(self.sequence)?;
        writer.write_string("partition")?;
        writer.write_u32(self.partition)?;
        writer.write_string("collection")?;
        writer.write_string(&self.collection)?;
        writer.write_string("op")?;
        writer.write_string(&self.op)?;
        writer.write_string("row_id")?;
        writer.write_string(&self.row_id)?;
        writer.write_string("event_time")?;
        writer.write_u64(self.event_time)?;
        writer.write_string("lsn")?;
        writer.write_u64(self.lsn)?;
        writer.write_string("index")?;
        writer.write_u64(self.index)?;
        writer.write_string("epoch")?;
        writer.write_u64(self.epoch)?;
        writer.write_string("tenant_id")?;
        writer.write_u64(self.tenant_id)?;
        writer.write_string("database_id")?;
        writer.write_u64(self.database_id.as_u64())?;
        writer.write_string("source")?;
        writer.write_string(self.source.as_str())?;
        writer.write_string("schema_version")?;
        writer.write_u64(self.schema_version)?;
        if let Some(ref v) = self.new_value {
            writer.write_string("new_value")?;
            JsonValue(v.clone()).write(writer)?;
        }
        if let Some(ref v) = self.old_value {
            writer.write_string("old_value")?;
            JsonValue(v.clone()).write(writer)?;
        }
        if let Some(ref diffs) = self.field_diffs {
            writer.write_string("field_diffs")?;
            diffs.write(writer)?;
        }
        if let Some(ts) = self.system_time_ms {
            writer.write_string("system_time_ms")?;
            writer.write_i64(ts)?;
        }
        if let Some(ts) = self.valid_time_ms {
            writer.write_string("valid_time_ms")?;
            writer.write_i64(ts)?;
        }
        Ok(())
    }
}

/// Take a required map field, or fail naming the missing key.
fn required<T>(value: Option<T>, key: &str) -> zerompk::Result<T> {
    value.ok_or_else(|| zerompk::Error::KeyNotFound(key.into()))
}

impl<'a> zerompk::FromMessagePack<'a> for CdcEvent {
    fn read<R: zerompk::Read<'a>>(reader: &mut R) -> zerompk::Result<Self> {
        let len = reader.read_map_len()?;
        let mut sequence: Option<u64> = None;
        let mut partition: Option<u32> = None;
        let mut collection: Option<String> = None;
        let mut op: Option<String> = None;
        let mut row_id: Option<String> = None;
        let mut event_time: Option<u64> = None;
        let mut lsn: Option<u64> = None;
        let mut index: Option<u64> = None;
        let mut epoch: Option<u64> = None;
        let mut tenant_id: Option<u64> = None;
        let mut database_id: Option<DatabaseId> = None;
        let mut source: Option<crate::event::EventSource> = None;
        let mut schema_version: Option<u64> = None;
        let mut new_value: Option<serde_json::Value> = None;
        let mut old_value: Option<serde_json::Value> = None;
        let mut field_diffs: Option<Vec<super::super::field_diff::FieldDiff>> = None;
        let mut system_time_ms: Option<i64> = None;
        let mut valid_time_ms: Option<i64> = None;
        for _ in 0..len {
            let key = reader.read_string()?.into_owned();
            match key.as_str() {
                "sequence" => sequence = Some(reader.read_u64()?),
                "partition" => partition = Some(reader.read_u32()?),
                "collection" => collection = Some(reader.read_string()?.into_owned()),
                "op" => op = Some(reader.read_string()?.into_owned()),
                "row_id" => row_id = Some(reader.read_string()?.into_owned()),
                "event_time" => event_time = Some(reader.read_u64()?),
                "lsn" => lsn = Some(reader.read_u64()?),
                "index" => index = Some(reader.read_u64()?),
                "epoch" => epoch = Some(reader.read_u64()?),
                "tenant_id" => tenant_id = Some(reader.read_u64()?),
                "database_id" => database_id = Some(DatabaseId::new(reader.read_u64()?)),
                "source" => {
                    let name = reader.read_string()?;
                    source = Some(
                        crate::event::EventSource::from_name(&name)
                            .ok_or(zerompk::Error::InvalidMarker(0))?,
                    );
                }
                "schema_version" => schema_version = Some(reader.read_u64()?),
                "new_value" => new_value = Some(JsonValue::read(reader)?.0),
                "old_value" => old_value = Some(JsonValue::read(reader)?.0),
                "field_diffs" => {
                    field_diffs = Some(Vec::<super::super::field_diff::FieldDiff>::read(reader)?);
                }
                "system_time_ms" => system_time_ms = Some(reader.read_i64()?),
                "valid_time_ms" => valid_time_ms = Some(reader.read_i64()?),
                _ => return Err(zerompk::Error::KeyNotFound(key)),
            }
        }
        // The encoder writes every non-optional field, so an event missing
        // one is refused.
        Ok(CdcEvent {
            sequence: required(sequence, "sequence")?,
            partition: required(partition, "partition")?,
            collection: required(collection, "collection")?,
            op: required(op, "op")?,
            row_id: required(row_id, "row_id")?,
            event_time: required(event_time, "event_time")?,
            lsn: required(lsn, "lsn")?,
            index: required(index, "index")?,
            epoch: required(epoch, "epoch")?,
            tenant_id: required(tenant_id, "tenant_id")?,
            source: required(source, "source")?,
            database_id: required(database_id, "database_id")?,
            schema_version: required(schema_version, "schema_version")?,
            new_value,
            old_value,
            new_value_mp: CachedMsgpack::default(),
            old_value_mp: CachedMsgpack::default(),
            field_diffs,
            system_time_ms,
            valid_time_ms,
        })
    }
}

#[cfg(test)]
#[path = "event_tests.rs"]
mod tests;
