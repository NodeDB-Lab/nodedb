// SPDX-License-Identifier: BUSL-1.1

//! Exact installed-document payloads. Grouped rows reference their part's schema table.

use crate::types::installed_document::InstalledDocument;
use nodedb_physical::physical_plan::StorageMode;
use serde::{Deserialize, Serialize};

const INDEXED: &[u8] = b"nodedb.installed_document.indexed";
const RESOLVED: &[u8] = b"nodedb.installed_document";

#[derive(
    Debug,
    Clone,
    PartialEq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[msgpack(map)]
pub struct InstalledDocumentRedo<S> {
    pub collection: String,
    pub document_id: String,
    pub surrogate: u32,
    pub image: InstalledDocument<S>,
    pub event: crate::types::document_event::DocumentPutEvent,
}

impl InstalledDocumentRedo<u32> {
    pub fn encode(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(&(marker(INDEXED), self)).map_err(codec_error)
    }

    pub fn decode(payload: &[u8]) -> crate::Result<Option<Self>> {
        decode_tagged(payload, INDEXED)
    }

    pub fn resolve(
        self,
        schemas: &[StorageMode],
    ) -> crate::Result<InstalledDocumentRedo<StorageMode>> {
        Ok(InstalledDocumentRedo {
            collection: self.collection,
            document_id: self.document_id,
            surrogate: self.surrogate,
            event: self.event,
            image: InstalledDocument {
                schema: super::capture::schema_at(schemas, self.image.schema)?.clone(),
                canonical: self.image.canonical,
                stored: self.image.stored,
                version: self.image.version,
                chain_head: self.image.chain_head,
            },
        })
    }
}

impl InstalledDocumentRedo<StorageMode> {
    pub fn encode(&self) -> crate::Result<Vec<u8>> {
        zerompk::to_msgpack_vec(&(marker(RESOLVED), self)).map_err(codec_error)
    }

    pub fn decode(payload: &[u8]) -> crate::Result<Option<Self>> {
        decode_tagged(payload, RESOLVED)
    }
}

fn marker(bytes: &[u8]) -> zerompk::Value<'_> {
    zerompk::Value::Binary(std::borrow::Cow::Borrowed(bytes))
}

fn codec_error(error: impl std::fmt::Display) -> crate::Error {
    crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("installed document payload: {error}"),
    }
}

fn decode_tagged<T: zerompk::FromMessagePackOwned>(
    payload: &[u8],
    expected: &[u8],
) -> crate::Result<Option<T>> {
    use zerompk::Read;
    let mut reader = zerompk::SliceReader::new(payload);
    let Ok(length) = reader.read_array_len() else {
        return Ok(None);
    };
    let Ok(kind) = reader.read_binary() else {
        return Ok(None);
    };
    if kind.as_ref() != expected {
        return Ok(None);
    }
    if length != 2 {
        return Err(codec_error(format!(
            "installed document expects two elements, got {length}"
        )));
    }
    let row = T::read(&mut reader).map_err(codec_error)?;
    if reader.peek_marker().is_ok() {
        return Err(codec_error("installed document contains trailing bytes"));
    }
    Ok(Some(row))
}

#[cfg(test)]
#[path = "installed_document_tests.rs"]
mod tests;
