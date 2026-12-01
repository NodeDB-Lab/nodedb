// SPDX-License-Identifier: BUSL-1.1

//! Paged cursor for returning classified updates/deletes/inserts and
//! direct-returning chunks across `ClassifyStagedWrite` `part = 0, 1, ...`
//! calls without holding all results in RAM.

use std::collections::VecDeque;
use std::path::PathBuf;

use nodedb_physical::physical_plan::StagedClassifyPage;

use crate::data::executor::handlers::join::{FrameStreamReader, SpillPartitionWriter};
use crate::data::executor::handlers::spill::SpillLease;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_file};
use crate::data::executor::handlers::transaction::overlay_gauge::txn_spill_dir;
use crate::types::TxnId;

const TAG_UPDATE: u8 = 0x01;
const TAG_DELETE: u8 = 0x02;
const TAG_INSERT: u8 = 0x03;
const TAG_DIRECT_RETURNING: u8 = 0x04;

pub(super) fn classify_spill_path(
    data_dir: &std::path::Path,
    core_id: usize,
    txn_id: TxnId,
    stage_id: u64,
) -> PathBuf {
    txn_spill_dir(data_dir, core_id, txn_id).join(format!("classify-{stage_id}.spill"))
}

fn push_bytes(out: &mut Vec<u8>, bytes: &[u8]) -> crate::Result<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| crate::Error::Storage {
        engine: "staged_source".into(),
        detail: "classify frame field exceeds u32::MAX".into(),
    })?;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    Ok(())
}

fn read_u32(src: &mut &[u8]) -> crate::Result<u32> {
    if src.len() < 4 {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: "truncated classify frame u32".into(),
        });
    }
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&src[..4]);
    *src = &src[4..];
    Ok(u32::from_le_bytes(buf))
}

fn read_u64(src: &mut &[u8]) -> crate::Result<u64> {
    if src.len() < 8 {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: "truncated classify frame u64".into(),
        });
    }
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&src[..8]);
    *src = &src[8..];
    Ok(u64::from_le_bytes(buf))
}

fn read_bytes(src: &mut &[u8]) -> crate::Result<Vec<u8>> {
    let len = read_u32(src)? as usize;
    if src.len() < len {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: "truncated classify frame slice".into(),
        });
    }
    let out = src[..len].to_vec();
    *src = &src[len..];
    Ok(out)
}

fn read_string(src: &mut &[u8]) -> crate::Result<String> {
    let bytes = read_bytes(src)?;
    String::from_utf8(bytes).map_err(|e| crate::Error::Storage {
        engine: "staged_source".into(),
        detail: format!("invalid utf8 in classify frame: {e}"),
    })
}

fn decode_into_page(frame: &[u8], page: &mut StagedClassifyPage) -> crate::Result<()> {
    let Some((&tag, mut rest)) = frame.split_first() else {
        return Err(crate::Error::Storage {
            engine: "staged_source".into(),
            detail: "empty classify frame".into(),
        });
    };
    match tag {
        TAG_UPDATE => {
            let doc_id = read_string(&mut rest)?;
            let surrogate = read_u32(&mut rest)?;
            let body = read_bytes(&mut rest)?;
            let old_body = read_bytes(&mut rest)?;
            let ordinal = read_u64(&mut rest)?;
            page.updates
                .push((doc_id, surrogate, body, old_body, ordinal));
        }
        TAG_DELETE => {
            let doc_id = read_string(&mut rest)?;
            let surrogate = read_u32(&mut rest)?;
            let body = read_bytes(&mut rest)?;
            let ordinal = read_u64(&mut rest)?;
            page.deletes.push((doc_id, surrogate, body, ordinal));
        }
        TAG_INSERT => {
            let join_key = read_string(&mut rest)?;
            let body = read_bytes(&mut rest)?;
            let ordinal = read_u64(&mut rest)?;
            page.inserts.push((join_key, body, ordinal));
        }
        TAG_DIRECT_RETURNING => {
            let payload = read_bytes(&mut rest)?;
            page.direct_returning.push(payload);
        }
        other => {
            return Err(crate::Error::Storage {
                engine: "staged_source".into(),
                detail: format!("unknown classify frame tag 0x{other:02x}"),
            });
        }
    }
    Ok(())
}

/// Accumulates classified outputs into memory for page 0 and spills any overflow
/// past `max_part_bytes` into a [`SpillPartitionWriter`].
pub(super) struct ClassifyRecorder {
    max_part_bytes: usize,
    spill_path: PathBuf,
    page0: VecDeque<Vec<u8>>,
    page0_bytes: usize,
    spill_writer: Option<SpillPartitionWriter>,
    lease: SpillLease,
}

impl ClassifyRecorder {
    pub(super) fn new(max_part_bytes: usize, spill_path: PathBuf, lease: SpillLease) -> Self {
        Self {
            max_part_bytes,
            spill_path,
            page0: VecDeque::new(),
            page0_bytes: 0,
            spill_writer: None,
            lease,
        }
    }

    pub(super) fn push_update(
        &mut self,
        doc_id: &str,
        surrogate: u32,
        body: &[u8],
        old_body: &[u8],
        ordinal: u64,
    ) -> crate::Result<()> {
        let mut frame = Vec::with_capacity(21 + doc_id.len() + body.len() + old_body.len());
        frame.push(TAG_UPDATE);
        push_bytes(&mut frame, doc_id.as_bytes())?;
        frame.extend_from_slice(&surrogate.to_le_bytes());
        push_bytes(&mut frame, body)?;
        push_bytes(&mut frame, old_body)?;
        frame.extend_from_slice(&ordinal.to_le_bytes());
        self.push_frame(frame)
    }

    pub(super) fn push_delete(
        &mut self,
        doc_id: &str,
        surrogate: u32,
        body: &[u8],
        ordinal: u64,
    ) -> crate::Result<()> {
        let mut frame = Vec::with_capacity(17 + doc_id.len() + body.len());
        frame.push(TAG_DELETE);
        push_bytes(&mut frame, doc_id.as_bytes())?;
        frame.extend_from_slice(&surrogate.to_le_bytes());
        push_bytes(&mut frame, body)?;
        frame.extend_from_slice(&ordinal.to_le_bytes());
        self.push_frame(frame)
    }

    pub(super) fn push_insert(
        &mut self,
        join_key: &str,
        body: &[u8],
        ordinal: u64,
    ) -> crate::Result<()> {
        let mut frame = Vec::with_capacity(17 + join_key.len() + body.len());
        frame.push(TAG_INSERT);
        push_bytes(&mut frame, join_key.as_bytes())?;
        push_bytes(&mut frame, body)?;
        frame.extend_from_slice(&ordinal.to_le_bytes());
        self.push_frame(frame)
    }

    pub(super) fn push_direct_returning(&mut self, payload: &[u8]) -> crate::Result<()> {
        let mut frame = Vec::with_capacity(5 + payload.len());
        frame.push(TAG_DIRECT_RETURNING);
        push_bytes(&mut frame, payload)?;
        self.push_frame(frame)
    }

    fn push_frame(&mut self, frame: Vec<u8>) -> crate::Result<()> {
        if let Some(writer) = &mut self.spill_writer {
            return writer.append_row_charged(&frame, Some(&mut self.lease));
        }
        let next = self.page0_bytes.saturating_add(frame.len());
        if !self.page0.is_empty() && next > self.max_part_bytes && self.max_part_bytes != 0 {
            self.lease.try_charge((4usize + frame.len()) as u64)?;
            if let Some(parent) = self.spill_path.parent() {
                std::fs::create_dir_all(parent).map_err(|e| crate::Error::Storage {
                    engine: "staged_source".into(),
                    detail: format!("create classify spill dir {}: {e}", parent.display()),
                })?;
            }
            let mut writer = SpillPartitionWriter::create(&self.spill_path)?;
            writer.append_row(&frame)?;
            self.spill_writer = Some(writer);
            return Ok(());
        }
        self.page0_bytes = next;
        self.page0.push_back(frame);
        Ok(())
    }

    /// Clean up any spill file created if classification failed before completion.
    pub(super) fn cleanup_aborted(mut self) {
        drop(self.spill_writer);
        let _ = remove_spill_file(SpillKind::Txn, &self.spill_path);
        self.lease.release_all();
    }

    /// Produce `part = 0` and return `Some(ClassifyCursor)` if more parts follow.
    pub(super) fn finish(
        mut self,
        direct_affected: u64,
        now: i64,
    ) -> crate::Result<(StagedClassifyPage, Option<ClassifyCursor>)> {
        let mut page = StagedClassifyPage {
            part: 0,
            eof: self.spill_writer.is_none(),
            direct_affected,
            direct_returning: Vec::new(),
            updates: Vec::new(),
            deletes: Vec::new(),
            inserts: Vec::new(),
        };
        for frame in self.page0 {
            decode_into_page(&frame, &mut page)?;
        }
        let Some(writer) = self.spill_writer else {
            self.lease.release_all();
            return Ok((page, None));
        };
        let path = writer.finish()?;
        let mut reader = FrameStreamReader::open(&path)?;
        let lookahead = reader.next_row()?;
        if lookahead.is_none() {
            drop(reader);
            remove_spill_file(SpillKind::Txn, &path)?;
            self.lease.release_all();
            page.eof = true;
            return Ok((page, None));
        }
        let cursor = ClassifyCursor {
            expected_part: 1,
            max_part_bytes: self.max_part_bytes,
            spill_path: path,
            reader,
            lookahead,
            last_touch: now,
            _lease: Some(self.lease),
        };
        Ok((page, Some(cursor)))
    }
}

/// Cursor serving remaining spilled pages of a `ClassifyStagedWrite`.
pub(in crate::data::executor) struct ClassifyCursor {
    expected_part: u32,
    max_part_bytes: usize,
    spill_path: PathBuf,
    reader: FrameStreamReader,
    lookahead: Option<Vec<u8>>,
    last_touch: i64,
    _lease: Option<SpillLease>,
}

impl ClassifyCursor {
    pub(in crate::data::executor) fn last_touch(&self) -> i64 {
        self.last_touch
    }

    /// Read page `part`. Returns `(page, is_eof)`.
    pub(in crate::data::executor) fn next_page(
        &mut self,
        part: u32,
        now: i64,
    ) -> crate::Result<(StagedClassifyPage, bool)> {
        if part != self.expected_part {
            return Err(crate::Error::Internal {
                detail: format!(
                    "ClassifyStagedWrite asked for part {part}, expected {}",
                    self.expected_part
                ),
            });
        }
        self.expected_part = self.expected_part.saturating_add(1);
        self.last_touch = now;

        let mut page = StagedClassifyPage {
            part,
            eof: false,
            direct_affected: 0,
            direct_returning: Vec::new(),
            updates: Vec::new(),
            deletes: Vec::new(),
            inserts: Vec::new(),
        };
        let mut page_bytes = 0usize;
        while let Some(frame) = self.lookahead.take() {
            let next_bytes = page_bytes.saturating_add(frame.len());
            if page_bytes > 0 && self.max_part_bytes != 0 && next_bytes > self.max_part_bytes {
                self.lookahead = Some(frame);
                break;
            }
            page_bytes = next_bytes;
            decode_into_page(&frame, &mut page)?;
            self.lookahead = self.reader.next_row()?;
        }
        page.eof = self.lookahead.is_none();
        let done = page.eof;
        Ok((page, done))
    }

    pub(super) fn remove_spill_file(self) -> crate::Result<()> {
        let Self {
            reader,
            spill_path,
            _lease,
            ..
        } = self;
        drop(reader);
        remove_spill_file(SpillKind::Txn, &spill_path)?;
        drop(_lease);
        Ok(())
    }
}
