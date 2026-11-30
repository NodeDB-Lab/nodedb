// SPDX-License-Identifier: BUSL-1.1

//! Where a resolve puts what it produces, as it produces it.
//!
//! Every serializer pushes each sub-record, row change and row source into a
//! sink and keeps none. A commit's resolve, a session's or a Calvin slice's,
//! frames them into parts, so the core holds one part at a time. The first
//! part stays in memory. A second one creates the transaction's resolve
//! spill file, and every part goes there. A resolve test collects them in
//! memory.
//!
//! A sink push does not fail. The first error a sink meets stops every
//! later write, and [`RedoSink::finish`] returns it, so a resolve whose sink
//! failed answers that error and proposes nothing.

use std::collections::BTreeMap;
use std::path::PathBuf;

use super::cursor::PartSource;
use crate::data::executor::handlers::join::SpillPartitionWriter;
use crate::data::executor::handlers::spill::error::SpillError;
use crate::engine::timeseries::resolved_rejections::resolved_rejection;
use crate::wal::redo::frame::{FRAME_HEAD_BYTES, PartOut, RedoFrameTag, RedoPartWriter};
use crate::wal::{RedoRowChange, RedoRowSource, RedoSubRecord};

/// Worst-case byte overhead wrapping one `RedoSubRecord` payload inside a
/// framed part: 5-byte frame header, 1-byte map2 header, `"record_type"` (12)
/// + max `u32` (5), and `"payload"` (8) + max `bin32` header (5).
const FRAME_OVERHEAD: usize = FRAME_HEAD_BYTES + 31;

#[cfg(test)]
use super::entry::ResolvedLists;

/// Takes the sub-records a serializer produces, in order.
pub(in crate::data::executor) trait OpSink {
    fn push(&mut self, op: RedoSubRecord);
}

/// Takes the row changes a resolve produces, in order.
pub(in crate::data::executor) trait ChangeSink {
    fn push(&mut self, change: RedoRowChange);
}

impl OpSink for Vec<RedoSubRecord> {
    fn push(&mut self, op: RedoSubRecord) {
        Vec::push(self, op);
    }
}

impl ChangeSink for Vec<RedoRowChange> {
    fn push(&mut self, change: RedoRowChange) {
        Vec::push(self, change);
    }
}

/// Where a part writer puts each part. The first part stays in memory. A
/// second part creates the resolve spill file at `path`, its directory
/// first, and both go there. So a resolve of one part touches no file, and
/// the sink still holds at most one part.
struct PartFile {
    path: PathBuf,
    /// The first part, while no file exists.
    first: Option<Vec<u8>>,
    writer: Option<SpillPartitionWriter>,
}

impl PartOut for PartFile {
    fn put(&mut self, part: &[u8]) -> crate::Result<()> {
        if let Some(writer) = &mut self.writer {
            return writer.append_row(part);
        }
        let Some(first) = self.first.take() else {
            self.first = Some(part.to_vec());
            return Ok(());
        };
        let writer = self.writer.insert(create_part_file(&self.path)?);
        writer.append_row(&first)?;
        writer.append_row(part)
    }
}

/// Create the resolve spill file at `path`, and its directory.
fn create_part_file(path: &std::path::Path) -> crate::Result<SpillPartitionWriter> {
    if let Some(dir) = path.parent() {
        std::fs::create_dir_all(dir).map_err(|source| {
            crate::Error::from(SpillError::Io {
                action: "create",
                path: dir.to_path_buf(),
                source,
            })
        })?;
    }
    SpillPartitionWriter::create(path)
}

enum Target {
    #[cfg(test)]
    Memory(ResolvedLists),
    Spill(RedoPartWriter<PartFile>),
}

/// The sink of one resolve. See the module doc.
pub(super) struct RedoSink {
    target: Target,
    op_count: u64,
    rejected: BTreeMap<String, u64>,
    error: Option<crate::Error>,
}

/// What a finished sink holds.
pub(super) enum SinkOutput {
    /// Every list, in memory.
    #[cfg(test)]
    Memory(ResolvedLists),
    /// The resolve's parts: in memory for one part, else in the resolve
    /// spill file, one row per part.
    Spill {
        source: PartSource,
        /// The byte length of every part.
        len: u64,
        /// How many parts the file holds.
        parts: u64,
    },
}

/// A finished sink.
pub(super) struct FinishedSink {
    pub output: SinkOutput,
    /// How many sub-records the sink took.
    pub op_count: u64,
    /// The timeseries lines the resolve rejected, by collection.
    pub rejected: BTreeMap<String, u64>,
}

impl RedoSink {
    /// A sink that collects every list in memory.
    #[cfg(test)]
    pub(super) fn memory() -> Self {
        Self::with_target(Target::Memory(ResolvedLists {
            ops: Vec::new(),
            row_changes: Vec::new(),
            row_sources: Vec::new(),
        }))
    }

    /// A sink that frames into parts of at most `max_part_bytes`. A second
    /// part creates the spill file at `path`, and every part goes there.
    pub(super) fn spill(path: &std::path::Path, max_part_bytes: usize) -> Self {
        Self::with_target(Target::Spill(RedoPartWriter::new(
            max_part_bytes,
            PartFile {
                path: path.to_path_buf(),
                first: None,
                writer: None,
            },
        )))
    }

    fn with_target(target: Target) -> Self {
        Self {
            target,
            op_count: 0,
            rejected: BTreeMap::new(),
            error: None,
        }
    }

    /// Maximum `RedoSubRecord::payload` bytes that stay within one part of a
    /// spilled resolve, or `None` for an unbounded in-memory resolve.
    pub(super) fn sub_record_budget(&self) -> Option<usize> {
        match &self.target {
            #[cfg(test)]
            Target::Memory(_) => None,
            Target::Spill(writer) => Some(writer.max_part_bytes().saturating_sub(FRAME_OVERHEAD)),
        }
    }

    fn record(&mut self, write: impl FnOnce(&mut Target) -> crate::Result<()>) {
        if self.error.is_some() {
            return;
        }
        if let Err(e) = write(&mut self.target) {
            self.error = Some(e);
        }
    }

    /// Take one row source.
    pub(super) fn push_source(&mut self, source: RedoRowSource) {
        self.record(|target| match target {
            #[cfg(test)]
            Target::Memory(lists) => {
                lists.row_sources.push(source);
                Ok(())
            }
            Target::Spill(writer) => writer.push(RedoFrameTag::RowSource, &source),
        });
    }

    /// Finish the sink. Returns the first error any push met.
    pub(super) fn finish(self) -> crate::Result<FinishedSink> {
        if let Some(e) = self.error {
            return Err(e);
        }
        let output = match self.target {
            #[cfg(test)]
            Target::Memory(lists) => SinkOutput::Memory(lists),
            Target::Spill(writer) => {
                let (file, len, parts) = writer.finish()?;
                let source = match file.writer {
                    Some(writer) => PartSource::File(writer.finish()?),
                    None => PartSource::Memory(file.first),
                };
                SinkOutput::Spill { source, len, parts }
            }
        };
        Ok(FinishedSink {
            output,
            op_count: self.op_count,
            rejected: self.rejected,
        })
    }
}

impl OpSink for RedoSink {
    fn push(&mut self, op: RedoSubRecord) {
        if self.error.is_some() {
            return;
        }
        self.op_count += 1;
        if let Some((collection, lines)) = resolved_rejection(&op) {
            *self.rejected.entry(collection).or_default() += lines;
        }
        self.record(|target| match target {
            #[cfg(test)]
            Target::Memory(lists) => {
                lists.ops.push(op);
                Ok(())
            }
            Target::Spill(writer) => writer.push(RedoFrameTag::Op, &op),
        });
    }
}

impl ChangeSink for RedoSink {
    fn push(&mut self, change: RedoRowChange) {
        self.record(|target| match target {
            #[cfg(test)]
            Target::Memory(lists) => {
                lists.row_changes.push(change);
                Ok(())
            }
            Target::Spill(writer) => writer.push(RedoFrameTag::RowChange, &change),
        });
    }
}

/// Exact byte-budget tracker for chunking items into a MessagePack record whose
/// item list encodes as a 1-byte empty array (`0x90`) when empty.
pub(super) struct MsgpackArrayBudget {
    fixed_bytes: usize,
    max_bytes: usize,
    items_bytes: usize,
}

impl MsgpackArrayBudget {
    /// Start tracking chunks bounded by `max_bytes` around a fixed wrapper of
    /// `empty_record_bytes` bytes (measured with an empty item slice).
    pub(super) fn new(empty_record_bytes: usize, max_bytes: usize) -> Self {
        Self {
            fixed_bytes: empty_record_bytes.saturating_sub(1),
            max_bytes,
            items_bytes: 0,
        }
    }

    /// Whether appending an item of `item_bytes` to `current_len` queued items
    /// keeps the encoded payload at or below `max_bytes`.
    pub(super) fn fits_next(&self, current_len: usize, item_bytes: usize) -> bool {
        let next_total = self
            .fixed_bytes
            .saturating_add(array_header_bytes(current_len + 1))
            .saturating_add(self.items_bytes)
            .saturating_add(item_bytes);
        next_total <= self.max_bytes
    }

    pub(super) fn add(&mut self, item_bytes: usize) {
        self.items_bytes = self.items_bytes.saturating_add(item_bytes);
    }

    pub(super) fn reset(&mut self) {
        self.items_bytes = 0;
    }
}

fn array_header_bytes(len: usize) -> usize {
    if len < 16 {
        1
    } else if len <= u16::MAX as usize {
        3
    } else {
        5
    }
}

struct CountingWriter(usize);

impl std::io::Write for CountingWriter {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0 += buf.len();
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Byte length of `value` encoded as MessagePack, without heap allocation.
pub(super) fn msgpack_encoded_len<T: zerompk::ToMessagePack>(
    value: &T,
    label: &str,
    collection: &str,
) -> crate::Result<usize> {
    let mut counter = CountingWriter(0);
    zerompk::write_msgpack(&mut counter, value).map_err(|e| crate::Error::Serialization {
        format: "msgpack".into(),
        detail: format!("{label} for '{collection}': {e}"),
    })?;
    Ok(counter.0)
}

#[cfg(test)]
pub(super) fn drain_spill_ops(sink: RedoSink, max_part_bytes: usize) -> Vec<RedoSubRecord> {
    use crate::data::executor::handlers::join::FrameStreamReader;
    use crate::wal::redo::frame::{RedoFrameTag, RedoFrames, decode_frame};

    let SinkOutput::Spill { source, .. } = sink.finish().expect("finish").output else {
        panic!("expected spill sink output");
    };
    let mut parts = Vec::new();
    match source {
        PartSource::Memory(Some(part)) => parts.push(part),
        PartSource::Memory(None) => {}
        PartSource::File(p) => {
            let mut reader = FrameStreamReader::open(&p).expect("open spill");
            while let Some(part) = reader.next_row().expect("read part") {
                parts.push(part);
            }
        }
    }
    let mut ops = Vec::new();
    for part in parts {
        assert!(
            part.len() <= max_part_bytes,
            "part {} exceeds bound {max_part_bytes}",
            part.len()
        );
        for frame in RedoFrames::new(&part) {
            let (tag, body) = frame.expect("frame");
            assert_eq!(tag, RedoFrameTag::Op);
            ops.push(decode_frame(tag, body).expect("decode op"));
        }
    }
    ops
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data::executor::handlers::join::FrameStreamReader;
    use crate::wal::redo::frame::{RedoFrames, decode_frame};

    fn op(byte: u8) -> RedoSubRecord {
        RedoSubRecord {
            record_type: 1,
            payload: vec![byte; 100],
        }
    }

    /// A spill sink writes one file row per part, each within the bound,
    /// and the rows join to every record in push order.
    #[test]
    fn a_spill_sink_writes_bounded_parts_that_join_to_every_record() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("resolve");
        let mut sink = RedoSink::spill(&path, 512);
        for byte in 0..50 {
            OpSink::push(&mut sink, op(byte));
        }
        let finished = sink.finish().expect("finish");
        assert_eq!(finished.op_count, 50);
        let SinkOutput::Spill {
            source: PartSource::File(path),
            len,
            parts,
        } = finished.output
        else {
            panic!("a spill sink of many parts finishes into its file");
        };
        let mut reader = FrameStreamReader::open(&path).expect("open");
        let mut joined = Vec::new();
        let mut rows = 0u64;
        while let Some(part) = reader.next_row().expect("row") {
            assert!(part.len() <= 512);
            joined.extend_from_slice(&part);
            rows += 1;
        }
        assert_eq!(rows, parts);
        assert_eq!(joined.len() as u64, len);
        let decoded: Vec<RedoSubRecord> = RedoFrames::new(&joined)
            .map(|frame| {
                let (tag, body) = frame.expect("frame");
                decode_frame(tag, body).expect("op")
            })
            .collect();
        assert_eq!(decoded, (0..50).map(op).collect::<Vec<_>>());
    }

    /// A resolve of one part keeps it in memory and creates no file.
    #[test]
    fn a_one_part_resolve_creates_no_file() {
        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("txn").join("resolve");
        let mut sink = RedoSink::spill(&path, 4096);
        OpSink::push(&mut sink, op(1));
        let finished = sink.finish().expect("finish");
        let SinkOutput::Spill {
            source: PartSource::Memory(Some(part)),
            len,
            parts: 1,
        } = finished.output
        else {
            panic!("a one-part resolve finishes in memory");
        };
        assert_eq!(part.len() as u64, len);
        assert!(!path.parent().expect("dir").exists(), "no spill directory");
    }

    #[test]
    fn sub_record_budget_tracks_spill_bound_within_frame_limit() {
        assert_eq!(RedoSink::memory().sub_record_budget(), None);

        let dir = tempfile::tempdir().expect("tempdir");
        let path = dir.path().join("resolve");
        let mut sink = RedoSink::spill(&path, 512);
        let budget = sink.sub_record_budget().expect("spill sink has budget");
        assert_eq!(budget, 512 - FRAME_OVERHEAD);

        OpSink::push(
            &mut sink,
            RedoSubRecord {
                record_type: u32::MAX,
                payload: vec![0xab; budget],
            },
        );
        let SinkOutput::Spill {
            source: PartSource::Memory(Some(part)),
            parts: 1,
            ..
        } = sink.finish().expect("finish").output
        else {
            panic!("a budget-sized sub-record fits in one part");
        };
        assert!(part.len() <= 512, "framed part was {} bytes", part.len());
    }

    #[test]
    fn array_budget_accounts_for_array_header_growth() {
        let mut budget = MsgpackArrayBudget::new(10, 29);
        for count in 0..15 {
            assert!(budget.fits_next(count, 1));
            budget.add(1);
        }
        // Item 16 grows array header from 1 byte to 3 bytes: 9 + 3 + 15 + 1 = 28 <= 29.
        assert!(budget.fits_next(15, 1));
        assert!(!budget.fits_next(15, 3));
    }
}
