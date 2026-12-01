// SPDX-License-Identifier: BUSL-1.1

//! The spilled part of an overlay's undo journal.
//!
//! Each overlay spill moves the journal entries that grow with the rows it
//! staged into one file of frames. An entry frame body is `[u64 LE seq]`
//! and the entry's MessagePack. Every [`JOURNAL_BLOCK_ENTRIES`] entries
//! form a block.
//!
//! The block index lives on disk as index pages, interleaved with the
//! blocks (see [`index_page`]). An entry's key is its block's first seq as
//! big-endian bytes. Only one [`JournalPage`] per page stays in RAM. Reads
//! go by explicit block and page ranges, never by streaming the file, so
//! entry frames and page frames never mix.
//!
//! A replay reads one page, then its blocks one at a time, forward or
//! newest first. It never loads a whole file or a whole index. A file
//! opens on its first read and keeps the handle until it is removed or the
//! journal drops.
//!
//! [`index_page`]: crate::data::executor::handlers::spill::run::index_page

use std::marker::PhantomData;
use std::path::{Path, PathBuf};

use crate::data::executor::handlers::join::SpillPartitionWriter;
use crate::data::executor::handlers::spill::cleanup::{SpillKind, remove_spill_file};
use crate::data::executor::handlers::spill::error::SpillError;
use crate::data::executor::handlers::spill::quota::SpillLease;
use crate::data::executor::handlers::spill::run::block::FRAME_HEADER;
use crate::data::executor::handlers::spill::run::index_page::{
    IndexEntry, PageBuilder, PageEntries,
};
use crate::data::executor::handlers::spill::run::record::{Frames, decode_value, encode_value};
use crate::data::executor::handlers::spill::run::{BlockReader, RunFile};

/// Entries per block.
const JOURNAL_BLOCK_ENTRIES: usize = 256;

/// Bytes of a block key: its first seq, big-endian.
const SEQ_KEY: usize = 8;

/// The resident summary of one index page.
#[derive(Debug, Clone, Copy)]
struct JournalPage {
    /// First seq of the page's first block.
    first_seq: u64,
    /// Offset of the page frame, header included.
    offset: u64,
    /// Length of the page frame, header included.
    len: u64,
}

/// One block, as its index page lists it.
#[derive(Debug, Clone, Copy)]
struct JournalBlock {
    first_seq: u64,
    offset: u64,
    len: u64,
}

#[derive(Debug)]
struct JournalFile {
    file: RunFile,
    pages: Vec<JournalPage>,
    /// Entries at or after this seq are not part of the journal.
    end_seq: u64,
    /// File length in bytes (all blocks + index pages) charged to the spill lease.
    byte_len: u64,
}

fn byte_len(path: &Path, len: u64) -> Result<usize, SpillError> {
    usize::try_from(len).map_err(|_| SpillError::Corrupt {
        path: path.to_path_buf(),
        detail: format!("range of {len} bytes exceeds usize"),
    })
}

impl JournalFile {
    fn first_seq(&self) -> u64 {
        self.pages.first().map_or(self.end_seq, |p| p.first_seq)
    }

    /// The first seq of page `index + 1`, or the end seq past the last
    /// page.
    fn next_page_seq(&self, index: usize) -> u64 {
        self.pages
            .get(index + 1)
            .map_or(self.end_seq, |p| p.first_seq)
            .min(self.end_seq)
    }

    /// The blocks page `index` lists that start before the end seq, in
    /// file order.
    fn read_page(&self, index: usize, reader: &BlockReader) -> crate::Result<Vec<JournalBlock>> {
        let Some(page) = self.pages.get(index) else {
            return Ok(Vec::new());
        };
        let path = self.file.path();
        let len = byte_len(path, page.len)?;
        reader.read_page_with(&self.file, page.offset, len, |frame| {
            let mut blocks = Vec::new();
            for entry in PageEntries::parse(path, frame)? {
                let entry = entry?;
                let key = <[u8; SEQ_KEY]>::try_from(entry.first_key).map_err(|_| {
                    SpillError::Corrupt {
                        path: path.to_path_buf(),
                        detail: format!("journal index key of {} bytes", entry.first_key.len()),
                    }
                })?;
                let first_seq = u64::from_be_bytes(key);
                if first_seq >= self.end_seq {
                    break;
                }
                blocks.push(JournalBlock {
                    first_seq,
                    offset: entry.offset,
                    len: entry.len,
                });
            }
            Ok(blocks)
        })
    }

    /// The entries of `block` that are part of the journal, oldest first.
    fn read_block<E>(
        &self,
        block: JournalBlock,
        reader: &BlockReader,
    ) -> crate::Result<Vec<(u64, E)>>
    where
        E: for<'de> zerompk::FromMessagePack<'de>,
    {
        let path = self.file.path();
        let len = byte_len(path, block.len)?;
        reader.read_with(&self.file, block.offset, len, |bytes| {
            let mut entries = Vec::new();
            for body in Frames::new(path, bytes) {
                let (seq_bytes, entry_bytes) =
                    body?
                        .split_at_checked(8)
                        .ok_or_else(|| SpillError::Corrupt {
                            path: path.to_path_buf(),
                            detail: "journal frame shorter than its seq".into(),
                        })?;
                let mut seq = [0u8; 8];
                seq.copy_from_slice(seq_bytes);
                let seq = u64::from_le_bytes(seq);
                if seq >= self.end_seq {
                    break;
                }
                entries.push((seq, decode_value(path, entry_bytes)?));
            }
            Ok(entries)
        })
    }
}

/// Writes one journal file: entry frames, with an index page written each
/// time one fills.
struct JournalWriter {
    path: PathBuf,
    out: SpillPartitionWriter,
    pages: Vec<JournalPage>,
    page: PageBuilder,
    page_first_seq: u64,
    /// First seq and offset of the open block, and its entry count.
    block: Option<(u64, u64, usize)>,
    charged: u64,
}

impl JournalWriter {
    fn create(path: PathBuf) -> crate::Result<Self> {
        let out = SpillPartitionWriter::create(&path)?;
        Ok(Self {
            path,
            out,
            pages: Vec::new(),
            page: PageBuilder::default(),
            page_first_seq: 0,
            block: None,
            charged: 0,
        })
    }

    fn write_frame_charged(
        out: &mut SpillPartitionWriter,
        body: &[u8],
        charged: &mut u64,
        lease: &mut Option<&mut SpillLease>,
    ) -> crate::Result<()> {
        if let Some(lease_ref) = lease.as_deref_mut()
            && body.len() <= u32::MAX as usize
        {
            let bytes = (FRAME_HEADER + body.len()) as u64;
            lease_ref.try_charge(bytes)?;
            *charged = charged.saturating_add(bytes);
        }
        out.append_row(body)
    }

    fn abort(mut self, lease: Option<&mut SpillLease>) {
        let charged = self.charged;
        self.charged = 0;
        if let Some(lease) = lease {
            lease.release(charged);
        }
        let path = self.path;
        drop(self.out);
        let _ = remove_spill_file(SpillKind::Txn, &path);
    }

    fn push(
        &mut self,
        seq: u64,
        body: &[u8],
        mut lease: Option<&mut SpillLease>,
    ) -> crate::Result<()> {
        if self
            .block
            .is_some_and(|(_, _, count)| count == JOURNAL_BLOCK_ENTRIES)
        {
            self.close_block(lease.as_deref_mut())?;
        }
        let offset = self.out.offset();
        let (_, _, count) = self.block.get_or_insert((seq, offset, 0));
        *count += 1;
        Self::write_frame_charged(&mut self.out, body, &mut self.charged, &mut lease)
    }

    /// Index the open block. No open block indexes nothing.
    fn close_block(&mut self, lease: Option<&mut SpillLease>) -> crate::Result<()> {
        let Some((first_seq, offset, _)) = self.block.take() else {
            return Ok(());
        };
        let len = self.out.offset() - offset;
        if !self.page.fits(SEQ_KEY) {
            self.flush_page(lease)?;
        }
        if self.page.is_empty() {
            self.page_first_seq = first_seq;
        }
        let key = first_seq.to_be_bytes();
        let entry = IndexEntry {
            first_key: &key,
            offset,
            len,
        };
        self.page.push(&self.path, entry)?;
        Ok(())
    }

    /// Append the open index page and keep its summary. An empty page
    /// writes nothing.
    fn flush_page(&mut self, mut lease: Option<&mut SpillLease>) -> crate::Result<()> {
        if self.page.is_empty() {
            return Ok(());
        }
        let (body, _) = self.page.take();
        let offset = self.out.offset();
        Self::write_frame_charged(&mut self.out, &body, &mut self.charged, &mut lease)?;
        self.pages.push(JournalPage {
            first_seq: self.page_first_seq,
            offset,
            len: (FRAME_HEADER + body.len()) as u64,
        });
        Ok(())
    }

    fn finish(
        mut self,
        end_seq: u64,
        mut lease: Option<&mut SpillLease>,
    ) -> crate::Result<JournalFile> {
        if let Err(err) = self
            .close_block(lease.as_deref_mut())
            .and_then(|()| self.flush_page(lease.as_deref_mut()))
        {
            self.abort(lease);
            return Err(err);
        }
        let byte_len = self.out.offset();
        let charged = self.charged;
        let path = match self.out.finish() {
            Ok(path) => path,
            Err(err) => {
                if let Some(lease) = lease {
                    lease.release(charged);
                }
                let _ = remove_spill_file(SpillKind::Txn, &self.path);
                return Err(err);
            }
        };
        self.pages.shrink_to_fit();
        Ok(JournalFile {
            file: RunFile::new(path),
            pages: self.pages,
            end_seq,
            byte_len,
        })
    }
}

/// Spilled journal entries of type `E`, oldest file first.
pub(in crate::data::executor) struct SpilledJournal<E> {
    files: Vec<JournalFile>,
    _entry: PhantomData<fn() -> E>,
}

impl<E> Default for SpilledJournal<E> {
    fn default() -> Self {
        Self {
            files: Vec::new(),
            _entry: PhantomData,
        }
    }
}

impl<E> std::fmt::Debug for SpilledJournal<E> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpilledJournal")
            .field("files", &self.files.len())
            .finish()
    }
}

impl<E> SpilledJournal<E>
where
    E: zerompk::ToMessagePack + for<'de> zerompk::FromMessagePack<'de>,
{
    /// Bytes the journal keeps in RAM: each file's handle state and path,
    /// and one summary per index page. No file keeps nothing.
    pub(in crate::data::executor) fn heap_bytes(&self) -> usize {
        self.files
            .iter()
            .map(|f| {
                std::mem::size_of::<JournalFile>()
                    + f.file.path().as_os_str().len()
                    + f.pages.capacity() * std::mem::size_of::<JournalPage>()
            })
            .sum()
    }

    /// Write `entries` (ascending seq, every seq above the spilled ones) as
    /// one file at `path`, charging written frames on `lease`. No entry writes no file.
    pub(in crate::data::executor) fn spill<'e>(
        &mut self,
        path: PathBuf,
        entries: impl IntoIterator<Item = (u64, &'e E)>,
        mut lease: Option<&mut SpillLease>,
    ) -> crate::Result<()>
    where
        E: 'e,
    {
        let mut writer: Option<JournalWriter> = None;
        let mut last_seq = 0u64;
        let mut body = Vec::new();
        for (seq, entry) in entries {
            let out = match &mut writer {
                Some(out) => out,
                None => writer.insert(JournalWriter::create(path.clone())?),
            };
            body.clear();
            body.extend_from_slice(&seq.to_le_bytes());
            match encode_value(&path, entry) {
                Ok(encoded) => body.extend(encoded),
                Err(err) => {
                    if let Some(writer) = writer {
                        writer.abort(lease);
                    }
                    return Err(err.into());
                }
            }
            if let Err(err) = out.push(seq, &body, lease.as_deref_mut()) {
                if let Some(writer) = writer {
                    writer.abort(lease);
                }
                return Err(err);
            }
            last_seq = seq;
        }
        if let Some(writer) = writer {
            self.files.push(writer.finish(last_seq + 1, lease)?);
        }
        Ok(())
    }

    /// Call `visit` on every spilled entry at or after `bound`, newest
    /// first.
    pub(in crate::data::executor) fn for_each_rev(
        &self,
        bound: u64,
        reader: &BlockReader,
        mut visit: impl FnMut(u64, E) -> crate::Result<()>,
    ) -> crate::Result<()> {
        for file in self.files.iter().rev() {
            if file.end_seq <= bound {
                return Ok(());
            }
            for page in (0..file.pages.len()).rev() {
                let blocks = file.read_page(page, reader)?;
                for index in (0..blocks.len()).rev() {
                    let Some(block) = blocks.get(index).copied() else {
                        continue;
                    };
                    let next_first = blocks
                        .get(index + 1)
                        .map_or(file.next_page_seq(page), |b| b.first_seq);
                    if next_first <= bound {
                        return Ok(());
                    }
                    for (seq, entry) in file.read_block::<E>(block, reader)?.into_iter().rev() {
                        if seq >= bound {
                            visit(seq, entry)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Call `visit` on every spilled entry at or after `bound`, oldest
    /// first. Each file starts at the page and block that hold `bound`.
    pub(in crate::data::executor) fn for_each_from(
        &self,
        bound: u64,
        reader: &BlockReader,
        mut visit: impl FnMut(u64, E) -> crate::Result<()>,
    ) -> crate::Result<()> {
        for file in &self.files {
            if file.end_seq <= bound {
                continue;
            }
            let start_page = file
                .pages
                .partition_point(|p| p.first_seq <= bound)
                .saturating_sub(1);
            for page in start_page..file.pages.len() {
                let blocks = file.read_page(page, reader)?;
                let start = if page == start_page {
                    blocks
                        .partition_point(|b| b.first_seq <= bound)
                        .saturating_sub(1)
                } else {
                    0
                };
                for block in blocks.get(start..).unwrap_or_default() {
                    for (seq, entry) in file.read_block::<E>(*block, reader)? {
                        if seq >= bound {
                            visit(seq, entry)?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// Drop every spilled entry at or after `bound`. A file left with no
    /// entry is removed and its bytes are released from `lease`.
    pub(in crate::data::executor) fn truncate(
        &mut self,
        bound: u64,
        mut lease: Option<&mut SpillLease>,
    ) -> crate::Result<()> {
        while let Some(file) = self.files.last_mut() {
            if file.first_seq() >= bound {
                if let Some(file) = self.files.pop() {
                    let byte_len = file.byte_len;
                    file.file.remove()?;
                    if let Some(lease_ref) = lease.as_deref_mut() {
                        lease_ref.release(byte_len);
                    }
                }
                continue;
            }
            if file.end_seq > bound {
                file.end_seq = bound;
                let keep = file.pages.partition_point(|p| p.first_seq < bound);
                file.pages.truncate(keep);
                file.pages.shrink_to_fit();
            }
            break;
        }
        Ok(())
    }
}

#[cfg(test)]
#[path = "journal_tests.rs"]
mod tests;
