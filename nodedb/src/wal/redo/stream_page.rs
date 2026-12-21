// SPDX-License-Identifier: BUSL-1.1

//! One page of a chunked redo's content, read back from the WAL.
//!
//! A page holds the records of one section of the content
//! ([`RedoStreamSection`]), at most a page bound of them, or one record past
//! the bound alone. The read also stops once it stepped over a page bound
//! of other records, so a page reads a bounded stretch of the content
//! however the sections lie. Each page names the record boundary the next
//! page starts at, so the caller holds one page at a time.

use nodedb_physical::physical_plan::{RedoStreamPage, RedoStreamSection};

use super::frame::{FRAME_HEAD_BYTES, FrameBatcher, RedoFrameTag, RedoFrames};
use super::stream_read::{RedoStreamReader, WalReadSource, WalRecordCursor};
use super::stream_ref::RedoStreamRef;

/// What a section does with one record.
enum Take {
    /// The record belongs to the section.
    Keep,
    /// The record belongs to another section.
    Pass,
    /// The section ends before the record.
    End,
}

fn take(section: RedoStreamSection, tag: RedoFrameTag) -> Take {
    match (section, tag) {
        (RedoStreamSection::Identities, RedoFrameTag::Header | RedoFrameTag::Identity) => {
            Take::Keep
        }
        (RedoStreamSection::Identities, RedoFrameTag::Publish | RedoFrameTag::Read) => Take::Pass,
        (
            RedoStreamSection::Identities,
            RedoFrameTag::RowSource | RedoFrameTag::Op | RedoFrameTag::RowChange,
        ) => Take::End,
        (RedoStreamSection::RowChanges, RedoFrameTag::RowChange) => Take::Keep,
        (
            RedoStreamSection::RowChanges,
            RedoFrameTag::Header
            | RedoFrameTag::Identity
            | RedoFrameTag::Publish
            | RedoFrameTag::Read
            | RedoFrameTag::RowSource
            | RedoFrameTag::Op,
        ) => Take::Pass,
    }
}

/// The page of `section` that starts at content offset `from`, read through
/// cursor `C`. `from` is `0` or the `next` of the previous page.
pub fn read_stream_page<C: WalRecordCursor>(
    source: &WalReadSource,
    reference: RedoStreamRef,
    section: RedoStreamSection,
    from: u64,
    max_page_bytes: u64,
) -> crate::Result<RedoStreamPage> {
    let total = reference.len;
    let max = usize::try_from(max_page_bytes)
        .unwrap_or(usize::MAX)
        .max(FRAME_HEAD_BYTES);
    let mut reader = RedoStreamReader::<C>::open(source, reference)?;
    reader.seek_content(from)?;
    let mut batcher = FrameBatcher::new(reader, max);
    let mut frames = Vec::new();
    let mut passed = 0usize;
    let mut offset = from;
    while let Some(batch) = batcher.next_batch()? {
        let mut at = 0usize;
        for frame in RedoFrames::new(&batch) {
            let (tag, body) = frame?;
            let len = FRAME_HEAD_BYTES + body.len();
            let record = batch
                .get(at..at + len)
                .ok_or_else(|| crate::Error::Internal {
                    detail: format!(
                        "a redo stream page read lost a {len}-byte record at batch offset {at}"
                    ),
                })?;
            match take(section, tag) {
                Take::End => {
                    return Ok(RedoStreamPage {
                        frames,
                        next: offset,
                        done: true,
                    });
                }
                Take::Keep => {
                    if !frames.is_empty() && frames.len() + len > max {
                        return Ok(RedoStreamPage {
                            frames,
                            next: offset,
                            done: false,
                        });
                    }
                    frames.extend_from_slice(record);
                }
                Take::Pass => passed += len,
            }
            at += len;
            offset += len as u64;
            if frames.len() >= max || passed >= max {
                return Ok(RedoStreamPage {
                    frames,
                    next: offset,
                    done: offset >= total,
                });
            }
        }
    }
    Ok(RedoStreamPage {
        frames,
        next: offset,
        done: true,
    })
}

#[cfg(test)]
#[path = "stream_page_tests.rs"]
mod tests;
