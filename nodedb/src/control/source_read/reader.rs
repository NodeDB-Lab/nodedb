// SPDX-License-Identifier: BUSL-1.1

//! Batched read of a write's source relation.

use futures::future::BoxFuture;
use nodedb_physical::physical_plan::{QuerySource, RowSource};

use super::context::SourceReadContext;
use super::pages::PageReader;

/// Rows per batch a query source yields: the page size of a page source, so
/// a write sized per batch sees the same batch size from either source.
const QUERY_BATCH_ROWS: usize = 4_096;

/// A batched reader over a [`RowSource`]. Each batch holds shaped msgpack
/// rows, ready for the write that consumes them.
pub(crate) enum SourceReader<'s> {
    Pages(PageReader),
    Query {
        source: &'s QuerySource,
        /// The rows not yet handed out. `None` until the query runs.
        pending: Option<std::vec::IntoIter<Vec<u8>>>,
    },
}

impl<'s> SourceReader<'s> {
    pub(crate) fn new(source: &'s RowSource) -> crate::Result<Self> {
        Ok(match source {
            RowSource::DocumentPages(page) => SourceReader::Pages(PageReader::new(page)?),
            RowSource::Query(query) => SourceReader::Query {
                source: query,
                pending: None,
            },
        })
    }

    /// The next batch of shaped rows. `None` once the source is exhausted. A
    /// batch can be empty while more follow.
    ///
    /// The read re-enters the gateway from inside a write that the gateway
    /// is already running, so the future is boxed here. That bounds the
    /// nested future type the compiler checks for `Send`.
    pub(crate) fn next_batch<'a>(
        &'a mut self,
        ctx: &'a SourceReadContext<'a>,
    ) -> BoxFuture<'a, crate::Result<Option<Vec<Vec<u8>>>>> {
        Box::pin(async move {
            match self {
                SourceReader::Pages(pages) => pages.next_page(ctx).await,
                SourceReader::Query { source, pending } => {
                    if pending.is_none() {
                        let rows = super::query::read_query_rows(ctx, source).await?;
                        *pending = Some(rows.into_iter());
                    }
                    let Some(rows) = pending.as_mut() else {
                        return Ok(None);
                    };
                    let batch: Vec<Vec<u8>> = rows.by_ref().take(QUERY_BATCH_ROWS).collect();
                    Ok((!batch.is_empty()).then_some(batch))
                }
            }
        })
    }
}
