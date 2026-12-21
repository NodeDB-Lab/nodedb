// SPDX-License-Identifier: BUSL-1.1

//! Resolution of the inverted index a full-text read of one field runs
//! against. Shared by text search, phrase search, score columns, the text
//! leg of hybrid search, and the BM25 leg of graph RAG.

use nodedb_fts::IndexScope;
use nodedb_types::text_search::{TextColumnFault, WHOLE_DOCUMENT};

use crate::data::executor::core_loop::CoreLoop;
use crate::data::executor::task::ExecutionTask;

impl CoreLoop {
    /// The index a read of `field` runs against. `None` field reads the
    /// whole-document index.
    ///
    /// The collection's full-text field set decides the answer. Every text
    /// read reaches this, so it refuses a read no ready index serves. A
    /// named field resolves only when a ready index covers it. A field that
    /// only a building index covers is `TextColumn { IndexBuilding }`. The
    /// whole document resolves when any ready index exists, and its scope
    /// holds every indexed field. Every other read is
    /// `TextColumn { NotIndexed }`.
    pub(in crate::data::executor) fn text_index<'a>(
        &self,
        task: &ExecutionTask,
        tid: u64,
        collection: &'a str,
        field: Option<&'a str>,
    ) -> crate::Result<IndexScope<'a>> {
        let column_error = |column: &str, fault| crate::Error::TextColumn {
            collection: collection.to_owned(),
            column: column.to_owned(),
            fault,
        };
        let index = match field {
            None => IndexScope::document(collection),
            Some(name) => IndexScope::field(collection, name)
                .ok_or_else(|| column_error(name, TextColumnFault::NotAColumn))?,
        };
        let fault = match self.doc_config(task.request.database_id.as_u64(), tid, collection) {
            Some(config) => config.text_fields.read_fault(field),
            None => Some(TextColumnFault::NotIndexed),
        };
        match fault {
            None => Ok(index),
            Some(fault) => Err(column_error(field.unwrap_or(WHOLE_DOCUMENT), fault)),
        }
    }
}

#[cfg(test)]
#[path = "text_index_tests.rs"]
mod tests;
