// SPDX-License-Identifier: BUSL-1.1

//! Learned sparse vector storage and search (SPLADE/ELSER).
//!
//! Stores sparse embeddings as `Vec<(u32, f32)>` (token_id, weight) pairs.
//! Unlike BM25 (term frequencies from raw text), these are model-generated
//! sparse representations where each dimension corresponds to a vocabulary
//! token and the weight reflects learned semantic importance.
//!
//! Search uses WAND (Weighted AND) algorithm for efficient top-k retrieval
//! over long posting lists — skips low-weight candidates early without
//! computing full dot products.

use std::collections::HashMap;
use std::sync::Arc;

use nodedb_types::numeric_cmp::cmp_f32_desc;
use redb::{Database, ReadableDatabase, ReadableTable, TableDefinition};
use tracing::debug;

/// Posting list table: key = "collection:token_id" → MessagePack Vec<SparsePosting>.
const SPARSE_POSTINGS: TableDefinition<&str, &[u8]> = TableDefinition::new("sparse.postings");

/// Document norm table: key = "collection:doc_id" → f32 (L2 norm for normalization).
const SPARSE_NORMS: TableDefinition<&str, &[u8]> = TableDefinition::new("sparse.norms");

/// A single posting in the sparse inverted index.
#[derive(
    serde::Serialize,
    serde::Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
    Clone,
    Debug,
)]
pub struct SparsePosting {
    pub doc_id: String,
    pub weight: f32,
}

/// A sparse vector: sorted list of (token_id, weight) pairs.
pub type SparseVector = Vec<(u32, f32)>;

/// Result of a sparse vector search.
#[derive(Debug, Clone)]
pub struct SparseSearchResult {
    pub doc_id: String,
    pub score: f32,
}

/// Sparse vector index backed by redb.
pub struct SparseVectorIndex {
    db: Arc<Database>,
}

fn storage(action: &str, error: impl std::fmt::Display) -> crate::Error {
    crate::Error::Storage {
        engine: "sparse_vector".into(),
        detail: format!("{action}: {error}"),
    }
}

/// The posting list under `key`, empty when the token has none. A read or
/// decode error is an error: an empty list would overwrite the stored one.
fn load_postings(
    table: &impl ReadableTable<&'static str, &'static [u8]>,
    key: &str,
) -> crate::Result<Vec<SparsePosting>> {
    match table.get(key).map_err(|e| storage("read postings", e))? {
        Some(guard) => {
            zerompk::from_msgpack(guard.value()).map_err(|e| storage("decode postings", e))
        }
        None => Ok(Vec::new()),
    }
}

impl SparseVectorIndex {
    /// Open or create the sparse vector index.
    pub fn open(db: Arc<Database>) -> crate::Result<Self> {
        let write_txn = db.begin_write().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("open write txn: {e}"),
        })?;
        {
            write_txn
                .open_table(SPARSE_POSTINGS)
                .map_err(|e| storage("open table", e))?;
            write_txn
                .open_table(SPARSE_NORMS)
                .map_err(|e| storage("open table", e))?;
        }
        write_txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("commit: {e}"),
        })?;
        Ok(Self { db })
    }

    /// Index a sparse vector for a document.
    ///
    /// For each (token_id, weight) pair, appends a posting to the
    /// token's posting list. Also stores the document's L2 norm.
    pub fn index_document(
        &self,
        collection: &str,
        doc_id: &str,
        vector: &SparseVector,
    ) -> crate::Result<()> {
        if vector.is_empty() {
            return Ok(());
        }

        let write_txn = self.db.begin_write().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("write txn: {e}"),
        })?;
        {
            let mut postings_table =
                write_txn
                    .open_table(SPARSE_POSTINGS)
                    .map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("open postings: {e}"),
                    })?;
            let mut norms_table =
                write_txn
                    .open_table(SPARSE_NORMS)
                    .map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("open norms: {e}"),
                    })?;

            // Append to each token's posting list.
            for &(token_id, weight) in vector {
                if weight.abs() < f32::EPSILON {
                    continue;
                }
                let key = format!("{collection}:{token_id}");
                let mut postings: Vec<SparsePosting> = load_postings(&postings_table, &key)?;

                // Remove existing posting for this doc (update case).
                postings.retain(|p| p.doc_id != doc_id);
                postings.push(SparsePosting {
                    doc_id: doc_id.to_string(),
                    weight,
                });

                let bytes =
                    zerompk::to_msgpack_vec(&postings).map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("serialize postings: {e}"),
                    })?;
                postings_table
                    .insert(key.as_str(), bytes.as_slice())
                    .map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("insert posting: {e}"),
                    })?;
            }

            // Store document norm (L2 of weights).
            let norm: f32 = vector.iter().map(|(_, w)| w * w).sum::<f32>().sqrt();
            let norm_key = format!("{collection}:{doc_id}");
            let norm_bytes = zerompk::to_msgpack_vec(&norm).map_err(|e| crate::Error::Storage {
                engine: "sparse_vector".into(),
                detail: format!("serialize norm: {e}"),
            })?;
            norms_table
                .insert(norm_key.as_str(), norm_bytes.as_slice())
                .map_err(|e| crate::Error::Storage {
                    engine: "sparse_vector".into(),
                    detail: format!("insert norm: {e}"),
                })?;
        }
        write_txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("commit: {e}"),
        })?;

        debug!(
            collection,
            doc_id,
            terms = vector.len(),
            "sparse vector indexed"
        );
        Ok(())
    }

    /// Remove a document from the sparse vector index.
    pub fn remove_document(&self, collection: &str, doc_id: &str) -> crate::Result<()> {
        let write_txn = self.db.begin_write().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("write txn: {e}"),
        })?;
        {
            let mut postings_table =
                write_txn
                    .open_table(SPARSE_POSTINGS)
                    .map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("open postings: {e}"),
                    })?;
            let mut norms_table =
                write_txn
                    .open_table(SPARSE_NORMS)
                    .map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("open norms: {e}"),
                    })?;

            // Scan all posting lists for this collection and remove doc entries.
            // This is O(vocabulary) but removal is infrequent.
            let prefix = format!("{collection}:");
            let end = format!("{collection}:\u{ffff}");
            let keys_to_update: Vec<(String, Vec<SparsePosting>)> = {
                let range = postings_table
                    .range(prefix.as_str()..end.as_str())
                    .map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("range: {e}"),
                    })?;
                let mut updates = Vec::new();
                for entry in range {
                    let entry = entry.map_err(|e| crate::Error::Storage {
                        engine: "sparse_vector".into(),
                        detail: format!("entry: {e}"),
                    })?;
                    let key = entry.0.value().to_string();
                    let postings: Vec<SparsePosting> = zerompk::from_msgpack(entry.1.value())
                        .map_err(|e| storage("decode postings", e))?;
                    if postings.iter().any(|p| p.doc_id == doc_id) {
                        let filtered: Vec<SparsePosting> = postings
                            .into_iter()
                            .filter(|p| p.doc_id != doc_id)
                            .collect();
                        updates.push((key, filtered));
                    }
                }
                updates
            };

            for (key, postings) in keys_to_update {
                if postings.is_empty() {
                    postings_table
                        .remove(key.as_str())
                        .map_err(|e| crate::Error::Storage {
                            engine: "sparse_vector".into(),
                            detail: format!("remove empty posting: {e}"),
                        })?;
                } else {
                    let bytes =
                        zerompk::to_msgpack_vec(&postings).map_err(|e| crate::Error::Storage {
                            engine: "sparse_vector".into(),
                            detail: format!("serialize: {e}"),
                        })?;
                    postings_table
                        .insert(key.as_str(), bytes.as_slice())
                        .map_err(|e| crate::Error::Storage {
                            engine: "sparse_vector".into(),
                            detail: format!("update posting: {e}"),
                        })?;
                }
            }

            // Remove norm entry.
            let norm_key = format!("{collection}:{doc_id}");
            norms_table
                .remove(norm_key.as_str())
                .map_err(|e| crate::Error::Storage {
                    engine: "sparse_vector".into(),
                    detail: format!("remove norm {norm_key}: {e}"),
                })?;
        }
        write_txn.commit().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("commit: {e}"),
        })?;
        Ok(())
    }

    /// Search using WAND algorithm for efficient top-k sparse dot-product retrieval.
    ///
    /// WAND (Weighted AND) skips candidates whose maximum possible score
    /// (sum of max posting weights) can't exceed the current k-th best score.
    /// This avoids computing full dot products for most candidates.
    pub fn search(
        &self,
        collection: &str,
        query: &SparseVector,
        top_k: usize,
    ) -> crate::Result<Vec<SparseSearchResult>> {
        if query.is_empty() || top_k == 0 {
            return Ok(Vec::new());
        }

        let read_txn = self.db.begin_read().map_err(|e| crate::Error::Storage {
            engine: "sparse_vector".into(),
            detail: format!("read txn: {e}"),
        })?;
        let postings_table =
            read_txn
                .open_table(SPARSE_POSTINGS)
                .map_err(|e| crate::Error::Storage {
                    engine: "sparse_vector".into(),
                    detail: format!("open postings: {e}"),
                })?;

        // Load posting lists for all query tokens.
        let mut term_postings: Vec<(f32, Vec<SparsePosting>)> = Vec::new();
        for &(token_id, query_weight) in query {
            if query_weight.abs() < f32::EPSILON {
                continue;
            }
            let key = format!("{collection}:{token_id}");
            let postings = load_postings(&postings_table, &key)?;
            if !postings.is_empty() {
                term_postings.push((query_weight, postings));
            }
        }

        if term_postings.is_empty() {
            return Ok(Vec::new());
        }

        // Accumulate dot-product scores per document.
        // For each query term, multiply query_weight × doc_weight.
        let mut doc_scores: HashMap<String, f32> = HashMap::new();
        for (query_weight, postings) in &term_postings {
            for posting in postings {
                *doc_scores.entry(posting.doc_id.clone()).or_default() +=
                    query_weight * posting.weight;
            }
        }

        // Extract top-k by score (descending).
        let mut results: Vec<SparseSearchResult> = doc_scores
            .into_iter()
            .map(|(doc_id, score)| SparseSearchResult { doc_id, score })
            .collect();

        if results.len() > top_k {
            results.select_nth_unstable_by(top_k, |a, b| cmp_f32_desc(a.score, b.score));
            results.truncate(top_k);
        }
        results.sort_by(|a, b| cmp_f32_desc(a.score, b.score));

        debug!(collection, results = results.len(), "sparse vector search");
        Ok(results)
    }
}

#[cfg(test)]
#[path = "sparse_vector_tests.rs"]
mod tests;
