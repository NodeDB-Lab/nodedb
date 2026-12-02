// SPDX-License-Identifier: Apache-2.0

//! An open transaction's view over one index.
//!
//! A transaction's writes are not in the index until it commits. A search
//! inside the transaction reads the index with the documents the transaction
//! replaced or removed hidden, and scores the transaction's own documents
//! from their analyzed tokens with the same query semantics and formula as
//! indexed documents. Indexed and staged documents score against snapshot
//! corpus statistics adjusted for hidden and staged writes.

use std::collections::HashMap;

use nodedb_types::{Surrogate, SurrogateBitmap};

use crate::codec::smallfloat;
use crate::posting::Bm25Params;
use crate::search::doc_score::term_score;
use crate::search::query_terms::ResolvedQuery;

/// A document the transaction wrote, with the analyzed tokens of the text
/// it holds in the index, in order.
#[derive(Debug, Clone)]
pub struct StagedDoc {
    pub doc_id: Surrogate,
    pub tokens: Vec<String>,
}

/// The transaction's writes as one index sees them.
#[derive(Debug, Clone)]
pub struct StagedView {
    hidden: SurrogateBitmap,
    hide_all: bool,
    docs: Vec<StagedDoc>,
    by_id: HashMap<Surrogate, usize>,
}

impl StagedView {
    /// `hidden`: indexed documents the transaction replaced or removed.
    /// `hide_all`: the transaction truncated the collection, so no indexed
    /// document counts. `docs`: the transaction's documents that hold text
    /// in this index. A document listed in `docs` is hidden in the index too.
    pub fn new(mut hidden: SurrogateBitmap, hide_all: bool, docs: Vec<StagedDoc>) -> Self {
        let by_id = docs
            .iter()
            .enumerate()
            .map(|(idx, doc)| {
                hidden.insert(doc.doc_id);
                (doc.doc_id, idx)
            })
            .collect();
        Self {
            hidden,
            hide_all,
            docs,
            by_id,
        }
    }

    /// Whether the transaction replaced or removed the indexed `doc_id`.
    pub fn hides(&self, doc_id: Surrogate) -> bool {
        self.hide_all || self.hidden.contains(doc_id)
    }

    /// Whether every indexed document is hidden.
    pub fn hides_all(&self) -> bool {
        self.hide_all
    }

    /// Indexed documents the transaction replaced or removed.
    pub fn hidden(&self) -> &SurrogateBitmap {
        &self.hidden
    }

    /// The transaction's documents that hold text in this index.
    pub fn docs(&self) -> &[StagedDoc] {
        &self.docs
    }

    /// The staged document `doc_id`, when the transaction wrote one that
    /// holds text in this index.
    pub fn doc(&self, doc_id: Surrogate) -> Option<&StagedDoc> {
        self.by_id.get(&doc_id).and_then(|idx| self.docs.get(*idx))
    }

    /// Whether any staged document holds `term`.
    pub(crate) fn holds_term(&self, term: &str) -> bool {
        self.docs.iter().any(|d| d.tokens.iter().any(|t| t == term))
    }

    /// Every distinct token of the staged documents.
    pub(crate) fn vocabulary(&self) -> Vec<&str> {
        let mut terms: Vec<&str> = self
            .docs
            .iter()
            .flat_map(|d| d.tokens.iter().map(String::as_str))
            .collect();
        terms.sort_unstable();
        terms.dedup();
        terms
    }

    /// Added document count and token sum from non-empty staged documents.
    pub(crate) fn corpus_delta(&self) -> (u32, u64) {
        let mut docs = 0u32;
        let mut total_len = 0u64;
        for doc in &self.docs {
            if !doc.tokens.is_empty() {
                docs = docs.saturating_add(1);
                total_len = total_len.saturating_add(doc.tokens.len() as u64);
            }
        }
        (docs, total_len)
    }

    /// Staged document frequency of each term in `terms`, parallel to `terms`.
    pub(crate) fn term_dfs(&self, terms: &[String]) -> Vec<u32> {
        let mut dfs = vec![0u32; terms.len()];
        if terms.is_empty() || self.docs.is_empty() {
            return dfs;
        }
        let mut slots: HashMap<&str, usize> = HashMap::with_capacity(terms.len());
        for (idx, term) in terms.iter().enumerate() {
            slots.entry(term.as_str()).or_insert(idx);
        }
        let mut seen = vec![false; terms.len()];
        for doc in &self.docs {
            seen.fill(false);
            for token in &doc.tokens {
                let Some(&slot) = slots.get(token.as_str()) else {
                    continue;
                };
                if !seen[slot] {
                    seen[slot] = true;
                    dfs[slot] = dfs[slot].saturating_add(1);
                }
            }
        }
        for (idx, term) in terms.iter().enumerate() {
            if let Some(&slot) = slots.get(term.as_str()) {
                dfs[idx] = dfs[slot];
            }
        }
        dfs
    }
}

/// Per-term contributions of a staged document to `query`, parallel to the
/// query's terms. `None` when a negative term excludes the document.
pub(crate) fn staged_contributions(
    query: &ResolvedQuery,
    doc: &StagedDoc,
    params: &Bm25Params,
) -> Option<Vec<Option<f32>>> {
    let mut tf: HashMap<&str, u32> = HashMap::new();
    for token in &doc.tokens {
        *tf.entry(token.as_str()).or_insert(0) += 1;
    }
    if query
        .negative_terms
        .iter()
        .any(|term| tf.contains_key(term.as_str()))
    {
        return None;
    }
    let doc_len = u32::try_from(doc.tokens.len()).unwrap_or(u32::MAX);
    let fieldnorm = smallfloat::encode(doc_len);
    Some(
        query
            .texts
            .iter()
            .zip(&query.dfs)
            .map(|(text, &df)| {
                tf.get(text.as_str()).map(|freq| {
                    term_score(
                        crate::bm25::idf(df, query.total_docs),
                        *freq,
                        fieldnorm,
                        query.avg_doc_len,
                        params,
                    )
                })
            })
            .collect(),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn staged_docs_are_hidden_in_the_index() {
        let view = StagedView::new(
            SurrogateBitmap::new(),
            false,
            vec![StagedDoc {
                doc_id: Surrogate(7),
                tokens: vec!["rust".into()],
            }],
        );
        assert!(view.hides(Surrogate(7)));
        assert!(!view.hides(Surrogate(8)));
        assert!(view.doc(Surrogate(7)).is_some());
        assert!(view.holds_term("rust"));
        assert!(!view.holds_term("python"));
    }

    #[test]
    fn truncate_hides_every_indexed_document() {
        let view = StagedView::new(SurrogateBitmap::new(), true, Vec::new());
        assert!(view.hides(Surrogate(1)));
        assert!(view.hides_all());
    }

    #[test]
    fn corpus_delta_counts_only_non_empty_docs() {
        let view = StagedView::new(
            SurrogateBitmap::new(),
            false,
            vec![
                StagedDoc {
                    doc_id: Surrogate(1),
                    tokens: vec!["rust".into(), "async".into()],
                },
                StagedDoc {
                    doc_id: Surrogate(2),
                    tokens: Vec::new(),
                },
                StagedDoc {
                    doc_id: Surrogate(3),
                    tokens: vec!["tokio".into()],
                },
            ],
        );
        assert_eq!(view.corpus_delta(), (2, 3));
    }

    #[test]
    fn term_dfs_deduplicates_per_doc_and_supports_duplicate_query_terms() {
        let view = StagedView::new(
            SurrogateBitmap::new(),
            false,
            vec![
                StagedDoc {
                    doc_id: Surrogate(1),
                    tokens: vec!["rust".into(), "rust".into(), "tokio".into()],
                },
                StagedDoc {
                    doc_id: Surrogate(2),
                    tokens: vec!["rust".into()],
                },
                StagedDoc {
                    doc_id: Surrogate(3),
                    tokens: Vec::new(),
                },
            ],
        );
        let terms = vec![
            "rust".to_string(),
            "tokio".to_string(),
            "rust".to_string(),
            "missing".to_string(),
        ];
        assert_eq!(view.term_dfs(&terms), vec![2, 1, 2, 0]);
        assert!(view.term_dfs(&[]).is_empty());
    }
}
