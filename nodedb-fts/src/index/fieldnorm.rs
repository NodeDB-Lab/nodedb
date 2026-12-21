// SPDX-License-Identifier: Apache-2.0

//! Fieldnorm storage: SmallFloat-encoded document lengths per collection.
//!
//! Stores a compact `Vec<u8>` array indexed by surrogate for low surrogates
//! (`< FLAT_FIELDNORM_CAP`) and sparse per-doc metadata entries for high
//! surrogates so global `u32` surrogates never trigger multi-GiB allocations
//! or lose BM25 fieldnorms.

use nodedb_types::Surrogate;

use crate::backend::FtsBackend;
use crate::codec::smallfloat;
use crate::index::FtsIndex;
use crate::scope::IndexScope;

/// Upper bound on surrogates stored in the contiguous `"fieldnorms"` blob
/// (64 KiB). Surrogates at or above this cap use per-doc sparse metadata keys.
pub(crate) const FLAT_FIELDNORM_CAP: u32 = 65_536;

/// Previous fieldnorm slot state for rollback on a partial document write.
pub(crate) enum PrevFieldnorm {
    Sparse(Option<Vec<u8>>),
    Flat {
        prev_len: usize,
        prev_byte: Option<u8>,
    },
}

fn sparse_fieldnorm_key(doc_id: Surrogate) -> String {
    format!("fieldnorms:d:{}", doc_id.0)
}

impl<B: FtsBackend> FtsIndex<B> {
    /// Get the fieldnorm (SmallFloat-encoded doc length) for a doc.
    ///
    /// Returns the decoded approximate u32 length, or `None` if not stored.
    pub fn read_fieldnorm<'a>(
        &self,
        database_id: u64,
        tid: u64,
        index: impl Into<IndexScope<'a>>,
        doc_id: Surrogate,
    ) -> Result<Option<u32>, B::Error> {
        let index = index.into();
        let idx = doc_id.0 as usize;
        if doc_id.0 >= FLAT_FIELDNORM_CAP {
            let key = sparse_fieldnorm_key(doc_id);
            if let Some(bytes) = self.backend.read_meta(database_id, tid, index, &key)?
                && let Some(&encoded) = bytes.first()
            {
                return Ok(Some(smallfloat::decode(encoded)));
            }
        }
        let data = self
            .backend
            .read_meta(database_id, tid, index, "fieldnorms")?;
        match data {
            Some(bytes) if idx < bytes.len() => Ok(Some(smallfloat::decode(bytes[idx]))),
            _ => Ok(None),
        }
    }

    /// Write a fieldnorm byte for a surrogate. Stores low surrogates in the
    /// flat array up to [`FLAT_FIELDNORM_CAP`] and sparse metadata beyond it.
    pub fn write_fieldnorm<'a>(
        &self,
        database_id: u64,
        tid: u64,
        index: impl Into<IndexScope<'a>>,
        doc_id: Surrogate,
        doc_length: u32,
    ) -> Result<(), B::Error> {
        self.write_fieldnorm_with_prev(database_id, tid, index.into(), doc_id, doc_length)
            .map(|_| ())
    }

    /// Write a fieldnorm byte and return the prior slot state for rollback.
    pub(crate) fn write_fieldnorm_with_prev(
        &self,
        database_id: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_id: Surrogate,
        doc_length: u32,
    ) -> Result<PrevFieldnorm, B::Error> {
        let encoded = smallfloat::encode(doc_length);
        if doc_id.0 >= FLAT_FIELDNORM_CAP {
            let key = sparse_fieldnorm_key(doc_id);
            let prev = self.backend.read_meta(database_id, tid, index, &key)?;
            self.backend
                .write_meta(database_id, tid, index, &key, &[encoded])?;
            return Ok(PrevFieldnorm::Sparse(prev));
        }

        let mut data = self
            .backend
            .read_meta(database_id, tid, index, "fieldnorms")?
            .unwrap_or_default();

        let idx = doc_id.0 as usize;
        let prev_len = data.len();
        let prev_byte = data.get(idx).copied();
        if idx >= data.len() {
            data.resize(idx + 1, 0);
        }
        data[idx] = encoded;

        self.backend
            .write_meta(database_id, tid, index, "fieldnorms", &data)?;
        Ok(PrevFieldnorm::Flat {
            prev_len,
            prev_byte,
        })
    }

    /// Restore a fieldnorm slot to the state returned by [`Self::write_fieldnorm_with_prev`].
    pub(crate) fn restore_fieldnorm(
        &self,
        database_id: u64,
        tid: u64,
        index: IndexScope<'_>,
        doc_id: Surrogate,
        prev: PrevFieldnorm,
    ) -> Result<(), B::Error> {
        match prev {
            PrevFieldnorm::Sparse(prev_bytes) => {
                let key = sparse_fieldnorm_key(doc_id);
                let bytes = prev_bytes.unwrap_or_default();
                self.backend
                    .write_meta(database_id, tid, index, &key, &bytes)
            }
            PrevFieldnorm::Flat {
                prev_len,
                prev_byte,
            } => {
                let mut data = self
                    .backend
                    .read_meta(database_id, tid, index, "fieldnorms")?
                    .unwrap_or_default();
                let idx = doc_id.0 as usize;
                if let Some(byte) = prev_byte {
                    if idx < data.len() {
                        data[idx] = byte;
                    }
                } else if data.len() > prev_len {
                    data.truncate(prev_len);
                }
                self.backend
                    .write_meta(database_id, tid, index, "fieldnorms", &data)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use nodedb_types::Surrogate;

    use super::FLAT_FIELDNORM_CAP;
    use crate::backend::FtsBackend;
    use crate::backend::memory::MemoryBackend;
    use crate::codec::smallfloat;
    use crate::index::FtsIndex;
    use crate::test_support::test_governor;

    const DB: u64 = 0;
    const T: u64 = 1;

    #[test]
    fn fieldnorm_roundtrip() {
        let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
        idx.write_fieldnorm(DB, T, "col", Surrogate(0), 100)
            .unwrap();
        idx.write_fieldnorm(DB, T, "col", Surrogate(5), 50).unwrap();

        let norm0 = idx
            .read_fieldnorm(DB, T, "col", Surrogate(0))
            .unwrap()
            .unwrap();
        let norm5 = idx
            .read_fieldnorm(DB, T, "col", Surrogate(5))
            .unwrap()
            .unwrap();

        assert!(norm0 <= 100);
        assert!(norm5 <= 50);
        assert_eq!(norm0, smallfloat::decode(smallfloat::encode(100)));
        assert_eq!(norm5, smallfloat::decode(smallfloat::encode(50)));
    }

    #[test]
    fn fieldnorm_missing_doc() {
        let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
        assert_eq!(
            idx.read_fieldnorm(DB, T, "col", Surrogate(99)).unwrap(),
            None
        );
    }

    #[test]
    fn fieldnorm_overwrite() {
        let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
        idx.write_fieldnorm(DB, T, "col", Surrogate(0), 100)
            .unwrap();
        idx.write_fieldnorm(DB, T, "col", Surrogate(0), 200)
            .unwrap();

        let norm = idx
            .read_fieldnorm(DB, T, "col", Surrogate(0))
            .unwrap()
            .unwrap();
        assert_eq!(norm, smallfloat::decode(smallfloat::encode(200)));
    }

    #[test]
    fn high_surrogate_fieldnorm_roundtrips_without_oom() {
        let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
        let cases = [
            (Surrogate(FLAT_FIELDNORM_CAP), 42u32),
            (Surrogate(100_000_000), 317u32),
            (Surrogate(u32::MAX - 1), 1_024u32),
        ];

        for &(doc_id, len) in &cases {
            idx.write_fieldnorm(DB, T, "col", doc_id, len).unwrap();
        }

        for &(doc_id, len) in &cases {
            let got = idx.read_fieldnorm(DB, T, "col", doc_id).unwrap().unwrap();
            assert_eq!(got, smallfloat::decode(smallfloat::encode(len)));
        }

        // Overwrite works at high surrogates and neighbors remain None.
        idx.write_fieldnorm(DB, T, "col", Surrogate(u32::MAX - 1), 77)
            .unwrap();
        assert_eq!(
            idx.read_fieldnorm(DB, T, "col", Surrogate(u32::MAX - 1))
                .unwrap()
                .unwrap(),
            smallfloat::decode(smallfloat::encode(77))
        );
        assert_eq!(
            idx.read_fieldnorm(DB, T, "col", Surrogate(100_000_001))
                .unwrap(),
            None
        );
        // Flat array is not allocated for high surrogates.
        assert!(
            idx.backend
                .read_meta(
                    DB,
                    T,
                    crate::scope::IndexScope::document("col"),
                    "fieldnorms"
                )
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn index_and_search_high_surrogate_end_to_end() {
        let idx = FtsIndex::new(MemoryBackend::new(), test_governor());
        let high = Surrogate(u32::MAX - 1);
        idx.index_document(DB, T, "col", high, "distributed hybrid database search")
            .unwrap();

        let got = idx.read_fieldnorm(DB, T, "col", high).unwrap().unwrap();
        assert_eq!(got, smallfloat::decode(smallfloat::encode(4)));

        let results = idx
            .search(
                DB,
                T,
                crate::scope::IndexScope::document("col"),
                crate::FtsSearchParams {
                    query: "hybrid",
                    top_k: 5,
                    fuzzy_enabled: false,
                    mode: crate::posting::QueryMode::And,
                    prefilter: None,
                },
            )
            .unwrap();
        assert_eq!(results.len(), 1);
        assert_eq!(results[0].doc_id, high);

        idx.remove_document(DB, T, "col", high).unwrap();
        assert_eq!(
            idx.backend
                .collection_stats(DB, T, crate::scope::IndexScope::document("col"))
                .unwrap(),
            (0, 0)
        );
    }
}
