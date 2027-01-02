# Full-Text Search

NodeDB's full-text search engine provides Block-Max WAND (BMW) optimized BM25 ranking with 27-language support, CJK bigram tokenization, fuzzy matching, and native hybrid fusion with vector search — all in a single query. The engine is implemented in the shared `nodedb-fts` crate, used identically by Origin (server), Lite (embedded), and WASM.

## When to Use

- Text search across documents (articles, products, logs)
- Search-as-you-type with fuzzy matching
- Multilingual content search (including CJK, Arabic, Hindi)
- Hybrid retrieval: combine keyword matching with semantic similarity
- Per-field weighted scoring (title vs body)

## Key Features

- **Block-Max WAND (BMW) scoring** — Two-level skip optimization: WAND pivot selection across terms + block-level pruning via precomputed upper bounds. Skips entire 128-doc blocks that can't beat the current top-k threshold.
- **BM25 ranking** — Standard relevance scoring with term frequency, inverse document frequency, and SmallFloat fieldnorm-aware length normalization (4x space reduction).
- **16 Snowball stemmers** — Arabic, Danish, Dutch, English, Finnish, French, German, Hungarian, Italian, Norwegian, Portuguese, Romanian, Russian, Spanish, Swedish, Turkish.
- **27-language stop words** — Per-language sorted stop word lists (always compiled in, ~50KB total). Covers: English, German, French, Spanish, Italian, Portuguese, Dutch, Swedish, Norwegian, Danish, Finnish, Romanian, Russian, Turkish, Hungarian, Czech, Polish, Greek, Arabic, Hebrew, Hindi, Chinese, Japanese, Korean, Thai, Vietnamese, Indonesian.
- **CJK tokenization** — Overlapping character bigrams for Chinese, Japanese and Korean, with no dictionary needed. Japanese and Korean use lindera dictionary segmentation when a built dictionary directory is configured. Thai uses ICU word segmentation.
- **Korean Hangul decomposition** — Decomposes Hangul syllables into Jamo components for morphological matching.
- **AND-first with OR fallback** — Tries AND semantics first; if zero results, falls back to OR with a coverage penalty (`matched_terms / total_terms`).
- **Phrase proximity boost** — Consecutive query tokens at consecutive positions get up to 3x score boost.
- **Per-collection analyzer binding** — Each collection can configure its analyzer and language via `CREATE SEARCH INDEX ... ANALYZER '<name>'`. The bound analyzer is honored in every tokenization path — index time, query time, phrase-term canonicalization, and in-transaction staged writes (read-your-own-writes) — eliminating mismatch bugs.
- **Field-aware BM25** — Weighted multi-field scoring: `final_score = Σ(weight_i × bm25(field_i))`. Title matches score higher than body matches.
- **Fuzzy matching** — Levenshtein distance-based matching with adaptive thresholds (1 edit for 4-6 chars, 2 for 7+).
- **Synonyms** — Define synonym groups for query-time expansion.
- **Highlighting** — Return matched terms with byte offsets or wrapped in custom tags.
- **N-gram and edge-ngram** — Partial-word matching for autocomplete and substring search.
- **Posting compression** — Delta-encoded, variable-width bitpacked doc IDs and frequencies with SIMD-accelerated unpacking (SSE2 on x86_64, NEON on AArch64, scalar fallback).
- **LSM storage** — In-memory memtable with configurable spill thresholds, immutable compressed segments, level-based compaction (8×8 tiering), and parallel index build.
- **Hybrid vector fusion** — Reciprocal Rank Fusion (RRF) merges BM25 text results with vector similarity in one query.

## Declared Fields

A search reads only the fields a search index declares. A collection with no search index stores no postings.

- A search on a field that no search index declares returns SQLSTATE `42703`. The message names the `CREATE SEARCH INDEX` statement to run.
- `text_match(*, ...)` needs at least one search index on the collection. It covers only the declared fields.
- `CREATE SEARCH INDEX` indexes the rows already stored. A bitemporal collection also indexes its row history.
- A search during an index build returns SQLSTATE `55000`. Run the search again after the build finishes.
- `DROP INDEX <name>` removes the postings of that index. A new `CREATE SEARCH INDEX` rebuilds them from the stored rows.

## Examples

```sql
-- Create a full-text index
CREATE COLLECTION articles TYPE document;
CREATE SEARCH INDEX ON articles FIELDS title, body
    ANALYZER 'english'
    FUZZY true;

-- `CREATE FULLTEXT INDEX` is an exact alias, and the column list may also be
-- written in parentheses. ANALYZER takes 'standard' or a supported language
-- name; an unknown name is rejected rather than silently falling back.
-- FUZZY sets the collection default — queries may still opt in per call.
CREATE FULLTEXT INDEX idx_articles_text ON articles (title, body) ANALYZER 'english';

-- Basic search with text_match
SELECT title, bm25_score(body, 'distributed database rust') AS score
FROM articles
WHERE text_match(body, 'distributed database rust')
ORDER BY score DESC
LIMIT 20;

-- Using SEARCH() as an alias (equivalent to text_match)
SELECT title, bm25_score(body, 'distributed database rust') AS score
FROM articles
WHERE SEARCH(body, 'distributed database rust')
ORDER BY score DESC
LIMIT 20;

-- Fuzzy search (handles typos)
SELECT title FROM articles
WHERE text_match(title, 'databse', mode => 'or', fuzzy => true);

-- Hybrid search: BM25 + vector similarity (RRF fusion)
SELECT title, rrf_score(vector_distance(embedding, ARRAY[0.3, 0.4]), bm25_score(body, 'distributed systems')) AS score
FROM articles
ORDER BY score DESC
LIMIT 10;

-- Highlighting
SELECT title, ts_headline(body, 'graph traversal') AS snippet
FROM articles
WHERE text_match(body, 'graph traversal')
LIMIT 10;

-- Search with synonyms
CREATE SYNONYM GROUP db_terms AS ('database', 'db', 'datastore');

SELECT title FROM articles
WHERE text_match(body, 'db performance');
-- Also matches "database performance" and "datastore performance"

-- Per-collection analyzer (German)
CREATE SEARCH INDEX ON german_articles (body) ANALYZER 'german';

-- CJK search (bigram tokenization automatic for CJK codepoints)
SELECT title FROM articles
WHERE text_match(body, '全文検索');
```

## Analyzers

Full-text indexes use analyzers to process text. An analyzer is a pipeline: Unicode normalization → lowercase → split → stop word removal → stemming. CJK text is automatically routed to the bigram tokenizer regardless of the configured analyzer.

The `standard` analyzer and all language-specific analyzers keep hyphens (`-`) and underscores (`_`) inside a word and trim leading or trailing ones. Other punctuation, such as `/`, splits text into separate tokens. `simple` splits on whitespace only, and `ngram` / `edge_ngram` split on all non-alphanumeric characters.

| Analyzer                        | What it does                                                                                 |
| ------------------------------- | -------------------------------------------------------------------------------------------- |
| `standard`                      | English pipeline: NFD normalize, lowercase, split, English stop words, Snowball English stem |
| `simple`                        | Lowercase + whitespace split. No stemming or stop words.                                     |
| `keyword`                       | Entire input as a single lowercase token.                                                    |
| `cjk_bigram`                    | CJK bigram tokenization for all CJK scripts.                                                 |
| `ngram` / `ngram:2:4`           | Character n-grams (configurable min:max).                                                    |
| `edge_ngram` / `edge_ngram:2:5` | Prefix-anchored n-grams for autocomplete.                                                    |

### Language-Specific Analyzers

Set via `CREATE SEARCH INDEX ... ANALYZER '<name>'`:

| Languages (Snowball stemming)                                                                                                                    | Codes                                                                                          |
| ------------------------------------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------- |
| Arabic, Danish, Dutch, English, Finnish, French, German, Hungarian, Italian, Norwegian, Portuguese, Romanian, Russian, Spanish, Swedish, Turkish | `ar`, `da`, `nl`, `en`, `fi`, `fr`, `de`, `hu`, `it`, `no`, `pt`, `ro`, `ru`, `es`, `sv`, `tr` |

| Languages (stop words only, no stemmer)                     | Codes                                    |
| ----------------------------------------------------------- | ---------------------------------------- |
| Czech, Greek, Hebrew, Hindi, Indonesian, Polish, Vietnamese | `cs`, `el`, `he`, `hi`, `id`, `pl`, `vi` |

| CJK and Thai languages | Codes | Segmentation                                                       |
| ---------------------- | ----- | ------------------------------------------------------------------ |
| Chinese                | `zh`  | Character bigrams                                                  |
| Japanese               | `ja`  | lindera with IPADIC from `NODEDB_FTS_IPADIC_DIR`, else bigrams     |
| Korean                 | `ko`  | lindera with ko-dic from `NODEDB_FTS_KO_DIC_DIR`, else bigrams     |
| Thai                   | `th`  | ICU word segmentation                                              |

`NODEDB_FTS_IPADIC_DIR` and `NODEDB_FTS_KO_DIC_DIR` name a built lindera dictionary directory. A missing or unreadable dictionary falls back to character bigrams.

## Internals

### Query Algorithm: Block-Max WAND

Posting lists are split into 128-document blocks. Each block stores precomputed metadata: `block_max_tf` and `block_min_fieldnorm`. During scoring:

1. **WAND pivot selection**: Terms sorted by current doc_id. Accumulate per-term `max_score` until sum exceeds the k-th best score. The pivot doc_id is selected.
2. **Block-level pruning**: Before decompressing a block, compute upper bound from block metadata. Skip if it can't beat the current threshold.
3. **Top-k min-heap**: Fixed-capacity binary heap. Threshold = heap root when full.

Documents are scored using u32 integer IDs throughout (assigned via DocIdMap). String doc IDs are resolved only for the final top-k results (deferred resolution).

### Posting Compression

- **Delta encoding**: Sorted doc IDs stored as deltas (first absolute, rest as differences).
- **Variable-width bitpacking**: Deltas and frequencies packed at the minimum required bit width. 3-byte header: `[count: u16][bit_width: u8]`.
- **SIMD unpack**: Runtime dispatch to SSE2 (x86_64) or NEON (AArch64). Processes 4 values per iteration. Scalar fallback on all platforms.
- **SmallFloat fieldnorms**: Document lengths quantized to 1 byte (3-bit mantissa + exponent). 4x space reduction, <25% error dampened by BM25's `b=0.75`.

### LSM Architecture

Writes accumulate in an in-memory memtable (`HashMap<String, Vec<CompactPosting>>`). When the memtable exceeds a configurable threshold (default 32M posting entries or 100K unique terms), it is flushed to an immutable compressed segment stored via the backend. Queries merge the active memtable with all persisted segments.

Segments use level-based compaction (8 levels, 8 segments per level). When a level fills, all segments are N-way merged into one segment at the next level.

## Hybrid Search

The most powerful feature is combining BM25 with vector search. This handles the common RAG problem where keyword matching catches exact terms that embeddings miss, and embeddings catch semantic meaning that keywords miss.

NodeDB fuses both result sets using Reciprocal Rank Fusion (RRF) — no application-level merging needed. The fusion happens inside the query engine in a single pass.

## Temporal Full-Text Search

The FTS engine is an index. It points at records; it does not carry temporal columns itself. To search text at a point in time, attach an FTS index to a Document collection that has `bitemporal = true`. The Document collection holds the text fields and temporal columns; the FTS index resolves candidate IDs; `AS OF` filtering happens at the Document layer.

See [Bitemporal Queries — Bitemporal Full-Text Search](bitemporal.md#bitemporal-full-text-search) for a worked example.

## Related

- [Vector Search](vectors.md) — Hybrid vector + text fusion
- [Graph](graph.md) — Graph context can further refine search results (GraphRAG)
- [Bitemporal Queries](bitemporal.md) — Temporal composition pattern

[Back to docs](README.md)
