# Known Limitations

NodeDB developers and operators use this reference to identify active limits and avoid each one.

## Graph Engine

- **Batch and traversal caps.** `GRAPH INSERT EDGE` and `GRAPH DELETE EDGE` accept at most `1000` edges per statement. Edge `TYPE` labels cap at `256` bytes, and traversals stop at depth `64`. Split larger loads across multiple statements.
- **Graph reads under RLS.** `GRAPH TRAVERSE`, `GRAPH PATH`, `GRAPH NEIGHBORS`, and `MATCH` stop with SQLSTATE `0A000` under read RLS. Graph algorithms, GraphRAG fusion, and `SHOW GRAPH STATS` also stop under read policies. Run SQL `SELECT` for filtered reads, or use a role free of read policies.

See [Graph](graph.md).

## Bitemporal Queries

- **Index engines hold no valid time.** Native `WITH (bitemporal=true)` covers Document, Columnar, Timeseries, Graph, and Array collections. Key-Value, Spatial, and vector-primary collections reject `_ts_valid_from` and `_ts_valid_until` writes. Attach indexes to a `bitemporal=true` Document collection for `AS OF` queries. Use a `bitemporal=true` strict Document collection with a `UNIQUE` index for temporal key-value data.
- **Audit-log and range limits.** Graph reads reject `AS OF SYSTEM TIME NULL` and `FOR VALID_TIME FROM ... TO ...` clauses. `ARRAY_AGG` and database clones also reject `AS OF SYSTEM TIME NULL`. Pass a timestamp to `AS OF SYSTEM TIME`, and use `ARRAY_SLICE` for array history.
- **Write-statement temporal clauses.** `UPDATE`, `DELETE`, and `MERGE` reject `FOR VALID_TIME`, `FOR SYSTEM_TIME`, and `AS OF` clauses. `MERGE` and `UPDATE ... FROM` also reject `_ts_valid_from` and `_ts_valid_until` assignments. Set valid-time bounds through `INSERT`, `UPSERT`, or single-table `UPDATE`.
- **History retention scope.** Automatic `audit_retain_ms` pruning covers Array collections only. `CREATE RETENTION POLICY` covers Timeseries collections only. Document, Columnar, and Graph collections keep history until you remove rows explicitly.
- **Cross-node clock skew.** Single-shard writes outside the Calvin sequencer read system time from the writing node clock. Synchronize cluster clocks with NTP or PTP to bound visibility skew across nodes.

See [Bitemporal Queries](bitemporal.md).

## CRDT Collections

- **Primary-key DML only.** `UPDATE` and `DELETE` on `crdt=true` collections must filter by primary key (`WHERE pk = ...` or `IN`). Predicate-based mutations return an error. `UPDATE SET` accepts literal values only. Target CRDT rows by primary key with literals, or use a non-CRDT Document collection.
- **Unsupported conflict clauses.** `INSERT ... IF NOT EXISTS`, `ON CONFLICT DO UPDATE`, and `GENERATED ALWAYS AS` fields fail on `crdt=true` collections. Typeguard `DEFAULT` and `VALUE` clauses also fail on `crdt=true` collections. Write rows via `INSERT` or `UPSERT` with explicit field values.
- **Write RLS on CRDT DML.** SQL and native CRDT writes stop under write RLS policies. The merged row exists only after Data Plane merge. Submit writes via WebSocket Sync or `POST /v1/collections/{name}/crdt/apply` instead. Those paths check write policies against the post-merge image.
- **Read RLS on CRDT reads.** Direct CRDT reads, version reads, and delta exports stop under read RLS policies. Apply previews also stop under read policies. Run SQL `SELECT` queries for RLS-filtered reads.

## Row-Level Security and Redaction

- **Array exclusion.** RLS policies and `CREATE REDACTION POLICY` do not cover `CREATE ARRAY` collections (`0A000`). Control array access with `GRANT` permissions.
- **Writes without row images.** Write RLS policies reject `TRUNCATE`, `INSERT ... SELECT`, and node-label mutations. Key-value atomics (`INCR`, `DECR`, `CAS`, `TRANSFER`) and raw edge-batch opcodes also stop. Use `DELETE` instead of `TRUNCATE`, and use `GRAPH INSERT EDGE` or `GRAPH DELETE EDGE`.
- **Clone materialization.** `ALTER DATABASE ... MATERIALIZE` and `DROP DATABASE ... FORCE` stop when RLS applies to either side. The source cannot hold a read policy, and the target cannot hold a write policy. Remove those policies before materializing the clone.

See [Row-Level Security](security/rls.md).

## SQL and Engine Boundaries

| Area | Limit | Action |
| --- | --- | --- |
| Cross-table DML | `UPDATE ... JOIN`, `DELETE ... USING`, and `DELETE ... JOIN` are unsupported. | Rewrite `DELETE` joins as `WHERE col IN (SELECT ...)`. |
| `UPDATE ... FROM` | Document collections only. Accepts one non-joined `FROM` table or CTE and requires an equi-join `WHERE`. | Pre-join multiple source tables inside a `WITH` CTE. |
| `INSERT ... SELECT` and `MERGE` | Target must be a Document collection. `MERGE` rejects `SET *`, `INSERT *`, `INSERT ROW`, tuple targets, multi-row `VALUES`, and `MERGE UPDATE` `WHERE`. | Use explicit columns and one `VALUES` row per `MERGE` insert, or use `INSERT` and `UPSERT` on other engines. |
| Bounded DML | `UPDATE ... LIMIT` and `DELETE ... ORDER BY` fail. `DELETE ... LIMIT <n>` removes any `n` matching rows, in no fixed order. | Filter target keys in a `WHERE pk IN (SELECT ... ORDER BY ... LIMIT ...)` subquery. |
| Timeseries DML | Append-only. `UPDATE`, `UPDATE ... FROM`, `UPSERT`, `DELETE`, `INSERT ... SELECT`, `COPY FROM`, and point lookups fail. | Remove expired partitions with `CREATE RETENTION POLICY`, or remove all rows with `TRUNCATE`. |
| Key-Value DML | `UPDATE SET` accepts literal right-hand values only. `INSERT ... SELECT` and `MERGE` fail. | Compute values in the client, or use a Document collection. |
| Vector-primary (`engine='vector'`) | `INSERT ... SELECT`, `UPDATE ... FROM`, `MERGE`, and `ALTER COLLECTION ... ADD COLUMN` fail. | Declare all `payload_indexes` at `CREATE COLLECTION`. |
| Array SQL | Standard `SELECT`, `INSERT`, `UPSERT`, `UPDATE`, `DELETE`, `TRUNCATE`, and `MERGE` fail. | Use `CREATE ARRAY`, `INSERT INTO ARRAY`, `DELETE FROM ARRAY`, `DROP ARRAY`, `ARRAY_SLICE`, `ARRAY_AGG`, and `ARRAY_ELEMENTWISE`. |
| Constraints and views | `FOREIGN KEY`, `REFERENCES`, inline `CHECK` inside `CREATE COLLECTION`, and non-materialized `CREATE VIEW` are unsupported. | Enforce foreign keys in client code, add `CHECK` constraints with `ALTER COLLECTION ... ADD CONSTRAINT ... CHECK (NEW....)`, and use `CREATE MATERIALIZED VIEW` or CTEs for views. |
| Indexes | `CREATE INDEX` rejects multi-column, expression, and `WHERE` partial indexes. KV indexes reject `UNIQUE`, `COLLATE NOCASE`, partial predicates, and nested paths. | Create single-column indexes, or use a strict Document collection for unique or nested indexes. |
| Schema and catalog DDL | Strict `ALTER COLUMN ... TYPE` rejects row-rewriting or narrowing changes. `DROP COLLECTION ... CASCADE`, `CREATE SEQUENCE ... GAP_FREE`, `ALTER DATABASE ... SET DEFAULT`, and `ALTER CHANGE STREAM` pause or resume return `0A000`. | Create a new collection for type changes, remove dependents individually, use `ALTER USER ... SET DEFAULT DATABASE`, and recreate streams to change state. |
| Materialized sums | Propagation stops after one hop (`A -> B`). Chaining a target as another source fails (`0A000`). | Compute multi-hop totals in application code or a streaming materialized view. |
| Query clauses | `FETCH ... WITH TIES`, `FETCH ... PERCENT`, and `LIMIT` combined with `FETCH` fail. Correlated subqueries reject `GROUP BY ALL`, `DISTINCT ON`, window functions, and `FETCH`. `LATERAL` subqueries reject inner `OFFSET` and outer references inside `RIGHT` or `FULL` join items. | Use `LIMIT` without `FETCH`, list grouping columns explicitly, and place `RIGHT` or `FULL` joins before `LATERAL` items. |
| `EXPLAIN ANALYZE` | pgwire removes `ANALYZE` and returns the plan without running the query or reporting timings. Native and HTTP lack execution-timing `EXPLAIN ANALYZE`. | Run `EXPLAIN` to inspect the query plan, and measure latency client-side or from metrics. |

See [Query Language](query-language.md) and [Array](array.md).

## PostgreSQL Wire Protocol and `psql`

- **`psql` `\dt` fails.** `\dt` calls `pg_catalog.pg_get_userbyid` and `pg_catalog.pg_table_is_visible`, which return unknown-function errors (`42883`). Query `pg_catalog` or `information_schema` tables directly, or run `SHOW COLLECTIONS`.
- **Stubbed `pg_catalog` relations.** `pg_catalog.pg_range` returns 0 rows. `pg_catalog.pg_database` returns one static `nodedb` row instead of all databases. `col_description()` returns `NULL` because column comments are not stored. Run `SHOW DATABASES` to list every database.
- **Binary fallback.** Binary `Bind` results return binary cells for `int2`, `int4`, `int8`, `float4`, `float8`, and `bool`. They also return binary cells for `timestamp`, `timestamptz`, `text`, and `varchar`. `bytea`, `numeric`, `uuid`, `json`, `jsonb`, `float4[]`, and `float8[]` downgrade to text format (`0` in `RowDescription`). Check `RowDescription` format codes per column in client drivers.

See [Protocols](protocols.md).

## Protocols and Deployment

- **Stateless HTTP API.** `/v1/query` and `/v1/query/stream` reject `BEGIN`, `SAVEPOINT`, and `COMMIT` transaction blocks. Use pgwire or the native protocol for multi-statement transactions.
- **Streaming NDJSON errors.** `/v1/query/stream` sends HTTP `200` once headers flush. Mid-stream errors appear as a trailing `{"error": "..."}` JSON line. Check each streamed line for an `error` key.
- **Loopback-only Sync listener.** Port `9090` speaks plaintext `ws://` and refuses non-loopback bind addresses at startup. Place a TLS-terminating proxy before port `9090` for remote NodeDB-Lite clients.
- **Linux kernel and WASM.** Origin requires Linux kernel `>= 5.1` for `io_uring`. Run Origin in Docker or a Linux VM on macOS or Windows. WebAssembly targets support `nodedb-lite-wasm` only, which is single-threaded and in-memory without NVMe or cluster roles. Persist browser state in `IndexedDB` or sync to Origin.

See [Getting Started](getting-started.md) and [WASM](wasm.md).

## Runtime, Cluster, and Operations

- **Core fail-stop.** Three panics in a row within 60 seconds pause a core for 30 seconds before recovery. A storage error, an uncaught panic, or a thread exit stops that core permanently. The node does not respawn the thread. `/healthz` returns `503` with `reason` `"data_plane_core_fail_stopped"`, and `nodedb_data_plane_core_fail_stopped` increments. Monitor `/healthz`, route traffic to healthy replicas, and restart the node to replay the WAL.
- **Storage quota lag.** `max_storage_bytes` enforces soft limits from periodic cluster totals. Writes pass until the first complete report arrives, and bursts can overshoot during the sample window.
- **Write-batch coalescing.** Coalesced single-row writes isolate oversized-row errors. Any other apply error aborts sibling writes in that batch so clients retry them individually.
- **Missing remote metrics.** Peer RPC for CPU, byte, and QPS load metrics is unimplemented. The rebalancer sees zero peer load. Set explicit placement config or rebalance manually.
- **Offline `MOVE TENANT`.** `MOVE TENANT` revokes active tenant sessions and blocks writes during snapshot and cutover. Run tenant moves during a maintenance window.
- **Database mirrors.** Mirrors stay read-only until promoted (`ALTER DATABASE ... PROMOTE`) and cannot be cloned before promotion. Mirrors lag by at least `cut_interval_ms` and fail if pinned source logs exceed `max_pinned_bytes_per_group`. Read current state from the source, or promote the mirror before writing.
- **`COPY` and GeoTIFF bounds.** `COPY TO` writes NDJSON, JSON array, and CSV only, without GeoTIFF export. `COPY FROM` GeoTIFF loads reject unsupported compressions, sample types, ground control points, and non-affine transforms. Undefined CRS definitions also fail. Retile or convert unsupported rasters with GDAL before loading.

See [Databases](databases.md).

[Back to docs](README.md)
