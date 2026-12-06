-- Real psql smoke test against a live NodeDB server over pgwire.
-- Executed via scripts/ci/run_psql_smoke.sh with `-v ON_ERROR_STOP=1`.

-- Clean up any prior run so the script is idempotent on a persistent server.
DROP COLLECTION IF EXISTS smoke_items PURGE;
DROP COLLECTION IF EXISTS smoke_strict PURGE;
DROP COLLECTION IF EXISTS smoke_bt PURGE;
DROP COLLECTION IF EXISTS smoke_graph PURGE;
DROP ARRAY IF EXISTS smoke_grid;

-- 1. DDL
CREATE COLLECTION smoke_items (
    id TEXT PRIMARY KEY,
    label TEXT,
    qty INT
);

-- 2. DML: INSERT, SELECT, UPDATE ... RETURNING, DELETE ... RETURNING
INSERT INTO smoke_items (id, label, qty) VALUES ('a1', 'alpha', 10);
INSERT INTO smoke_items (id, label, qty) VALUES ('a2', 'beta', 20);

SELECT id, label, qty FROM smoke_items ORDER BY id;

UPDATE smoke_items SET qty = 15 WHERE id = 'a1' RETURNING id, qty;
DELETE FROM smoke_items WHERE id = 'a2' RETURNING id;

-- 3. Explicit transactions: COMMIT persists, ROLLBACK discards
BEGIN;
INSERT INTO smoke_items (id, label, qty) VALUES ('tx_commit', 'committed', 1);
COMMIT;

BEGIN;
INSERT INTO smoke_items (id, label, qty) VALUES ('tx_rollback', 'rolled_back', 2);
ROLLBACK;

SELECT id, label, qty FROM smoke_items ORDER BY id;

-- 4. pg_catalog and information_schema introspection
SELECT version();
SELECT current_schemas(true);

SELECT c.relname, n.nspname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relname = 'smoke_items';

SELECT c.relname, a.attname, t.typname
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid
JOIN pg_catalog.pg_type t ON t.oid = a.atttypid
WHERE c.relname = 'smoke_items';

SELECT table_name
FROM information_schema.tables
WHERE table_schema = 'public' AND table_name = 'smoke_items';

-- 5. DEFAULT, CHECK constraints, IN / ANY, and 3VL NULL semantics
CREATE COLLECTION smoke_strict (
    id TEXT PRIMARY KEY,
    status TEXT DEFAULT 'pending',
    qty INT NOT NULL DEFAULT 1
) WITH (engine='document_strict');

ALTER COLLECTION smoke_strict ADD CONSTRAINT smoke_qty_nonneg CHECK (NEW.qty >= 0);

INSERT INTO smoke_strict (id, status, qty) VALUES ('s1', DEFAULT, DEFAULT);
INSERT INTO smoke_strict (id, status, qty) VALUES ('s2', 'open', 10), ('s3', NULL, 20);
UPDATE smoke_strict SET status = DEFAULT, qty = 5 WHERE id = 's1' RETURNING id, status, qty;

SELECT id FROM smoke_strict WHERE id IN ('s1', 's2') ORDER BY id;
SELECT id FROM smoke_strict WHERE id = ANY(ARRAY['s1', 's3']) ORDER BY id;
SELECT id FROM smoke_strict WHERE NOT (status = NULL);
SELECT id FROM smoke_strict WHERE status IS NULL;

-- 6. Array engine
CREATE ARRAY smoke_grid
    DIMS (x INT64 [0..15], y INT64 [0..15])
    ATTRS (val FLOAT64)
    TILE_EXTENTS (8, 8);

INSERT INTO ARRAY smoke_grid
    COORDS (1, 2) VALUES (3.5),
    COORDS (4, 5) VALUES (7.5);

SELECT x, y, val
FROM ARRAY_SLICE('smoke_grid', '{x: [0, 15], y: [0, 15]}', ['val'])
ORDER BY x, y;

-- 7. Bitemporal collection + AS OF reads
CREATE COLLECTION smoke_bt (
    id TEXT PRIMARY KEY,
    state TEXT
) WITH (engine='document_strict', bitemporal=true);

INSERT INTO smoke_bt (id, state, _ts_valid_from, _ts_valid_until)
VALUES ('b1', 'v1', 1700000000000, 1800000000000);

SELECT id, state FROM smoke_bt AS OF SYSTEM TIME NOW() WHERE id = 'b1';
SELECT id, state FROM smoke_bt AS OF VALID TIME 1750000000000 WHERE id = 'b1';

-- 8. Directed multigraph parallel edges + WEIGHT + id(r)
CREATE COLLECTION smoke_graph;
INSERT INTO smoke_graph (id, name) VALUES ('n1', 'Alice'), ('n2', 'Bob');

GRAPH INSERT EDGE IN 'smoke_graph' FROM 'n1' TO 'n2' TYPE 'LINKS' ID 'e1' WEIGHT 2.5 PROPERTIES { tag: 'primary' };
GRAPH INSERT EDGE IN 'smoke_graph' FROM 'n1' TO 'n2' TYPE 'LINKS' ID 'e2' WEIGHT 1.0 PROPERTIES { tag: 'backup' };

MATCH (a)-[r:LINKS]->(b) IN 'smoke_graph'
RETURN id(r) AS edge_id, r.weight
ORDER BY id(r);
