-- Real psql smoke test against a live NodeDB server over pgwire.
-- Executed via scripts/ci/run_psql_smoke.sh with `-v ON_ERROR_STOP=1`.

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
