// SPDX-License-Identifier: BUSL-1.1

//! `DROP COLUMN` and `RENAME COLUMN` answer SQLSTATE `2BP01` while a stored
//! rule names the column, and succeed once the rule is gone. Only a strict
//! document collection reaches the rule.

use crate::harness::TestServer;

const DEPENDENT_OBJECTS_STILL_EXIST: &str = "(SQLSTATE 2BP01)";

async fn run(server: &TestServer, statements: &[&str]) {
    for sql in statements {
        server
            .exec(sql)
            .await
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    }
}

async fn refused_statement(server: &TestServer, sql: &str, rule: &str) {
    let error = match server.exec(sql).await {
        Ok(()) => panic!("{sql}: must be refused while {rule} names the column"),
        Err(error) => error,
    };
    assert!(
        error.contains(DEPENDENT_OBJECTS_STILL_EXIST) && error.contains(rule),
        "{sql}: expected 2BP01 naming {rule}, got {error}"
    );
}

/// Both statements refuse, and each error names the rule.
async fn refused(server: &TestServer, collection: &str, column: &str, rule: &str) {
    for sql in [
        format!("ALTER COLLECTION {collection} RENAME COLUMN {column} TO {column}_renamed"),
        format!("ALTER COLLECTION {collection} DROP COLUMN {column}"),
    ] {
        refused_statement(server, &sql, rule).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn indexes_hold_their_columns() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION ix (id TEXT PRIMARY KEY, code TEXT, tag TEXT, status TEXT, \
             body TEXT, embedding VECTOR(3), loc GEOMETRY, free TEXT) \
             WITH (engine='document_strict')",
            "CREATE UNIQUE INDEX ix_code ON ix (code)",
            "CREATE INDEX ix_tag ON ix (tag) WHERE status = 'active'",
            "CREATE SEARCH INDEX ix_body ON ix FIELDS body ANALYZER 'standard'",
            "CREATE VECTOR INDEX ix_vec ON ix (embedding) METRIC cosine DIM 3",
            "CREATE SPATIAL INDEX ix_loc ON ix(loc)",
            "INSERT INTO ix (id, code) VALUES ('1', 'A')",
        ],
    )
    .await;

    refused(&server, "ix", "code", "ix_code").await;
    refused(&server, "ix", "tag", "ix_tag").await;
    refused(&server, "ix", "status", "ix_tag").await;
    refused(&server, "ix", "body", "ix_body").await;
    refused(&server, "ix", "embedding", "ix_vec").await;
    refused(&server, "ix", "loc", "ix_loc").await;
    server
        .expect_error("INSERT INTO ix (id, code) VALUES ('2', 'A')", "23505")
        .await;

    run(
        &server,
        &[
            "ALTER COLLECTION ix RENAME COLUMN free TO spare",
            "ALTER COLLECTION ix DROP COLUMN spare",
            "DROP INDEX ix_code",
            "ALTER COLLECTION ix RENAME COLUMN code TO sku",
            "ALTER COLLECTION ix DROP COLUMN sku",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn constraints_and_generated_columns_hold_their_columns() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION cn (id TEXT PRIMARY KEY, qty INT, status TEXT, amount INT, \
             base INT, twice INT GENERATED ALWAYS AS (base * 2)) \
             WITH (engine='document_strict')",
            "ALTER COLLECTION cn ADD CONSTRAINT chk_qty CHECK (NEW.qty > 0)",
            "ALTER COLLECTION cn ADD CONSTRAINT flow \
             ON COLUMN status TRANSITIONS ('draft' -> 'active')",
            "ALTER COLLECTION cn ADD TRANSITION CHECK monotonic (NEW.amount >= OLD.amount)",
        ],
    )
    .await;

    refused(&server, "cn", "qty", "chk_qty").await;
    refused(&server, "cn", "status", "flow").await;
    refused(&server, "cn", "amount", "monotonic").await;
    refused(&server, "cn", "base", "generated column 'twice'").await;

    run(
        &server,
        &[
            "DROP CONSTRAINT chk_qty ON cn",
            "ALTER COLLECTION cn DROP COLUMN qty",
            "ALTER COLLECTION cn DROP COLUMN twice",
            "ALTER COLLECTION cn DROP COLUMN base",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn stored_rules_hold_their_columns() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION sr (id TEXT PRIMARY KEY, owner TEXT, secret TEXT, username TEXT) \
             WITH (engine='document_strict')",
            "CREATE REDACTION POLICY sr_mask ON sr FOR ROLE readwrite (secret MASK '***')",
            "CREATE RLS POLICY sr_owner ON sr FOR READ USING (owner = $auth.username)",
        ],
    )
    .await;

    refused(&server, "sr", "secret", "sr_mask").await;
    refused(&server, "sr", "owner", "sr_owner").await;

    // `$auth.username` is a session field, so it holds no column.
    run(
        &server,
        &[
            "ALTER COLLECTION sr DROP COLUMN username",
            "DROP REDACTION POLICY ON sr FOR ROLE readwrite",
            "ALTER COLLECTION sr RENAME COLUMN secret TO hidden",
            "DROP RLS POLICY sr_owner ON sr",
            "ALTER COLLECTION sr DROP COLUMN owner",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn triggers_hold_the_columns_they_read() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION tg (id TEXT PRIMARY KEY, code TEXT, total INT, marker TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION tg_log",
            "CREATE COLLECTION tg_other (id TEXT PRIMARY KEY) WITH (engine='document_strict')",
            // `marker` here is a column of `tg_log`.
            "CREATE TRIGGER tg_row AFTER INSERT ON tg FOR EACH ROW \
             BEGIN INSERT INTO tg_log (id, marker) VALUES (NEW.code, 'x'); END;",
            "CREATE TRIGGER tg_far AFTER INSERT ON tg_other FOR EACH ROW \
             BEGIN UPDATE tg SET total = 1 WHERE id = NEW.id; END;",
        ],
    )
    .await;

    refused(&server, "tg", "code", "tg_row").await;
    refused(&server, "tg", "total", "tg_far").await;

    run(
        &server,
        &[
            "ALTER COLLECTION tg DROP COLUMN marker",
            "DROP TRIGGER tg_row ON tg",
            "ALTER COLLECTION tg RENAME COLUMN code TO sku",
            "DROP TRIGGER tg_far ON tg_other",
            "ALTER COLLECTION tg DROP COLUMN total",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn views_and_streams_hold_the_columns_they_read() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION vw (id TEXT PRIMARY KEY, amount INT, code TEXT, status TEXT, \
             free TEXT) WITH (engine='document_strict')",
            "CREATE MATERIALIZED VIEW vw_sel ON vw AS SELECT id, amount FROM vw",
            "CREATE CHANGE STREAM vw_keyed ON vw WITH (COMPACTION = 'key', KEY = 'code')",
            "CREATE MATERIALIZED VIEW vw_live STREAMING AS \
             SELECT status, count(*) AS n FROM vw_keyed GROUP BY status",
        ],
    )
    .await;

    refused(&server, "vw", "amount", "vw_sel").await;
    refused(&server, "vw", "code", "vw_keyed").await;
    refused(&server, "vw", "status", "vw_live").await;

    run(
        &server,
        &[
            "ALTER COLLECTION vw DROP COLUMN free",
            "DROP MATERIALIZED VIEW vw_sel",
            "ALTER COLLECTION vw RENAME COLUMN amount TO total",
            "DROP MATERIALIZED VIEW vw_live",
            "ALTER COLLECTION vw DROP COLUMN status",
            "DROP CHANGE STREAM vw_keyed",
            "ALTER COLLECTION vw DROP COLUMN code",
            "CREATE MATERIALIZED VIEW vw_all ON vw AS SELECT * FROM vw",
        ],
    )
    .await;
    refused(&server, "vw", "total", "vw_all").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn materialized_sums_and_period_locks_hold_their_columns() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION ms_acct (id TEXT PRIMARY KEY, label TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION ms_post (id TEXT PRIMARY KEY, acct TEXT, amount DECIMAL, \
             fiscal_period TEXT, memo TEXT) WITH (engine='document_strict')",
            "CREATE COLLECTION ms_period (period_key TEXT PRIMARY KEY, status TEXT) \
             WITH (engine='document_strict')",
            "ALTER COLLECTION ms_acct ADD COLUMN balance DECIMAL DEFAULT 0 \
             MATERIALIZED_SUM SOURCE ms_post \
             ON ms_post.acct = ms_acct.id VALUE ms_post.amount",
            "ALTER COLLECTION ms_post ADD PERIOD LOCK ON fiscal_period \
             REFERENCES ms_period(period_key) STATUS status \
             ALLOW WRITE WHEN status IN ('OPEN')",
        ],
    )
    .await;

    let sum = "materialized sum 'ms_acct.balance'";
    refused(&server, "ms_post", "amount", sum).await;
    refused(&server, "ms_post", "acct", sum).await;
    refused(&server, "ms_acct", "balance", sum).await;
    refused(&server, "ms_post", "fiscal_period", "period lock").await;
    refused(&server, "ms_period", "status", "period lock on 'ms_post'").await;

    run(
        &server,
        &[
            "ALTER COLLECTION ms_post DROP COLUMN memo",
            "ALTER COLLECTION ms_acct DROP COLUMN label",
            "ALTER COLLECTION ms_post DROP PERIOD LOCK",
            "ALTER COLLECTION ms_post DROP COLUMN fiscal_period",
            "ALTER COLLECTION ms_period DROP COLUMN status",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permission_tree_holds_the_columns_it_reads() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION pt_res (id TEXT PRIMARY KEY, folder TEXT, parent_id TEXT, \
             title TEXT) WITH (engine='document_strict')",
            "CREATE COLLECTION pt_acl (id TEXT PRIMARY KEY, resource_id TEXT, grantee TEXT, \
             level TEXT, note TEXT) WITH (engine='document_strict')",
            "ALTER COLLECTION pt_res SET PERMISSION_TREE = '{\
             \"resource_column\":\"folder\",\
             \"graph_index\":\"pt_res_tree\",\
             \"permission_table\":\"pt_acl\"}'",
        ],
    )
    .await;

    refused(&server, "pt_res", "folder", "permission tree").await;
    refused(&server, "pt_res", "parent_id", "permission tree").await;
    for column in ["resource_id", "grantee", "level"] {
        refused(&server, "pt_acl", column, "permission tree").await;
    }

    run(
        &server,
        &[
            "ALTER COLLECTION pt_res DROP COLUMN title",
            "ALTER COLLECTION pt_acl DROP COLUMN note",
            "ALTER COLLECTION pt_res DROP PERMISSION_TREE",
            "ALTER COLLECTION pt_res RENAME COLUMN folder TO bucket",
            "ALTER COLLECTION pt_acl DROP COLUMN grantee",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn field_definitions_and_events_hold_their_columns() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION fe (id TEXT PRIMARY KEY, score INT, code TEXT) \
             WITH (engine='document_strict')",
            "CREATE COLLECTION fe_log",
            "DEFINE FIELD score ON fe TYPE int",
            "DEFINE EVENT fe_ev ON fe WHEN INSERT \
             THEN UPDATE fe SET code = 'seen' WHERE id = $document_id",
        ],
    )
    .await;

    refused(&server, "fe", "score", "field definition 'score'").await;
    refused(&server, "fe", "code", "fe_ev").await;

    run(
        &server,
        &[
            "DEFINE FIELD score ON fe",
            "ALTER COLLECTION fe DROP COLUMN score",
            "REMOVE EVENT fe_ev ON fe",
            "ALTER COLLECTION fe DROP COLUMN code",
        ],
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_dropped_serial_column_takes_its_sequence() {
    let server = TestServer::start().await;
    run(
        &server,
        &["CREATE COLLECTION sq (id TEXT PRIMARY KEY, n SERIAL) \
           WITH (engine='document_strict')"],
    )
    .await;
    let listed = server.query_text("SHOW SEQUENCES").await.expect("list");
    assert!(listed.iter().any(|name| name == "sq_n_seq"), "{listed:?}");

    // A rename keeps the sequence, and the later drop still finds it.
    run(&server, &["ALTER COLLECTION sq RENAME COLUMN n TO m"]).await;
    run(&server, &["ALTER COLLECTION sq DROP COLUMN m"]).await;
    let listed = server.query_text("SHOW SEQUENCES").await.expect("list");
    assert!(!listed.iter().any(|name| name == "sq_n_seq"), "{listed:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transaction_block_sees_its_own_rule_changes() {
    let server = TestServer::start().await;
    run(
        &server,
        &[
            "CREATE COLLECTION tx (id TEXT PRIMARY KEY, secret TEXT, owner TEXT) \
             WITH (engine='document_strict')",
            "CREATE RLS POLICY tx_owner ON tx FOR READ USING (owner = $auth.username)",
            "BEGIN",
            "CREATE REDACTION POLICY tx_mask ON tx FOR ROLE readwrite (secret MASK '***')",
        ],
    )
    .await;
    refused_statement(&server, "ALTER COLLECTION tx DROP COLUMN secret", "tx_mask").await;
    run(
        &server,
        &[
            "ROLLBACK",
            "BEGIN",
            "DROP RLS POLICY tx_owner ON tx",
            "ALTER COLLECTION tx DROP COLUMN owner",
            "COMMIT",
        ],
    )
    .await;
}
