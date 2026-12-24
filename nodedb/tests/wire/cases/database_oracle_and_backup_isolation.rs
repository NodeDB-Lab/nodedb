// SPDX-License-Identifier: BUSL-1.1

//! Wire regression tests covering:
//! 1. Database existence oracle closure (`42501` before `3D000`/`42P01`) across
//!    `DROP DATABASE`, `ALTER DATABASE`, `CLONE DATABASE`, `BACKUP DATABASE`,
//!    and `RESTORE DATABASE`.
//! 2. Per-database `db_<id>/` namespace isolation for non-superuser `BACKUP` /
//!    `RESTORE DATABASE`, while preserving unscoped superuser access.

use nodedb_test_support::jwks_fixture::{JwksFixture, now_secs};
use nodedb_test_support::native_harness::{do_handshake, send_request, send_sql};
use nodedb_types::protocol::opcodes::ResponseStatus;
use nodedb_types::protocol::text_fields::TextFields;
use nodedb_types::protocol::{AuthMethod, HelloFrame, NativeResponse, OpCode};

use crate::harness::TestServer;

const ISSUER: &str = "https://db-backup-isolation.example/";
const AUDIENCE: &str = "nodedb-backup-isolation";

fn random_pw() -> String {
    format!("pw-{}", uuid::Uuid::new_v4())
}

async fn pg_err(client: &tokio_postgres::Client, sql: &str) -> (String, String) {
    let err = client
        .simple_query(sql)
        .await
        .expect_err(&format!("expected error for `{sql}`"));
    let db_err = err
        .as_db_error()
        .unwrap_or_else(|| panic!("expected DB error for `{sql}`, got {err:?}"));
    (
        db_err.code().code().to_string(),
        db_err.message().to_string(),
    )
}

async fn assert_no_oracle_pair(
    client: &tokio_postgres::Client,
    sql_existing: &str,
    sql_missing: &str,
    existing_name: &str,
    missing_name: &str,
) {
    let (code_a, msg_a) = pg_err(client, sql_existing).await;
    let (code_b, msg_b) = pg_err(client, sql_missing).await;
    assert_eq!(code_a, "42501", "{sql_existing}: {msg_a}");
    assert_eq!(code_b, "42501", "{sql_missing}: {msg_b}");
    assert_eq!(
        msg_a.replace(existing_name, "<DB>"),
        msg_b.replace(missing_name, "<DB>"),
        "existence oracle mismatch between `{sql_existing}` and `{sql_missing}`"
    );
}

async fn oidc_native_session(server: &TestServer, token: &str) -> tokio::net::TcpStream {
    let addr = std::net::SocketAddr::new(std::net::Ipv4Addr::LOCALHOST.into(), server.native_port);
    let (mut stream, _ack) = do_handshake(addr, &HelloFrame::current())
        .await
        .expect("native handshake");
    let auth: NativeResponse = send_request(
        &mut stream,
        1,
        OpCode::Auth,
        TextFields {
            auth: Some(AuthMethod::OidcBearer {
                token: token.to_string(),
                provider: None,
            }),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        auth.status,
        ResponseStatus::Ok,
        "OIDC native auth: {auth:?}"
    );
    stream
}

async fn native_sql(
    stream: &mut tokio::net::TcpStream,
    seq: &mut u64,
    sql: &str,
) -> NativeResponse {
    *seq += 1;
    send_sql(stream, *seq, sql).await
}

async fn database_id_of(server: &TestServer, db_name: &str) -> u64 {
    let rows = server
        .query_named_rows(&format!("SHOW DATABASE LINEAGE FOR {db_name}"))
        .await
        .unwrap_or_else(|e| panic!("SHOW DATABASE LINEAGE FOR {db_name}: {e}"));
    rows.first()
        .and_then(|row| row.get("database_id"))
        .and_then(|s| s.parse::<u64>().ok())
        .unwrap_or_else(|| panic!("missing database_id for {db_name}: {rows:?}"))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn database_ddl_closes_existence_oracle_over_pgwire() {
    let server = TestServer::start_password().await;
    server.exec("CREATE DATABASE ora_real").await.unwrap();

    let ca_pw = random_pw();
    let rw_pw = random_pw();
    server.create_user("ora_ca", &ca_pw, "cluster_admin").await;
    server.create_user("ora_rw", &rw_pw, "readwrite").await;

    let (ca_client, ca_h) = server.connect_as("ora_ca", &ca_pw).await.unwrap();
    let (rw_client, rw_h) = server.connect_as("ora_rw", &rw_pw).await.unwrap();

    // ClusterAdmin lacks permission for DROP, RENAME, PROMOTE, MIRROR, CLONE, BACKUP, RESTORE.
    let ca_pairs = [
        ("DROP DATABASE ora_real", "DROP DATABASE ora_missing"),
        (
            "DROP DATABASE IF EXISTS ora_real",
            "DROP DATABASE IF EXISTS ora_missing",
        ),
        (
            "DROP DATABASE ora_real CASCADE",
            "DROP DATABASE ora_missing CASCADE",
        ),
        (
            "ALTER DATABASE ora_real RENAME TO ora_new",
            "ALTER DATABASE ora_missing RENAME TO ora_new",
        ),
        (
            "ALTER DATABASE ora_real PROMOTE",
            "ALTER DATABASE ora_missing PROMOTE",
        ),
        (
            "ALTER DATABASE ora_real MIRROR RESUME",
            "ALTER DATABASE ora_missing MIRROR RESUME",
        ),
        (
            "ALTER DATABASE ora_real MIRROR REBOOTSTRAP",
            "ALTER DATABASE ora_missing MIRROR REBOOTSTRAP",
        ),
        (
            "CLONE DATABASE ora_clone FROM ora_real",
            "CLONE DATABASE ora_clone FROM ora_missing",
        ),
        (
            "BACKUP DATABASE ora_real TO 's3://bucket/obj.ndbb'",
            "BACKUP DATABASE ora_missing TO 's3://bucket/obj.ndbb'",
        ),
        (
            "RESTORE DATABASE ora_real FROM 's3://bucket/obj.ndbb'",
            "RESTORE DATABASE ora_missing FROM 's3://bucket/obj.ndbb'",
        ),
    ];
    for (existing, missing) in ca_pairs {
        assert_no_oracle_pair(&ca_client, existing, missing, "ora_real", "ora_missing").await;
    }

    // ReadWrite lacks permission for EVERY form, including CLUSTER_ADMIN-level ALTERs.
    let rw_extra_pairs = [
        (
            "ALTER DATABASE ora_real SET QUOTA (max_memory_bytes = 1048576)",
            "ALTER DATABASE ora_missing SET QUOTA (max_memory_bytes = 1048576)",
        ),
        (
            "ALTER DATABASE ora_real SET DEFAULT",
            "ALTER DATABASE ora_missing SET DEFAULT",
        ),
        (
            "ALTER DATABASE ora_real SET AUDIT_DML = 'writes'",
            "ALTER DATABASE ora_missing SET AUDIT_DML = 'writes'",
        ),
        (
            "ALTER DATABASE ora_real SET IDLE_TIMEOUT = 60",
            "ALTER DATABASE ora_missing SET IDLE_TIMEOUT = 60",
        ),
        (
            "ALTER DATABASE ora_real SET IDLE_TIMEOUT 60",
            "ALTER DATABASE ora_missing SET IDLE_TIMEOUT 60",
        ),
        (
            "ALTER DATABASE ora_real MATERIALIZE",
            "ALTER DATABASE ora_missing MATERIALIZE",
        ),
    ];
    for (existing, missing) in ca_pairs.iter().chain(rw_extra_pairs.iter()) {
        assert_no_oracle_pair(&rw_client, existing, missing, "ora_real", "ora_missing").await;
    }

    // `DROP DATABASE default` must also refuse with 42501 rather than 0A000 for non-superusers.
    assert_no_oracle_pair(
        &ca_client,
        "DROP DATABASE default",
        "DROP DATABASE ora_missing",
        "default",
        "ora_missing",
    )
    .await;

    // Authorized superuser still observes 3D000 / 42P01 on missing DBs.
    let (su_drop_code, _) = pg_err(&server.client, "DROP DATABASE ora_missing").await;
    assert_eq!(su_drop_code, "3D000");
    let (su_alter_code, _) = pg_err(
        &server.client,
        "ALTER DATABASE ora_missing SET IDLE_TIMEOUT = 60",
    )
    .await;
    assert_eq!(su_alter_code, "3D000");
    let (su_mat_code, _) = pg_err(&server.client, "ALTER DATABASE ora_missing MATERIALIZE").await;
    assert_eq!(su_mat_code, "3D000");
    let (su_clone_code, _) = pg_err(&server.client, "CLONE DATABASE ora_c FROM ora_missing").await;
    assert_eq!(su_clone_code, "42P01");
    let (su_backup_code, _) = pg_err(
        &server.client,
        "BACKUP DATABASE ora_missing TO 's3://bucket/obj.ndbb'",
    )
    .await;
    assert_eq!(su_backup_code, "3D000");

    drop(ca_client);
    drop(rw_client);
    ca_h.abort();
    rw_h.abort();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_superuser_backup_and_restore_isolated_under_database_namespace() {
    let fixture = JwksFixture::spawn().await;
    let server = TestServer::start().await;

    server.exec("CREATE DATABASE iso_alpha").await.unwrap();
    server.exec("CREATE DATABASE iso_beta").await.unwrap();
    let alpha_id = database_id_of(&server, "iso_alpha").await;
    let beta_id = database_id_of(&server, "iso_beta").await;

    server.exec("USE DATABASE iso_alpha").await.unwrap();
    server
        .exec("CREATE COLLECTION alpha_docs (id TEXT PRIMARY KEY, val TEXT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO alpha_docs (id, val) VALUES ('a1', 'alpha-one')")
        .await
        .unwrap();

    server.exec("USE DATABASE iso_beta").await.unwrap();
    server
        .exec("CREATE COLLECTION beta_docs (id TEXT PRIMARY KEY, val TEXT) WITH (engine='document_strict')")
        .await
        .unwrap();
    server
        .exec("INSERT INTO beta_docs (id, val) VALUES ('b1', 'beta-secret')")
        .await
        .unwrap();
    server.exec("USE DATABASE default").await.unwrap();

    // Superuser backups remain unscoped at the requested path.
    let su_uri = server.backup_uri("nightly/su_beta.ndbb");
    let beta_ns_uri = server.backup_uri(&format!("db_{beta_id}/beta.ndbb"));
    server
        .exec(&format!("BACKUP DATABASE iso_beta TO '{su_uri}'"))
        .await
        .unwrap();
    server
        .exec(&format!("BACKUP DATABASE iso_beta TO '{beta_ns_uri}'"))
        .await
        .unwrap();
    assert!(server.backup_root().join("nightly/su_beta.ndbb").is_file());

    // Provision an OIDC database owner in tenant 44 limited to `iso_alpha`.
    server.exec("CREATE TENANT iso_t ID 44").await.unwrap();
    server
        .exec(&format!(
            "CREATE OIDC PROVIDER iso_owner_idp \
             ISSUER '{ISSUER}' \
             JWKS_URI '{}' \
             AUDIENCE '{AUDIENCE}' \
             TENANT 44 \
             CLAIM MAPPING WHEN sub = '*' SET DEFAULT_DATABASE = {alpha_id} \
             ADD DATABASES [{alpha_id}] \
             ADD ROLES ['database_owner:{alpha_id}', 'readwrite']",
            fixture.jwks_url()
        ))
        .await
        .unwrap();

    let now = now_secs();
    let token = fixture.mint(&serde_json::json!({
        "iss": ISSUER,
        "aud": AUDIENCE,
        "sub": "alpha-owner",
        "iat": now,
        "exp": now + 600,
    }));
    let mut stream = oidc_native_session(&server, &token).await;
    let mut seq = 1u64;

    // Seed tenant 44's collection inside `iso_alpha` before backup.
    let create_owner_docs = native_sql(
        &mut stream,
        &mut seq,
        "CREATE COLLECTION owner_docs (id TEXT PRIMARY KEY, val TEXT)",
    )
    .await;
    assert_eq!(
        create_owner_docs.status,
        ResponseStatus::Ok,
        "{create_owner_docs:?}"
    );
    let seed_owner = native_sql(
        &mut stream,
        &mut seq,
        "INSERT INTO owner_docs (id, val) VALUES ('o1', 'before-backup')",
    )
    .await;
    assert_eq!(seed_owner.status, ResponseStatus::Ok, "{seed_owner:?}");

    // Owner backup of `iso_alpha` writes into `<backup_root>/db_<alpha_id>/nightly/app.ndbb`,
    // never to the shared unscoped `<backup_root>/nightly/app.ndbb`.
    let app_uri = server.backup_uri("nightly/app.ndbb");
    let backup = native_sql(
        &mut stream,
        &mut seq,
        &format!("BACKUP DATABASE iso_alpha TO '{app_uri}'"),
    )
    .await;
    assert_eq!(backup.status, ResponseStatus::Ok, "{backup:?}");
    assert!(
        server
            .backup_root()
            .join(format!("db_{alpha_id}/nightly/app.ndbb"))
            .is_file()
    );
    assert!(!server.backup_root().join("nightly/app.ndbb").exists());

    // Delete `o1` in `iso_alpha` as `alpha_owner`, then restore from the scoped path.
    let delete_row = native_sql(
        &mut stream,
        &mut seq,
        "DELETE FROM owner_docs WHERE id = 'o1'",
    )
    .await;
    assert_eq!(delete_row.status, ResponseStatus::Ok, "{delete_row:?}");
    let before_restore = native_sql(
        &mut stream,
        &mut seq,
        "SELECT id FROM owner_docs ORDER BY id",
    )
    .await;
    assert!(before_restore.rows.as_deref().unwrap_or(&[]).is_empty());

    let restore = native_sql(
        &mut stream,
        &mut seq,
        &format!("RESTORE DATABASE iso_alpha FROM '{app_uri}' FORCE"),
    )
    .await;
    assert_eq!(restore.status, ResponseStatus::Ok, "{restore:?}");
    let after_restore = native_sql(
        &mut stream,
        &mut seq,
        "SELECT id FROM owner_docs ORDER BY id",
    )
    .await;
    assert_eq!(
        after_restore.status,
        ResponseStatus::Ok,
        "{after_restore:?}"
    );
    assert_eq!(
        after_restore.rows.as_ref().map(Vec::len),
        Some(1),
        "o1 must be restored from the scoped backup: {after_restore:?}"
    );

    // Naming `db_<beta_id>/beta.ndbb` while owning `iso_alpha` writes into
    // `db_<alpha_id>/db_<beta_id>/beta.ndbb` and leaves `iso_beta`'s backup intact.
    let cross_overwrite = native_sql(
        &mut stream,
        &mut seq,
        &format!("BACKUP DATABASE iso_alpha TO '{beta_ns_uri}'"),
    )
    .await;
    assert_eq!(
        cross_overwrite.status,
        ResponseStatus::Ok,
        "{cross_overwrite:?}"
    );
    assert!(
        server
            .backup_root()
            .join(format!("db_{alpha_id}/db_{beta_id}/beta.ndbb"))
            .is_file()
    );
    server
        .exec(&format!(
            "RESTORE DATABASE iso_beta FROM '{beta_ns_uri}' FORCE"
        ))
        .await
        .unwrap();

    // Owner of `iso_alpha` cannot read `iso_beta`'s backup or superuser's unscoped backup.
    for blocked_restore in [su_uri, beta_ns_uri] {
        let resp = native_sql(
            &mut stream,
            &mut seq,
            &format!("RESTORE DATABASE iso_alpha FROM '{blocked_restore}'"),
        )
        .await;
        assert_eq!(
            resp.status,
            ResponseStatus::Error,
            "cross-namespace restore must fail for {blocked_restore}"
        );
    }

    // Traversal, backslashes, and leading S3 slashes fail with SQLSTATE 22023.
    let root = server.backup_root().display().to_string();
    for bad_uri in [
        format!("file://{root}/../escape.ndbb"),
        format!("file://{root}/sub\\escape.ndbb"),
        "s3://bucket//leading.ndbb".to_string(),
    ] {
        let resp = native_sql(
            &mut stream,
            &mut seq,
            &format!("BACKUP DATABASE iso_alpha TO '{bad_uri}'"),
        )
        .await;
        assert_eq!(resp.status, ResponseStatus::Error, "{bad_uri}");
        assert_eq!(
            resp.error.as_ref().map(|e| e.code.as_str()),
            Some("22023"),
            "{resp:?}"
        );
    }

    // Non-owner calls against `iso_beta` vs nonexistent database produce identical 42501.
    let deny_exist = native_sql(
        &mut stream,
        &mut seq,
        "BACKUP DATABASE iso_beta TO 's3://b/k.ndbb'",
    )
    .await;
    let deny_missing = native_sql(
        &mut stream,
        &mut seq,
        "BACKUP DATABASE iso_ghost TO 's3://b/k.ndbb'",
    )
    .await;
    assert_eq!(
        deny_exist.error.as_ref().map(|e| e.code.as_str()),
        Some("42501")
    );
    assert_eq!(
        deny_missing.error.as_ref().map(|e| e.code.as_str()),
        Some("42501")
    );
    assert_eq!(
        deny_exist
            .error
            .unwrap()
            .message
            .replace("iso_beta", "<DB>"),
        deny_missing
            .error
            .unwrap()
            .message
            .replace("iso_ghost", "<DB>")
    );
}
