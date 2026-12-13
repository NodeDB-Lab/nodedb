// SPDX-License-Identifier: Apache-2.0

//! `NodeDbRemote` struct definition and connection/raw-query helpers.

use std::sync::Arc;

use tokio::sync::Mutex;
use tokio_postgres::Client;
use tokio_postgres::config::SslMode;

use nodedb_types::error::{NodeDbError, NodeDbResult};
use nodedb_types::value::Value;

use super::super::tls::RustlsMakeTlsConnect;
use crate::remote_parse::pg_value_to_value;
use crate::tls::TlsConfig;

/// Remote NodeDB client. Connects to an Origin instance over pgwire and
/// translates `NodeDb` trait calls into SQL/DSL queries.
pub struct NodeDbRemote {
    pub(super) client: Arc<Mutex<Client>>,
}

/// Extract a useful detail string from a `tokio_postgres::Error`.
///
/// Without this, `Display` returns the literal `"db error"` and the
/// SQLSTATE + server message are dropped — every failure surfaces as the
/// same opaque string and is impossible to diagnose without a debug
/// rebuild. Mirrors the harness's `pg_error_detail` so client and test
/// reports look identical.
pub(super) fn pg_error_detail(e: &tokio_postgres::Error) -> String {
    if let Some(db_err) = e.as_db_error() {
        format!(
            "{}: {} (SQLSTATE {})",
            db_err.severity(),
            db_err.message(),
            db_err.code().code()
        )
    } else {
        format!("{e}")
    }
}

/// Whether `sql` is a statement the server plans and describes at Parse: a
/// `SELECT`, `WITH`, `VALUES` or `TABLE` query, or an `INSERT`, `UPDATE` or
/// `DELETE` with a `RETURNING` clause. Leading parentheses and whitespace are
/// skipped. Any other statement may be one Parse does not plan, so it stays
/// on the simple-query protocol.
pub(super) fn is_row_query(sql: &str) -> bool {
    let body = sql.trim_start_matches(|c: char| c.is_whitespace() || c == '(');
    let first = body
        .split(|c: char| c.is_whitespace() || c == '(')
        .next()
        .unwrap_or("")
        .to_ascii_uppercase();
    match first.as_str() {
        "SELECT" | "WITH" | "VALUES" | "TABLE" => true,
        "INSERT" | "UPDATE" | "DELETE" => body
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .any(|word| word.eq_ignore_ascii_case("RETURNING")),
        _ => false,
    }
}

/// Each row's cells, decoded by their column types.
fn typed_rows(rows: &[tokio_postgres::Row]) -> NodeDbResult<Vec<Vec<Value>>> {
    rows.iter()
        .map(|row| {
            row.columns()
                .iter()
                .enumerate()
                .map(|(idx, column)| pg_value_to_value(row, idx, column))
                .collect()
        })
        .collect()
}

impl NodeDbRemote {
    /// Connect to a NodeDB Origin instance.
    ///
    /// Uses `RustlsMakeTlsConnect` with [`TlsConfig::default()`], preserving
    /// `sslmode=disable` and `sslmode=prefer` compatibility.
    ///
    /// `config` is a standard PostgreSQL connection string:
    /// `"host=localhost port=5432 user=app dbname=mydb"`
    pub async fn connect(config: &str) -> NodeDbResult<Self> {
        let tls = RustlsMakeTlsConnect::from_tls_config(&TlsConfig::default())?;
        let (client, connection) = tokio_postgres::connect(config, tls)
            .await
            .map_err(|e| NodeDbError::sync_connection_failed(e.to_string()))?;

        // Spawn the connection handler — it runs in the background.
        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!("pgwire connection error: {e}");
            }
        });

        Ok(Self {
            client: Arc::new(Mutex::new(client)),
        })
    }

    /// Connect to a NodeDB Origin instance with explicit TLS configuration.
    ///
    /// Rejects `sslmode=disable` and forces `SslMode::Require` so the
    /// connection never silently downgrades to cleartext.
    pub async fn connect_tls(config: &str, tls: &TlsConfig) -> NodeDbResult<Self> {
        let mut pg_config: tokio_postgres::Config = config
            .parse()
            .map_err(|e| NodeDbError::config(format!("invalid pgwire connection config: {e}")))?;

        if pg_config.get_ssl_mode() == SslMode::Disable {
            return Err(NodeDbError::config(
                "connect_tls cannot be used with sslmode=disable",
            ));
        }
        pg_config.ssl_mode(SslMode::Require);

        let tls_connect = RustlsMakeTlsConnect::from_tls_config(tls)?;
        let (client, connection) = pg_config
            .connect(tls_connect)
            .await
            .map_err(|e| NodeDbError::sync_connection_failed(e.to_string()))?;

        tokio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!("pgwire connection error: {e}");
            }
        });

        Ok(Self {
            client: Arc::new(Mutex::new(client)),
        })
    }

    /// Execute a raw SQL string and return rows as `Vec<Vec<Value>>`.
    pub(super) async fn query_raw(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> NodeDbResult<(Vec<String>, Vec<Vec<Value>>)> {
        let client = self.client.lock().await;
        let rows = client.query(sql, params).await.map_err(|e| {
            NodeDbError::storage(format!("pgwire query failed: {}", pg_error_detail(&e)))
        })?;

        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }

        let columns: Vec<String> = rows[0]
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();

        Ok((columns, typed_rows(&rows)?))
    }

    /// Prepare `sql` with the declared parameter `types`, run it with
    /// `params`, and return its rows typed by column.
    pub(super) async fn query_typed_params(
        &self,
        sql: &str,
        types: &[tokio_postgres::types::Type],
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> NodeDbResult<(Vec<String>, Vec<Vec<Value>>)> {
        let client = self.client.lock().await;
        let statement = client.prepare_typed(sql, types).await.map_err(|e| {
            NodeDbError::storage(format!("pgwire prepare failed: {}", pg_error_detail(&e)))
        })?;
        let rows = client.query(&statement, params).await.map_err(|e| {
            NodeDbError::storage(format!("pgwire query failed: {}", pg_error_detail(&e)))
        })?;
        if rows.is_empty() {
            return Ok((Vec::new(), Vec::new()));
        }
        let columns: Vec<String> = rows[0]
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        Ok((columns, typed_rows(&rows)?))
    }

    /// Run a parameterless statement, with each cell typed by its column
    /// type when the statement's result shape is known at Parse.
    ///
    /// The simple-query protocol carries no column types to the client:
    /// `tokio_postgres` keeps only the column names of its RowDescription, so
    /// every cell would arrive as text. A statement whose result columns the
    /// server describes at Parse (a planned `SELECT`, a `RETURNING` write)
    /// runs through the extended protocol instead, and each cell decodes by
    /// its RowDescription type: a `numeric` column is a `Decimal`, a `uuid`
    /// a `Uuid`, a `timestamp` an instant.
    ///
    /// Only a row query ([`is_row_query`]) is prepared. Every other
    /// statement (DDL, a DSL statement, SET, transaction control) runs
    /// through the simple-query protocol, as does a row query the server
    /// describes no columns for. Parse executes nothing, so no statement
    /// runs twice. A row query Parse refuses fails with the server's error:
    /// it plans at Parse exactly as the simple query would plan it, so the
    /// error is the one the simple query reports.
    pub(super) async fn query_typed_or_simple(
        &self,
        sql: &str,
    ) -> NodeDbResult<(Vec<String>, Vec<Vec<Value>>)> {
        if !is_row_query(sql) {
            return self.simple_query_raw(sql).await;
        }
        let client = self.client.lock().await;
        let statement = client.prepare(sql).await.map_err(|e| {
            NodeDbError::storage(format!("pgwire prepare failed: {}", pg_error_detail(&e)))
        })?;
        if statement.columns().is_empty() {
            drop(client);
            return self.simple_query_raw(sql).await;
        }
        let rows = client.query(&statement, &[]).await.map_err(|e| {
            NodeDbError::storage(format!("pgwire query failed: {}", pg_error_detail(&e)))
        })?;
        let columns = statement
            .columns()
            .iter()
            .map(|c| c.name().to_string())
            .collect();
        Ok((columns, typed_rows(&rows)?))
    }

    /// Execute a statement that doesn't return rows (INSERT/UPDATE/DELETE).
    pub(super) async fn execute_raw(
        &self,
        sql: &str,
        params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    ) -> NodeDbResult<u64> {
        let client = self.client.lock().await;
        client.execute(sql, params).await.map_err(|e| {
            NodeDbError::storage(format!("pgwire execute failed: {}", pg_error_detail(&e)))
        })
    }

    /// Execute a parameterless statement via the simple-query protocol
    /// (single `Query` message — no `Parse`/`Bind`/`Describe` round-trip).
    ///
    /// Required for DDL statements that don't fit the extended-query
    /// row-description shape that `Client::query` expects.
    /// `simple_query` doesn't support bound parameters, so callers with
    /// non-empty params must continue to use `query_raw`.
    ///
    /// All values come back as strings from the simple-query protocol;
    /// we wrap them as `Value::String` and let downstream consumers
    /// coerce as needed.
    pub(super) async fn simple_query_raw(
        &self,
        sql: &str,
    ) -> NodeDbResult<(Vec<String>, Vec<Vec<Value>>)> {
        use tokio_postgres::SimpleQueryMessage;

        let client = self.client.lock().await;
        let messages = client.simple_query(sql).await.map_err(|e| {
            NodeDbError::storage(format!(
                "pgwire simple_query failed: {}",
                pg_error_detail(&e)
            ))
        })?;

        let mut columns: Vec<String> = Vec::new();
        let mut rows: Vec<Vec<Value>> = Vec::new();

        for msg in messages {
            match msg {
                SimpleQueryMessage::RowDescription(fields) => {
                    columns = fields.iter().map(|f| f.name().to_string()).collect();
                }
                SimpleQueryMessage::Row(row) => {
                    let mut vals = Vec::with_capacity(row.len());
                    for i in 0..row.len() {
                        match row.get(i) {
                            Some(s) => vals.push(Value::String(s.to_string())),
                            None => vals.push(Value::Null),
                        }
                    }
                    rows.push(vals);
                }
                SimpleQueryMessage::CommandComplete(_) => {
                    // DDL / DML completion — no rows.
                }
                _ => {}
            }
        }
        Ok((columns, rows))
    }

    /// Run a parameterless statement via the simple-query protocol and
    /// return the row count of its first command tag. A response with no
    /// command tag is an error, never a zero count.
    pub(super) async fn simple_command_count(&self, sql: &str) -> NodeDbResult<u64> {
        use tokio_postgres::SimpleQueryMessage;

        let client = self.client.lock().await;
        let messages = client.simple_query(sql).await.map_err(|e| {
            NodeDbError::storage(format!(
                "pgwire simple_query failed: {}",
                pg_error_detail(&e)
            ))
        })?;
        messages
            .into_iter()
            .find_map(|message| match message {
                SimpleQueryMessage::CommandComplete(count) => Some(count),
                _ => None,
            })
            .ok_or_else(|| NodeDbError::internal("the server answered with no command tag"))
    }
}

#[cfg(test)]
mod tests {
    use super::{NodeDbRemote, is_row_query};
    use crate::traits::NodeDb;

    /// A row query is prepared for typed cells. Any statement Parse might not
    /// plan stays on the simple-query protocol, as does a write without
    /// `RETURNING`.
    #[test]
    fn row_queries_are_prepared_and_other_statements_are_not() {
        for sql in [
            "SELECT 1.50::numeric",
            "  (select * from t)",
            "WITH x AS (SELECT 1) SELECT * FROM x",
            "VALUES (1)",
            "INSERT INTO t (a) VALUES (1) RETURNING a",
            "delete from t where a = 1 returning *",
        ] {
            assert!(is_row_query(sql), "{sql}");
        }
        for sql in [
            "CREATE COLLECTION t",
            "SET nodedb.x = 1",
            "BEGIN",
            "INSERT INTO t (a) VALUES (1)",
            "UPDATE t SET returning_flag = 1",
            "SHOW COLLECTIONS",
            "DESCRIBE t",
            "",
        ] {
            assert!(!is_row_query(sql), "{sql}");
        }
    }

    /// Compile-time check: `NodeDbRemote` implements `NodeDb`.
    #[test]
    fn remote_is_nodedb() {
        fn _accepts_dyn(_db: &dyn NodeDb) {}
        let _ = std::marker::PhantomData::<NodeDbRemote>;
    }

    trait AsyncRw: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send {}
    impl<T: tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin + Send> AsyncRw for T {}

    fn make_test_acceptor(sans: Vec<String>) -> (String, tokio_rustls::TlsAcceptor) {
        use std::sync::Arc;
        use tokio_rustls::rustls;
        use tokio_rustls::rustls::pki_types::{PrivateKeyDer, PrivatePkcs8KeyDer};

        let ck = rcgen::generate_simple_self_signed(sans).expect("generate cert");
        let key_der =
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(ck.signing_key.serialize_der()));
        let cfg = rustls::ServerConfig::builder_with_provider(Arc::new(
            rustls::crypto::aws_lc_rs::default_provider(),
        ))
        .with_safe_default_protocol_versions()
        .expect("versions")
        .with_no_client_auth()
        .with_single_cert(vec![ck.cert.der().clone()], key_der)
        .expect("server config");
        (
            ck.cert.pem(),
            tokio_rustls::TlsAcceptor::from(Arc::new(cfg)),
        )
    }

    async fn spawn_mock_pgwire_server(
        acceptor: Option<tokio_rustls::TlsAcceptor>,
    ) -> (u16, tokio::sync::oneshot::Receiver<Option<String>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let (sni_tx, sni_rx) = tokio::sync::oneshot::channel();

        tokio::spawn(async move {
            let Ok((mut tcp, _)) = listener.accept().await else {
                return;
            };
            // Read 8-byte pgwire SSLRequest: [len=8, code=80877103].
            let mut ssl_req = [0u8; 8];
            if tcp.read_exact(&mut ssl_req).await.is_err() {
                return;
            }
            assert_eq!(ssl_req, [0, 0, 0, 8, 0x04, 0xd2, 0x16, 0x2f]);

            let (mut stream, sni) = if let Some(acc) = acceptor {
                if tcp.write_all(b"S").await.is_err() || tcp.flush().await.is_err() {
                    return;
                }
                let Ok(tls) = acc.accept(tcp).await else {
                    return;
                };
                let sni = tls.get_ref().1.server_name().map(str::to_string);
                (Box::new(tls) as Box<dyn AsyncRw>, sni)
            } else {
                if tcp.write_all(b"N").await.is_err() || tcp.flush().await.is_err() {
                    return;
                }
                (Box::new(tcp) as Box<dyn AsyncRw>, None)
            };
            let _ = sni_tx.send(sni);

            // Read StartupMessage: 4-byte length prefix then remaining bytes.
            let mut len_buf = [0u8; 4];
            if stream.read_exact(&mut len_buf).await.is_err() {
                return;
            }
            let total_len = u32::from_be_bytes(len_buf) as usize;
            let mut rest = vec![0u8; total_len.saturating_sub(4)];
            if stream.read_exact(&mut rest).await.is_err() {
                return;
            }
            // Send AuthenticationOk ('R', 8, 0) + ReadyForQuery ('Z', 5, 'I').
            let mut ready = Vec::new();
            ready.push(b'R');
            ready.extend_from_slice(&8i32.to_be_bytes());
            ready.extend_from_slice(&0i32.to_be_bytes());
            ready.push(b'Z');
            ready.extend_from_slice(&5i32.to_be_bytes());
            ready.push(b'I');
            let _ = stream.write_all(&ready).await;
            let _ = stream.flush().await;
            // Keep connection open briefly for client to complete connect().
            let mut drain = [0u8; 16];
            let _ = stream.read(&mut drain).await;
        });

        (port, sni_rx)
    }

    #[tokio::test]
    async fn connect_tls_rejects_sslmode_disable() {
        let err = NodeDbRemote::connect_tls(
            "host=127.0.0.1 port=5432 sslmode=disable user=alice",
            &crate::TlsConfig::default(),
        )
        .await
        .map(|_| ())
        .expect_err("sslmode=disable must be rejected");
        assert!(err.message().contains("sslmode=disable"));
    }

    #[tokio::test]
    async fn connect_tls_handshake_and_sni_override() {
        use std::io::Write;

        let (pem, acceptor) = make_test_acceptor(vec!["db.internal.test".to_string()]);
        let mut ca_file = tempfile::NamedTempFile::new().expect("temp ca");
        ca_file.write_all(pem.as_bytes()).expect("write ca");

        let (port, sni_rx) = spawn_mock_pgwire_server(Some(acceptor)).await;
        let tls = crate::TlsConfig {
            enabled: true,
            ca_cert_path: Some(ca_file.path().to_path_buf()),
            server_name: Some("db.internal.test".to_string()),
            danger_accept_invalid_certs: false,
        };
        let conn_str = format!("host=127.0.0.1 port={port} user=alice");
        let _remote = NodeDbRemote::connect_tls(&conn_str, &tls)
            .await
            .expect("TLS handshake with SNI override must succeed");
        let observed_sni = sni_rx.await.expect("sni channel");
        assert_eq!(observed_sni.as_deref(), Some("db.internal.test"));
    }

    #[tokio::test]
    async fn connect_tls_refuses_downgrade_when_server_rejects_ssl() {
        let (port, _sni_rx) = spawn_mock_pgwire_server(None).await;
        // Even with sslmode=prefer in the conn string, connect_tls forces Require.
        let conn_str = format!("host=127.0.0.1 port={port} sslmode=prefer user=alice");
        let res = NodeDbRemote::connect_tls(&conn_str, &crate::TlsConfig::default()).await;
        assert!(res.is_err(), "connect_tls must not downgrade on 'N'");

        // Plain NodeDbRemote::connect remains backward-compatible with sslmode=prefer -> 'N'.
        let (port2, _sni_rx2) = spawn_mock_pgwire_server(None).await;
        let conn_str2 = format!("host=127.0.0.1 port={port2} sslmode=prefer user=alice");
        let ok = NodeDbRemote::connect(&conn_str2).await;
        assert!(ok.is_ok(), "connect with sslmode=prefer falls back cleanly");
    }
}
