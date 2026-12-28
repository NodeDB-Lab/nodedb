// SPDX-License-Identifier: BUSL-1.1

//! `GRANT DATABASE_OWNER | DATABASE_EDITOR | DATABASE_READER ON DATABASE` gives
//! the role in that database and in no other, and `REVOKE` takes it back.

use crate::harness::TestServer;

const TENANT: u64 = 7;

fn credential() -> String {
    format!("drg-{}-k9", std::process::id())
}

/// The SQLSTATE `sql` fails with, or `None` when it succeeds.
async fn refusal(client: &tokio_postgres::Client, sql: &str) -> Option<String> {
    let err = client.simple_query(sql).await.err()?;
    let state = err
        .as_db_error()
        .unwrap_or_else(|| panic!("`{sql}`: expected a DB error, got {err:?}"))
        .code()
        .code()
        .to_string();
    Some(state)
}

async fn setup(server: &TestServer, sql: &str) {
    if let Err(err) = server.exec(sql).await {
        panic!("test setup statement failed: {err}");
    }
}

async fn create_user(server: &TestServer, user: &str, role: &str) {
    let secret = credential();
    let sql = format!("CREATE USER {user} WITH PASSWORD '{secret}' ROLE {role} TENANT {TENANT}");
    setup(server, &sql).await;
}

/// Two databases with one collection each, in one tenant, and one user with no
/// permission of its own per name in `users`.
async fn start(users: &[&str]) -> TestServer {
    // The default mode checks no one who creates a collection. This mode asks
    // for the `Create` permission, so the roles differ.
    let server = TestServer::start_with_ddl_authorization("permission").await;
    let password = credential();
    for sql in [
        format!("CREATE TENANT drg ID {TENANT}"),
        "CREATE DATABASE drg_a".into(),
        "CREATE DATABASE drg_b".into(),
    ] {
        setup(&server, &sql).await;
    }
    create_user(&server, "drg_chief", "tenant_admin").await;
    for database in ["drg_a", "drg_b"] {
        setup(
            &server,
            &format!("GRANT ALL ON DATABASE {database} TO drg_chief"),
        )
        .await;
    }
    for user in users {
        create_user(&server, user, "monitor").await;
    }
    for database in ["drg_a", "drg_b"] {
        let (admin, _io) = server
            .connect_as_database("drg_chief", &password, database)
            .await
            .expect("admin connects");
        for sql in [
            "CREATE COLLECTION docs (id TEXT PRIMARY KEY, v TEXT) WITH (engine='document_strict')",
            "INSERT INTO docs (id, v) VALUES ('a', 'x')",
        ] {
            assert_eq!(refusal(&admin, sql).await, None, "{database}: `{sql}`");
        }
    }
    server
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn each_database_role_gives_its_own_access_in_one_database() {
    let users = ["drg_reader", "drg_editor", "drg_owner"];
    let server = start(&users).await;
    let password = credential();
    let write = "INSERT INTO docs (id, v) VALUES ('{u}', 'y')";
    let create = "CREATE COLLECTION {u}_made (id TEXT PRIMARY KEY)";
    let delegate = "GRANT CONNECT ON DATABASE drg_a TO drg_chief";

    for (user, role, allowed) in [
        ("drg_reader", "DATABASE_READER", &[] as &[&str]),
        ("drg_editor", "database_editor", &[write, create]),
        ("drg_owner", "DATABASE_OWNER", &[write, create, delegate]),
    ] {
        server
            .exec(&format!("GRANT {role} ON DATABASE drg_a TO {user}"))
            .await
            .unwrap_or_else(|e| panic!("GRANT {role}: {e:?}"));
        let (client, _io) = server
            .connect_as_database(user, &password, "drg_a")
            .await
            .expect("user connects");
        assert_eq!(
            refusal(&client, "SELECT id FROM docs").await,
            None,
            "{user}"
        );
        for sql in [write, create, delegate] {
            let want = (!allowed.contains(&sql)).then(|| "42501".to_string());
            let sql = sql.replace("{u}", user);
            assert_eq!(refusal(&client, &sql).await, want, "{user}: `{sql}`");
        }

        // The role says nothing about another database.
        if let Ok((other, _io)) = server.connect_as_database(user, &password, "drg_b").await {
            assert_eq!(
                refusal(&other, "SELECT id FROM docs").await.as_deref(),
                Some("42501"),
                "{user} in drg_b"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn revoking_a_database_role_closes_the_database_to_an_open_session() {
    let server = start(&["drg_user"]).await;
    let read = "SELECT id FROM docs";
    server
        .exec("GRANT DATABASE_READER ON DATABASE drg_a TO drg_user")
        .await
        .expect("grant");
    let (client, _io) = server
        .connect_as_database("drg_user", &credential(), "drg_a")
        .await
        .expect("user connects");
    assert_eq!(refusal(&client, read).await, None);

    server
        .exec("REVOKE DATABASE_READER ON DATABASE drg_a FROM drg_user")
        .await
        .expect("revoke");
    assert_eq!(refusal(&client, read).await.as_deref(), Some("42501"));

    // A role the user does not hold is refused by name.
    assert_eq!(
        refusal(
            &server.client,
            "REVOKE DATABASE_READER ON DATABASE drg_a FROM drg_user"
        )
        .await
        .as_deref(),
        Some("42704")
    );
}

/// A tenant admin that does not own the database cannot hand out its roles,
/// and an owner of one database cannot hand out those of another.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn only_an_owner_of_the_database_grants_its_roles() {
    let server = start(&["drg_owner", "drg_user"]).await;
    let password = credential();
    server
        .exec("GRANT DATABASE_OWNER ON DATABASE drg_a TO drg_owner")
        .await
        .expect("grant owner");
    for (caller, database, want) in [
        ("drg_chief", "drg_a", Some("42501")),
        ("drg_owner", "drg_b", Some("42501")),
        ("drg_owner", "drg_a", None),
    ] {
        let (client, _io) = server
            .connect_as_database(caller, &password, "drg_a")
            .await
            .expect("caller connects");
        for role in ["DATABASE_OWNER", "DATABASE_EDITOR", "DATABASE_READER"] {
            let sql = format!("GRANT {role} ON DATABASE {database} TO drg_user");
            assert_eq!(
                refusal(&client, &sql).await.as_deref(),
                want,
                "{caller}: `{sql}`"
            );
        }
    }
}
