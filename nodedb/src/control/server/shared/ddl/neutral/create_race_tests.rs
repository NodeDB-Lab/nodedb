// SPDX-License-Identifier: BUSL-1.1

//! Two creates of one name that read the catalog before either commits.
//!
//! Each case holds the DDL preparation lock, starts the same `CREATE`
//! statement twice, and waits until both asked for the lock. Both statements
//! then ran their early name check against the same committed state. Exactly
//! one create must commit. The other must refuse with a duplicate-object
//! SQLSTATE and leave the first object as it was.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use crate::control::cluster::test_one_node::boot;
use crate::control::metadata_proposer::ddl_prepare::LOCK_REQUESTS;
use crate::control::metadata_proposer::lock_ddl_preparation_async;
use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::ddl;
use crate::control::server::shared::ddl::result::DdlError;
use crate::control::server::shared::session::DetachedTxnScope;
use crate::control::state::SharedState;
use crate::types::{DatabaseId, TenantId};

/// The SQLSTATEs a refused duplicate create answers with.
pub(super) const DUPLICATE: [&str; 4] = ["42710", "42P07", "42P04", "42723"];

/// How long both statements get to reach the lock. A handler that takes a
/// lock of its own first lets one statement in at a time, and the other
/// arrives after the first commits.
const REQUEST_WAIT: Duration = Duration::from_secs(3);

pub(super) struct Case {
    pub(super) label: &'static str,
    /// Statements that create what the case depends on.
    pub(super) setup: &'static [&'static str],
    pub(super) sql: &'static str,
    /// The winner may refuse for a reason of the one-node harness, such as a
    /// rebuild that needs a data plane. The loser must still be a duplicate.
    pub(super) winner_may_refuse: bool,
}

const fn case(label: &'static str, setup: &'static [&'static str], sql: &'static str) -> Case {
    Case {
        label,
        setup,
        sql,
        winner_may_refuse: false,
    }
}

const ITEMS: &str = "CREATE COLLECTION race_src (id TEXT PRIMARY KEY, v INT)";

pub(super) const CASES: &[Case] = &[
    case("role", &[], "CREATE ROLE race_role"),
    case(
        "user",
        &[],
        "CREATE USER race_user PASSWORD 'Race-secret-99x'",
    ),
    case("service account", &[], "CREATE SERVICE ACCOUNT race_sa"),
    case("tenant", &[], "CREATE TENANT race_tenant ID 7"),
    case("database", &[], "CREATE DATABASE race_db"),
    case(
        "collection",
        &[],
        "CREATE COLLECTION race_coll (id TEXT PRIMARY KEY, v INT)",
    ),
    case(
        "timeseries",
        &[],
        "CREATE TIMESERIES race_ts (timestamp TIMESTAMP, value FLOAT)",
    ),
    case(
        "sequence",
        &[],
        "CREATE SEQUENCE race_seq START 1 INCREMENT 1",
    ),
    case(
        "function",
        &[],
        "CREATE FUNCTION race_fn(x INT) RETURNS INT AS SELECT x * 2",
    ),
    case(
        "procedure",
        &[],
        "CREATE PROCEDURE race_proc() AS BEGIN RETURN 1; END",
    ),
    case(
        "trigger",
        &[ITEMS],
        "CREATE TRIGGER race_trg BEFORE INSERT ON race_src FOR EACH ROW BEGIN NEW.v := 0; END",
    ),
    case(
        "schedule",
        &[],
        "CREATE SCHEDULE race_sched CRON '0 3 * * *' AS BEGIN RETURN 1; END",
    ),
    case(
        "topic",
        &[],
        "CREATE TOPIC race_topic WITH (RETENTION = '1 hour')",
    ),
    case(
        "change stream",
        &[ITEMS],
        "CREATE CHANGE STREAM race_cs ON race_src",
    ),
    case(
        "consumer group",
        &[ITEMS, "CREATE CHANGE STREAM race_cs ON race_src"],
        "CREATE CONSUMER GROUP race_cg ON race_cs",
    ),
    case(
        "materialized view",
        &[ITEMS],
        "CREATE MATERIALIZED VIEW race_mv ON race_src AS SELECT id, v FROM race_src",
    ),
    case("type", &[], "CREATE TYPE race_type AS ENUM ('a', 'b')"),
    case(
        "synonym group",
        &[],
        "CREATE SYNONYM GROUP race_syn AS ('red', 'crimson')",
    ),
    case(
        "rls policy",
        &[ITEMS],
        "CREATE RLS POLICY race_rls ON race_src FOR READ USING (v > 0)",
    ),
    case(
        "redaction policy",
        &[ITEMS],
        "CREATE REDACTION POLICY race_red ON race_src FOR ROLE superuser (id MASK '***')",
    ),
    case(
        "oidc provider",
        &["CREATE TENANT race_oidc_tenant ID 9"],
        "CREATE OIDC PROVIDER race_idp ISSUER 'https://race.example/' JWKS_URI 'https://race.example/jwks' AUDIENCE 'nodedb-api' TENANT 9",
    ),
    Case {
        winner_may_refuse: true,
        ..case(
            "search index",
            &["CREATE COLLECTION race_txt (id TEXT PRIMARY KEY, body TEXT)"],
            "CREATE SEARCH INDEX race_si ON race_txt (body)",
        )
    },
    case(
        "vector index",
        &["CREATE COLLECTION race_vec (id TEXT PRIMARY KEY, embedding VECTOR(4))"],
        "CREATE VECTOR INDEX race_vi ON race_vec (embedding) METRIC cosine DIM 4",
    ),
    case(
        "sparse index",
        &["CREATE COLLECTION race_sp (id TEXT PRIMARY KEY, terms TEXT)"],
        "CREATE SPARSE INDEX race_spi ON race_sp(terms)",
    ),
    case(
        "spatial index",
        &["CREATE COLLECTION race_geo (id TEXT PRIMARY KEY, loc GEOMETRY)"],
        "CREATE SPATIAL INDEX race_gi ON race_geo(loc)",
    ),
    case(
        "sorted index",
        &["CREATE COLLECTION race_kv (id TEXT PRIMARY KEY, score INT) WITH (engine='kv')"],
        "CREATE SORTED INDEX race_ki ON race_kv (score DESC) KEY id",
    ),
];

pub(super) fn superuser() -> AuthenticatedIdentity {
    superuser_named("race")
}

/// A superuser called `name`, for a race between two identities.
pub(super) fn superuser_named(name: &str) -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_internal_service(
        1,
        name,
        TenantId::new(1),
        Vec::new(),
        true,
        None,
        AuthenticatedIdentity::default_database_set(true),
    )
}

/// Run `sql` and report its outcome as `Ok` or the SQLSTATE of the refusal.
pub(super) async fn run(state: &SharedState, sql: &str) -> Result<(), String> {
    run_as(state, &superuser(), sql).await
}

/// [`run`] as `identity`.
pub(super) async fn run_as(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
) -> Result<(), String> {
    let scope = DetachedTxnScope::new();
    match ddl::dispatch(state, identity, sql, DatabaseId::DEFAULT, &scope.ctx()).await {
        None => Err("unrecognized".to_string()),
        Some(Ok(_)) => Ok(()),
        Some(Err(DdlError {
            sqlstate, message, ..
        })) => Err(format!("{sqlstate}: {message}")),
    }
}

/// Wait until `requests` reaches `want`, or until [`REQUEST_WAIT`] passes.
async fn wait_for_requests(requests: &AtomicUsize, want: usize) {
    let deadline = Instant::now() + REQUEST_WAIT;
    while requests.load(Ordering::SeqCst) < want && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Run two statements, each as the superuser it names, so that both read the
/// catalog before either commits, and return the two outcomes.
///
/// The preparation lock is held until both asked for it. `first` asks first,
/// and the lock is fair, so `first` commits first.
pub(super) async fn race_pair(
    state: &Arc<SharedState>,
    first: (&'static str, &'static str),
    second: (&'static str, &'static str),
) -> (Result<(), String>, Result<(), String>) {
    let statement = |(user, sql): (&'static str, &'static str)| {
        let state = Arc::clone(state);
        async move { run_as(&state, &superuser_named(user), sql).await }
    };
    race_tasks(state, statement(first), statement(second)).await
}

/// [`race_pair`] for two tasks that each propose once, such as a background
/// writer.
pub(super) async fn race_tasks<A, B>(
    state: &SharedState,
    first: A,
    second: B,
) -> (A::Output, B::Output)
where
    A: Future<Output: Send> + Send + 'static,
    B: Future<Output: Send> + Send + 'static,
{
    let requests = Arc::new(AtomicUsize::new(0));
    let guard = lock_ddl_preparation_async(state).await;
    let a = tokio::spawn(LOCK_REQUESTS.scope(Arc::clone(&requests), first));
    wait_for_requests(&requests, 1).await;
    let b = tokio::spawn(LOCK_REQUESTS.scope(Arc::clone(&requests), second));
    wait_for_requests(&requests, 2).await;
    drop(guard);
    (
        a.await.expect("first statement task"),
        b.await.expect("second statement task"),
    )
}

/// Run `case.sql` twice with both statements past their early name check
/// before either commits, and return the two outcomes.
async fn race_outcomes(case: &Case) -> Result<(Result<(), String>, Result<(), String>), String> {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    for statement in case.setup {
        run(&state, statement)
            .await
            .map_err(|e| format!("setup `{statement}` refused: {e}"))?;
    }
    let (a, b) = race_pair(&state, ("race", case.sql), ("race", case.sql)).await;
    cluster.shutdown().await;
    Ok((a, b))
}

async fn race(case: &Case) -> Result<(), String> {
    let (a, b) = race_outcomes(case).await?;
    let is_duplicate = |e: &str| DUPLICATE.iter().any(|code| e.starts_with(code));
    match (a, b) {
        (Ok(()), Err(e)) | (Err(e), Ok(())) if is_duplicate(&e) => Ok(()),
        (Err(w), Err(l)) | (Err(l), Err(w)) if case.winner_may_refuse && is_duplicate(&l) => {
            let _ = w;
            Ok(())
        }
        (Ok(()), Ok(())) => Err("both creates returned success, one was overwritten".to_string()),
        (a, b) => Err(format!("outcomes {a:?} and {b:?}")),
    }
}

/// Every create refuses the second of two creates that raced past the name
/// check. The test names each case that does not.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_of_two_racing_creates_refuses_with_a_duplicate_error() {
    let mut failed = Vec::new();
    for case in CASES {
        if let Err(why) = race(case).await {
            failed.push(format!("{}: {why}", case.label));
        }
    }
    assert!(failed.is_empty(), "racing creates:\n{}", failed.join("\n"));
}

/// Creates written with `IF NOT EXISTS`. The statement that loses the race
/// finds the name taken under the lock and skips.
const IF_NOT_EXISTS: &[Case] = &[
    case(
        "change stream",
        &[ITEMS],
        "CREATE CHANGE STREAM IF NOT EXISTS race_cs ON race_src",
    ),
    case(
        "consumer group",
        &[ITEMS, "CREATE CHANGE STREAM race_cs ON race_src"],
        "CREATE CONSUMER GROUP IF NOT EXISTS race_cg ON race_cs",
    ),
    case(
        "materialized view",
        &[ITEMS],
        "CREATE MATERIALIZED VIEW IF NOT EXISTS race_mv ON race_src AS SELECT id, v FROM race_src",
    ),
    case(
        "rls policy",
        &[ITEMS],
        "CREATE RLS POLICY IF NOT EXISTS race_rls ON race_src FOR READ USING (v > 0)",
    ),
    case(
        "sorted index",
        &["CREATE COLLECTION race_kv (id TEXT PRIMARY KEY, score INT) WITH (engine='kv')"],
        "CREATE SORTED INDEX IF NOT EXISTS race_ki ON race_kv (score DESC) KEY id",
    ),
];

/// Two racing creates with `IF NOT EXISTS` both succeed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_loser_of_two_racing_creates_with_if_not_exists_skips() {
    let mut failed = Vec::new();
    for case in IF_NOT_EXISTS {
        match race_outcomes(case).await {
            Ok((Ok(()), Ok(()))) => {}
            Ok((a, b)) => failed.push(format!("{}: outcomes {a:?} and {b:?}", case.label)),
            Err(why) => failed.push(format!("{}: {why}", case.label)),
        }
    }
    assert!(failed.is_empty(), "racing creates:\n{}", failed.join("\n"));
}
