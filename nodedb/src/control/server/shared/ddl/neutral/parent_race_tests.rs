// SPDX-License-Identifier: BUSL-1.1

//! A create of a dependent object against a drop of what it depends on. Both
//! statements pass their early checks before either commits, so the second to
//! commit must see the first.

use std::sync::Arc;

use crate::control::cluster::test_one_node::boot;

use super::create_race_tests::{race_pair, run};

struct Case {
    label: &'static str,
    setup: &'static str,
    drop: &'static str,
    create: &'static str,
    /// The SQLSTATE of the create that commits after the drop.
    create_refusal: &'static str,
    /// The SQLSTATE of the drop that commits after the create. `None` when
    /// the object goes with its collection.
    drop_refusal: Option<&'static str>,
}

const CASES: &[Case] = &[
    Case {
        label: "trigger",
        setup: "CREATE COLLECTION par_trg (id TEXT PRIMARY KEY, v INT)",
        drop: "DROP COLLECTION par_trg",
        create: "CREATE TRIGGER par_t BEFORE INSERT ON par_trg FOR EACH ROW BEGIN NEW.v := 0; END",
        create_refusal: "42P01",
        drop_refusal: Some("2BP01"),
    },
    Case {
        label: "rls policy",
        setup: "CREATE COLLECTION par_rls (id TEXT PRIMARY KEY, v INT)",
        drop: "DROP COLLECTION par_rls",
        create: "CREATE RLS POLICY par_p ON par_rls FOR READ USING (v > 0)",
        create_refusal: "42P01",
        drop_refusal: Some("2BP01"),
    },
    Case {
        label: "materialized view",
        setup: "CREATE COLLECTION par_mv_src (id TEXT PRIMARY KEY, v INT)",
        drop: "DROP COLLECTION par_mv_src",
        create: "CREATE MATERIALIZED VIEW par_mv ON par_mv_src AS SELECT id, v FROM par_mv_src",
        create_refusal: "42P01",
        drop_refusal: Some("2BP01"),
    },
    Case {
        label: "sparse index",
        setup: "CREATE COLLECTION par_sp (id TEXT PRIMARY KEY, terms TEXT)",
        drop: "DROP COLLECTION par_sp",
        create: "CREATE SPARSE INDEX par_spi ON par_sp(terms)",
        create_refusal: "42P01",
        drop_refusal: None,
    },
    Case {
        label: "sorted index",
        setup: "CREATE COLLECTION par_kv (id TEXT PRIMARY KEY, score INT) WITH (engine='kv')",
        drop: "DROP COLLECTION par_kv",
        create: "CREATE SORTED INDEX par_ki ON par_kv (score DESC) KEY id",
        create_refusal: "42P01",
        drop_refusal: None,
    },
    Case {
        label: "type",
        setup: "CREATE TYPE par_type AS ENUM ('a', 'b')",
        drop: "DROP TYPE par_type",
        create: "CREATE COLLECTION par_typed (id TEXT PRIMARY KEY, p par_type)",
        create_refusal: "40001",
        drop_refusal: Some("2BP01"),
    },
];

fn refused_with(outcome: &Result<(), String>, sqlstate: &str) -> bool {
    outcome.as_ref().is_err_and(|e| e.starts_with(sqlstate))
}

/// Run `case` on a fresh cluster with the drop first or the create first.
async fn race(case: &Case, drop_first: bool) -> Result<(), String> {
    let cluster = boot().await;
    let state = Arc::clone(&cluster.state);
    run(&state, case.setup)
        .await
        .map_err(|e| format!("setup: {e}"))?;
    let (drop_, create) = (("ann", case.drop), ("ben", case.create));
    let (first, second) = if drop_first {
        race_pair(&state, drop_, create).await
    } else {
        race_pair(&state, create, drop_).await
    };
    drop(state);
    cluster.shutdown().await;
    let expected = if drop_first {
        Some(case.create_refusal)
    } else {
        case.drop_refusal
    };
    let second_ok = match expected {
        Some(sqlstate) => refused_with(&second, sqlstate),
        None => second.is_ok(),
    };
    if first.is_ok() && second_ok {
        Ok(())
    } else {
        Err(format!("first {first:?}, second {second:?}"))
    }
}

/// No create outlives its parent, and no drop leaves a dependent behind.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_second_of_a_racing_create_and_drop_sees_the_first() {
    let mut failed = Vec::new();
    for case in CASES {
        for drop_first in [true, false] {
            if let Err(why) = race(case, drop_first).await {
                failed.push(format!("{}, drop first {drop_first}: {why}", case.label));
            }
        }
    }
    assert!(failed.is_empty(), "racing pairs:\n{}", failed.join("\n"));
}
