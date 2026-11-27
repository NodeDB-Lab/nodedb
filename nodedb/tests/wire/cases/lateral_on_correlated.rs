// SPDX-License-Identifier: BUSL-1.1

//! A correlated subquery in the ON clause of a LEFT JOIN LATERAL.
//!
//! Covers a correlated scalar per merged row, its NULL for a key with no
//! row, the `count` empty-group value, the cardinality error per key a
//! merged row reads, and correlated IN and NOT IN with their NULL rules
//! within each group. Every expected value is the PostgreSQL result.

use super::lateral_on_subquery::{EVERY, TOP_2, exec_all, rows, seed, select, sqlstate, table};
use crate::harness::TestServer;

/// The seed of `lateral_on_subquery`, and `loc_marks (mk, user_id, v)`:
/// u1 has 30 and 11, u2 has NULL, and u3 has 20.
async fn seed_marks(srv: &TestServer) {
    seed(srv).await;
    exec_all(
        srv,
        &[
            "CREATE COLLECTION loc_marks (mk TEXT PRIMARY KEY, user_id TEXT, v INT) \
             WITH (engine='document_strict')",
            "INSERT INTO loc_marks (mk, user_id, v) VALUES ('m1', 'u1', 30)",
            "INSERT INTO loc_marks (mk, user_id, v) VALUES ('m2', 'u2', NULL)",
            "INSERT INTO loc_marks (mk, user_id, v) VALUES ('m3', 'u3', 20)",
            "INSERT INTO loc_marks (mk, user_id, v) VALUES ('m4', 'u1', 11)",
        ],
    )
    .await;
}

/// Each user's marks, every column.
const MARKS: &str = "LATERAL (SELECT m.mk, m.v FROM loc_marks m WHERE m.user_id = u.id) y";

/// `SELECT u.id, y.mk` over a LEFT JOIN of `MARKS` on `on`, in user and
/// mark order. A passing row shows its mark, a null-extended row shows none.
fn select_marks(on: &str) -> String {
    format!(
        "SELECT u.id, y.mk FROM los_users u LEFT JOIN {MARKS} ON {on} \
         ORDER BY u.id, y.mk"
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_scalar_compares_each_row_with_its_own_value() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // The largest orders are 30 for u1, 20 for u2 and 7 for u3.
    let below_own_max =
        "x.amount < (SELECT max(o.amount) FROM los_orders o WHERE o.cust_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, below_own_max);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "10"], ["u2", "5"], ["u3", ""]]),
        "{left}"
    );
    let hashed = select("LEFT JOIN", EVERY, below_own_max);
    assert_eq!(
        rows(&srv, &hashed).await,
        table(&[["u1", "10"], ["u2", "5"], ["u3", ""]]),
        "{hashed}"
    );
    let inner = select("JOIN", TOP_2, below_own_max);
    assert_eq!(
        rows(&srv, &inner).await,
        table(&[["u1", "10"], ["u2", "5"]]),
        "{inner}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_scalar_with_no_row_for_its_key_is_null() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // Below 10, u1 has no order, u2 has 5 and u3 has 7. A NULL value makes
    // the comparison unknown, so u1 is null-extended.
    let above_small_max = "x.amount > (SELECT max(o.amount) FROM los_orders o \
                           WHERE o.cust_id = u.id AND o.amount < 10)";
    let left = select("LEFT JOIN", TOP_2, above_small_max);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", ""], ["u2", "20"], ["u3", ""]]),
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_count_with_no_row_for_its_key_is_zero() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // u1 and u2 have one tag each. u3 has none, so its count is 0, never NULL.
    let tag_count = "(SELECT count(*) FROM los_tags g WHERE g.user_id = u.id)";
    let above = select("LEFT JOIN", TOP_2, &format!("x.amount > {tag_count}"));
    assert_eq!(
        rows(&srv, &above).await,
        table(&[
            ["u1", "10"],
            ["u1", "30"],
            ["u2", "5"],
            ["u2", "20"],
            ["u3", "7"]
        ]),
        "{above}"
    );
    let untagged = select("LEFT JOIN", TOP_2, &format!("{tag_count} = 0"));
    assert_eq!(
        rows(&srv, &untagged).await,
        table(&[["u1", ""], ["u2", ""], ["u3", "7"]]),
        "{untagged}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_scalar_of_several_rows_fails_only_for_a_key_a_row_reads() {
    let srv = TestServer::start().await;
    seed(&srv).await;

    // u1 has two orders, and its merged rows read them.
    let every_own = "x.amount < (SELECT o.amount FROM los_orders o WHERE o.cust_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, every_own);
    assert_eq!(sqlstate(&srv, &left).await, "21000", "{left}");

    // No user's name is a customer id, so no merged row reads u1's two
    // orders. Every value is NULL, and every outer row is null-extended.
    let by_name = "x.amount < (SELECT o.amount FROM los_orders o WHERE o.cust_id = u.name)";
    let left = select("LEFT JOIN", TOP_2, by_name);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", ""], ["u2", ""], ["u3", ""]]),
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_in_matches_within_the_outer_rows_group() {
    let srv = TestServer::start().await;
    seed_marks(&srv).await;

    // u1's marks hold 30. u2's one mark is NULL. u3's mark 20 is u2's order,
    // never u3's.
    let own_mark = "x.amount IN (SELECT m.v FROM loc_marks m WHERE m.user_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, own_mark);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "30"], ["u2", ""], ["u3", ""]]),
        "{left}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_correlated_not_in_applies_its_null_rules_per_group() {
    let srv = TestServer::start().await;
    seed_marks(&srv).await;

    // Above 15, u1 has 30, u2 has 20 and u3 has none. An empty group passes.
    let not_big = "x.amount NOT IN (SELECT o.amount FROM los_orders o \
                   WHERE o.cust_id = u.id AND o.amount > 15)";
    let left = select("LEFT JOIN", TOP_2, not_big);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "10"], ["u2", "5"], ["u3", "7"]]),
        "{left}"
    );

    // u2's group holds a NULL, so it rejects both of u2's rows. u3's group
    // holds 20, which is no order of u3.
    let not_own_mark = "x.amount NOT IN (SELECT m.v FROM loc_marks m WHERE m.user_id = u.id)";
    let left = select("LEFT JOIN", TOP_2, not_own_mark);
    assert_eq!(
        rows(&srv, &left).await,
        table(&[["u1", "10"], ["u2", ""], ["u3", "7"]]),
        "{left}"
    );

    // u2's mark value is NULL. Its group of orders is not empty, so the
    // NULL probe rejects the row. u1's m1 is 30, one of u1's orders.
    let not_own_order = "y.v NOT IN (SELECT o.amount FROM los_orders o WHERE o.cust_id = u.id)";
    let sql = select_marks(not_own_order);
    assert_eq!(
        rows(&srv, &sql).await,
        table(&[["u1", "m4"], ["u2", ""], ["u3", "m3"]]),
        "{sql}"
    );

    // Above 25, only u1 has an order. u2's NULL probe meets an empty group
    // and passes.
    let not_own_big =
        "y.v NOT IN (SELECT o.amount FROM los_orders o WHERE o.cust_id = u.id AND o.amount > 25)";
    let sql = select_marks(not_own_big);
    assert_eq!(
        rows(&srv, &sql).await,
        table(&[["u1", "m4"], ["u2", "m2"], ["u3", "m3"]]),
        "{sql}"
    );
}
