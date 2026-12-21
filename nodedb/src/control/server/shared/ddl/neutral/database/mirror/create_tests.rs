use super::*;
use crate::control::mirror::test_fixture::mirror_descriptor;

const OWN_CLUSTER: u64 = 2;

fn ack(cluster_id: u64, database: u64) -> MirrorHelloAck {
    MirrorHelloAck {
        source_cluster: "source".to_string(),
        source_cluster_id: cluster_id,
        source_database_id: database,
        timeline: 0,
        groups: Vec::new(),
    }
}

fn sqlstate<T: std::fmt::Debug>(result: Result<T, DdlError>) -> String {
    result.expect_err("a refusal").sqlstate
}

#[test]
fn a_source_database_keeps_its_id_on_the_mirror() {
    let id = check_hello_ack(&ack(1, 1600), OWN_CLUSTER, &[], "source", "orders")
        .expect("a mirror of another cluster");
    assert_eq!(id, DatabaseId::new(1600));
}

/// The comparison is between cluster ids. A node id can equal a cluster id
/// by chance, and a source's name says nothing of either.
#[test]
fn this_cluster_as_its_own_source_is_refused() {
    assert_eq!(
        sqlstate(check_hello_ack(
            &ack(OWN_CLUSTER, 1600),
            OWN_CLUSTER,
            &[],
            "source",
            "orders"
        )),
        "0A000"
    );
}

/// Calvin's mirror table keys a local transaction under database 0.
#[test]
fn the_default_database_is_refused() {
    assert_eq!(
        sqlstate(check_hello_ack(
            &ack(1, DatabaseId::DEFAULT.as_u64()),
            OWN_CLUSTER,
            &[],
            "source",
            "orders"
        )),
        "0A000"
    );
}

#[test]
fn an_id_this_cluster_uses_is_refused() {
    let held = [mirror_descriptor(1600, "other", MirrorStatus::Promoted)];
    assert_eq!(
        sqlstate(check_hello_ack(
            &ack(1, 1600),
            OWN_CLUSTER,
            &held,
            "source",
            "orders"
        )),
        "42710"
    );
}

#[test]
fn a_second_mirror_of_one_source_database_is_refused() {
    let held = [mirror_descriptor(1600, "first", MirrorStatus::Following)];
    assert_eq!(
        sqlstate(refuse_second_mirror(&held, "source", "source_db")),
        "42710"
    );
    assert!(refuse_second_mirror(&held, "source", "other_db").is_ok());
    assert!(refuse_second_mirror(&held, "elsewhere", "source_db").is_ok());
}

/// A statement that lost the log's race reads another statement's row.
#[test]
fn only_the_statement_that_wrote_the_row_won() {
    let mut claim = mirror_descriptor(1600, "first", MirrorStatus::Following);
    claim.created_at_lsn = 7;
    assert!(claim_won(Some(&claim), &claim));
    let mut other = claim.clone();
    other.name = "second".to_string();
    assert!(!claim_won(Some(&other), &claim));
    let mut later = claim.clone();
    later.created_at_lsn = 8;
    assert!(!claim_won(Some(&later), &claim));
    assert!(!claim_won(None, &claim));
}

#[test]
fn a_promoted_mirror_leaves_its_source_free() {
    let held = [mirror_descriptor(1600, "first", MirrorStatus::Promoted)];
    assert!(refuse_second_mirror(&held, "source", "source_db").is_ok());
}

#[test]
fn each_refusal_of_a_hello_gets_its_sqlstate() {
    for (refusal, expected) in [
        (MirrorRefusal::SameCluster, "0A000"),
        (MirrorRefusal::DefaultDatabase, "0A000"),
        (
            MirrorRefusal::UnmaterializedClone {
                database: "orders".to_string(),
            },
            "0A000",
        ),
        (
            MirrorRefusal::DatabaseNotAllowed {
                database: "orders".to_string(),
            },
            "42501",
        ),
        (
            MirrorRefusal::DatabaseUnknown {
                database: "orders".to_string(),
            },
            "3D000",
        ),
    ] {
        assert_eq!(
            hello_error(&MirrorError::Refused(refusal)).sqlstate,
            expected
        );
    }
}
