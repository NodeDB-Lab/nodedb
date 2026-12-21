use super::*;
use crate::control::server::shared::sql::affected_payload::read_affected_fields;

fn fields(affected: u64, op: Option<&'static str>) -> AffectedFields<'static> {
    AffectedFields {
        affected,
        rejected: 0,
        collection: None,
        op,
    }
}

fn encoded(reply: CalvinReply) -> Vec<u8> {
    match reply {
        CalvinReply::Count(payload) => payload,
        other => panic!("a count reply, got {other:?}"),
    }
}

#[test]
fn a_no_op_plan_adds_nothing_in_either_position() {
    let mut staging = CalvinStaging::default();
    staging.total.get_or_insert_default().add(&fields(0, None));
    staging.total.get_or_insert_default().add(&fields(1, None));
    let payload = encoded(staging.into_reply());
    assert_eq!(
        read_affected_fields(&payload).map(|read| read.affected),
        Some(1)
    );
}

#[test]
fn an_insert_op_wins_over_an_update_op() {
    let mut total = CountTotal::default();
    total.add(&fields(1, Some("update")));
    total.add(&fields(1, Some("insert")));
    let payload = total.encode();
    let read = read_affected_fields(&payload).expect("a count");
    assert_eq!((read.affected, read.op), (2, Some("insert")));
}

#[test]
fn rejected_counts_add_and_the_encoding_reads_back() {
    let mut total = CountTotal::default();
    total.add(&AffectedFields {
        affected: 2,
        rejected: 1,
        collection: None,
        op: None,
    });
    total.add(&AffectedFields {
        affected: 3,
        rejected: 4,
        collection: None,
        op: None,
    });
    let payload = total.encode();
    let read = read_affected_fields(&payload).expect("a count");
    assert_eq!((read.affected, read.rejected), (5, 5));
}

#[test]
fn rows_stand_over_a_total() {
    let mut staging = CalvinStaging {
        reply: CalvinReply::Rows(vec![0x90]),
        ..CalvinStaging::default()
    };
    staging.total.get_or_insert_default().add(&fields(1, None));
    assert!(staging.into_reply().has_rows());
}

#[test]
fn resolved_ingests_alone_answer_an_empty_count() {
    let staging = CalvinStaging {
        resolved_ingest: true,
        reply: CalvinReply::Count(vec![0x80]),
        ..CalvinStaging::default()
    };
    assert!(encoded(staging.into_reply()).is_empty());
}
