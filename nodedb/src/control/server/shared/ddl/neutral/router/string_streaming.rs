// SPDX-License-Identifier: BUSL-1.1

//! String-recognized streaming DDL arms: schedule/alert SHOW, change streams,
//! consumer groups, topics, stream/topic consumption, and pub/sub subscribe.

use crate::control::security::identity::AuthenticatedIdentity;
use crate::control::server::shared::session::DmlTxnCtx;
use crate::control::state::SharedState;
use crate::types::DatabaseId;

use super::super::super::result::{DdlError, DdlResult};
use super::super::alert;
use super::super::change_stream;
use super::super::consumer_group;
use super::super::schedule;
use super::super::stream_select;
use super::super::timeseries;
use super::super::topic;
use super::super::topic_subscribe;
use super::read_only::read_only_ddl_error;
use super::route_tokens::{RouteTokens, mentions};
use super::sync_wait::confirmed_unless_staged;

#[derive(Clone, Copy)]
enum Arm {
    ShowScheduleHistory,
    ShowSchedule,
    ShowAlertStatus,
    ShowAlert,
    ShowChangeStream,
    ShowConsumerGroups,
    ShowPartitions,
    CommitOffset,
    CreateTopic,
    DropTopic,
    ShowTopic,
    PublishTo,
    ConsumeStream,
    ConsumeTopic,
    SubscribeTo,
}

fn classify(sql: &str, upper: &str) -> Option<Arm> {
    if upper.starts_with("SHOW SCHEDULE HISTORY ") {
        return Some(Arm::ShowScheduleHistory);
    }
    if upper.starts_with("SHOW SCHEDULE") {
        return Some(Arm::ShowSchedule);
    }
    if upper.starts_with("SHOW ALERT STATUS ") {
        return Some(Arm::ShowAlertStatus);
    }
    if upper.starts_with("SHOW ALERT") {
        return Some(Arm::ShowAlert);
    }
    if upper.starts_with("SHOW CHANGE STREAM") {
        return Some(Arm::ShowChangeStream);
    }
    if upper.starts_with("SHOW CONSUMER GROUPS ") {
        return Some(Arm::ShowConsumerGroups);
    }
    if upper.starts_with("SHOW PARTITIONS ") {
        return Some(Arm::ShowPartitions);
    }
    if upper.starts_with("COMMIT OFFSET ") || upper.starts_with("COMMIT OFFSETS ") {
        return Some(Arm::CommitOffset);
    }
    if upper.starts_with("CREATE TOPIC ") {
        return Some(Arm::CreateTopic);
    }
    if upper.starts_with("DROP TOPIC ") {
        return Some(Arm::DropTopic);
    }
    if upper.starts_with("SHOW TOPIC") {
        return Some(Arm::ShowTopic);
    }
    if upper.starts_with("PUBLISH TO ") {
        return Some(Arm::PublishTo);
    }
    if is_consumer_group_read(sql, "STREAM") {
        return Some(Arm::ConsumeStream);
    }
    if is_consumer_group_read(sql, "TOPIC") {
        return Some(Arm::ConsumeTopic);
    }
    if upper.starts_with("SUBSCRIBE TO ") {
        return Some(Arm::SubscribeTo);
    }
    None
}

fn read_only_command(arm: Arm) -> Option<&'static str> {
    match arm {
        Arm::CommitOffset => Some("COMMIT OFFSET"),
        Arm::CreateTopic => Some("CREATE TOPIC"),
        Arm::DropTopic => Some("DROP TOPIC"),
        Arm::PublishTo => Some("PUBLISH"),
        Arm::ShowScheduleHistory
        | Arm::ShowSchedule
        | Arm::ShowAlertStatus
        | Arm::ShowAlert
        | Arm::ShowChangeStream
        | Arm::ShowConsumerGroups
        | Arm::ShowPartitions
        | Arm::ShowTopic
        | Arm::ConsumeStream
        | Arm::ConsumeTopic
        | Arm::SubscribeTo => None,
    }
}

pub(super) fn recognizes(sql: &str, upper: &str) -> bool {
    classify(sql, upper).is_some()
}

pub(super) async fn try_string(
    state: &SharedState,
    identity: &AuthenticatedIdentity,
    sql: &str,
    upper: &str,
    database_id: DatabaseId,
    txn_ctx: &DmlTxnCtx<'_>,
    read_only: bool,
) -> Option<Result<Vec<DdlResult>, DdlError>> {
    let arm = classify(sql, upper)?;
    if read_only && let Some(cmd) = read_only_command(arm) {
        return Some(Err(read_only_ddl_error(cmd)));
    }
    Some(match arm {
        Arm::ShowScheduleHistory => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            let name = parts.get(3).copied().unwrap_or("");
            schedule::show_schedule_history(state, identity, database_id, name)
        }
        Arm::ShowSchedule => schedule::show_schedules(state, identity, database_id),
        Arm::ShowAlertStatus => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            let name = parts.get(4).copied().unwrap_or("");
            alert::show_alert_status(state, identity, database_id, name)
        }
        Arm::ShowAlert => alert::show_alerts(state, identity, database_id),
        Arm::ShowChangeStream => change_stream::show_change_streams(state, identity, database_id),
        Arm::ShowConsumerGroups => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            consumer_group::show_consumer_groups(state, identity, database_id, &parts)
        }
        Arm::ShowPartitions => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            let form = parts.get(2).copied().unwrap_or_default();
            if form.eq_ignore_ascii_case("ON") {
                consumer_group::show_partitions(state, identity, database_id, &parts)
            } else if form.eq_ignore_ascii_case("FOR") {
                timeseries::show_partitions(state, identity, database_id, &parts).await
            } else {
                Err(DdlError::new(
                    "42601",
                    "syntax: SHOW PARTITIONS ON <stream> | SHOW PARTITIONS FOR <timeseries>",
                ))
            }
        }
        Arm::CommitOffset => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            consumer_group::commit_offset(state, identity, database_id, &parts).await
        }
        Arm::CreateTopic => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            topic::create_topic(state, identity, database_id, &parts, sql).await
        }
        Arm::DropTopic => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            topic::drop_topic(state, identity, database_id, &parts).await
        }
        Arm::ShowTopic => topic::show_topics(state, identity, database_id),
        Arm::PublishTo => {
            let result = topic::handle_publish(state, identity, database_id, sql, txn_ctx).await;
            confirmed_unless_staged(state, database_id, txn_ctx, result).await
        }
        Arm::ConsumeStream => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            stream_select::select_from_stream(state, identity, database_id, &parts).await
        }
        Arm::ConsumeTopic => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            if parts.len() < 8
                || !parts[3].eq_ignore_ascii_case("TOPIC")
                || !parts[5].eq_ignore_ascii_case("CONSUMER")
                || !parts[6].eq_ignore_ascii_case("GROUP")
            {
                return Some(Err(DdlError::new(
                    "42601",
                    "expected SELECT * FROM TOPIC <topic> CONSUMER GROUP <group>",
                )));
            }
            let prefixed_name = format!("topic:{}", parts[4]);
            let mut rewritten = Vec::with_capacity(parts.len());
            for (i, &p) in parts.iter().enumerate() {
                match i {
                    3 => rewritten.push("STREAM"),
                    4 => rewritten.push(prefixed_name.as_str()),
                    _ => rewritten.push(p),
                }
            }
            stream_select::select_from_stream(state, identity, database_id, &rewritten).await
        }
        Arm::SubscribeTo => {
            let parts: Vec<&str> = sql.split_whitespace().collect();
            topic_subscribe::subscribe_to(state, identity, database_id, sql, &parts)
        }
    })
}

/// `SELECT * FROM <kind> <name> CONSUMER GROUP <group> ...`, where `kind` is
/// `STREAM` or `TOPIC`. The consumer-group clause follows the name.
fn is_consumer_group_read(sql: &str, kind: &str) -> bool {
    if !mentions(sql, "CONSUMER") {
        return false;
    }
    let tokens = RouteTokens::new(sql);
    tokens.leads_with(&["SELECT", "*", "FROM", kind])
        && tokens.phrase_at(tokens.skip_name(4), &["CONSUMER", "GROUP"])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn consumer_group_reads_are_routed_by_kind() {
        let stream = "SELECT * FROM STREAM orders_cdc CONSUMER GROUP analytics LIMIT 10";
        assert!(is_consumer_group_read(stream, "STREAM"));
        assert!(!is_consumer_group_read(stream, "TOPIC"));
        assert!(is_consumer_group_read(
            "select * from topic alerts consumer group ops",
            "TOPIC"
        ));
    }

    /// A plain SELECT whose literal or column names the clause is no stream
    /// read.
    #[test]
    fn a_plain_select_is_not_a_consumer_group_read() {
        assert!(!is_consumer_group_read(
            "SELECT * FROM events WHERE note = 'FROM STREAM s CONSUMER GROUP g'",
            "STREAM"
        ));
        assert!(!is_consumer_group_read(
            "SELECT * FROM stream_log WHERE consumer = 'x'",
            "STREAM"
        ));
    }
}
