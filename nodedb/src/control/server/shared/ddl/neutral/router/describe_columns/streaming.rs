// SPDX-License-Identifier: BUSL-1.1

//! Describe arms of `string_streaming.rs`, in its order.

use crate::control::server::response_shape::types::ColumnSpec;

use super::super::super::{alert, change_stream, consumer_group, schedule, topic, topic_subscribe};

pub(super) fn describe(upper: &str) -> Option<&'static [ColumnSpec]> {
    if upper.starts_with("SHOW SCHEDULE HISTORY ") {
        return Some(schedule::SHOW_SCHEDULE_HISTORY_COLUMNS);
    }
    if upper.starts_with("SHOW SCHEDULE") {
        return Some(schedule::SHOW_SCHEDULES_COLUMNS);
    }
    if upper.starts_with("SHOW ALERT STATUS ") {
        return Some(alert::SHOW_ALERT_STATUS_COLUMNS);
    }
    if upper.starts_with("SHOW ALERT") {
        return Some(alert::SHOW_ALERTS_COLUMNS);
    }
    if upper.starts_with("SHOW CHANGE STREAM") {
        return Some(change_stream::SHOW_CHANGE_STREAMS_COLUMNS);
    }
    if upper.starts_with("SHOW CONSUMER GROUPS ") {
        return Some(consumer_group::SHOW_CONSUMER_GROUPS_COLUMNS);
    }
    if upper.starts_with("SHOW TOPIC") {
        return Some(topic::SHOW_TOPICS_COLUMNS);
    }
    if upper.starts_with("SUBSCRIBE TO ") {
        return Some(topic_subscribe::SUBSCRIBE_TO_COLUMNS);
    }
    None
}
