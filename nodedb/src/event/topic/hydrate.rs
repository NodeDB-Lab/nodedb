// SPDX-License-Identifier: BUSL-1.1

//! Startup hydration of durable topic messages into CDC buffers.

use crate::control::state::SharedState;

/// Load every durably retained topic message into its canonical CDC buffer.
///
/// The catalog is read and every message is validated against an already-loaded
/// runtime topic definition before any buffer is changed. Hydration deliberately
/// does not use the live topic sender: replaying retained messages on startup
/// must not look like a new publication to live subscribers.
pub fn hydrate_topic_buffers(state: &SharedState) -> crate::Result<usize> {
    let mut messages = state.credentials.catalog().load_all_ep_topic_messages()?;
    messages.sort_by(|left, right| {
        (
            left.database_id.as_u64(),
            left.tenant_id,
            &left.topic,
            left.sequence,
        )
            .cmp(&(
                right.database_id.as_u64(),
                right.tenant_id,
                &right.topic,
                right.sequence,
            ))
    });

    // Validate the complete durable set first. Returning an error prevents the
    // state constructor from exposing a partially hydrated runtime.
    for message in &messages {
        if state
            .ep_topic_registry
            .get(message.database_id, message.tenant_id, &message.topic)
            .is_none()
        {
            return Err(crate::Error::Storage {
                engine: "topic".into(),
                detail: format!(
                    "durable message for undefined topic database={} tenant={} topic={}",
                    message.database_id.as_u64(),
                    message.tenant_id,
                    message.topic,
                ),
            });
        }
    }

    for message in &messages {
        let definition = state
            .ep_topic_registry
            .get(message.database_id, message.tenant_id, &message.topic)
            .ok_or_else(|| crate::Error::Storage {
                engine: "topic".into(),
                detail: format!(
                    "durable message for undefined topic database={} tenant={} topic={}",
                    message.database_id.as_u64(),
                    message.tenant_id,
                    message.topic,
                ),
            })?;
        state
            .cdc_router
            .ensure_buffer(
                message.database_id,
                message.tenant_id,
                &format!("topic:{}", message.topic),
                &definition.retention,
            )
            .push(std::sync::Arc::new(message.to_cdc_event()));
    }

    Ok(messages.len())
}

#[cfg(test)]
#[path = "hydrate_tests.rs"]
mod tests;
