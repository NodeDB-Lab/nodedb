// SPDX-License-Identifier: BUSL-1.1

//! The sequence results of a refused Calvin `RETURNING` evaluation, given
//! to the writer's session.
//!
//! A participant whose evaluation fails votes abort with the `nextval` and
//! `setval` results it drew. They stand, as in PostgreSQL: the writer's
//! `currval` takes them though the statement fails. The coordinator that
//! decodes the verdict gives them to the session of the statement now
//! running, the session whose `currval` snapshot the contract carries.
//!
//! A sequencer leader that runs a forwarded submit runs no statement of
//! its own. It collects the results with [`collecting`], and its reply
//! carries them to the forwarding coordinator, which records them here.

use std::cell::RefCell;
use std::future::Future;

use crate::control::cluster::calvin::refusal::RefusedSequences;
use crate::control::server::shared::session::read_scope::current_sequence_values;

tokio::task_local! {
    static COLLECTED: RefCell<Option<RefusedSequences>>;
}

/// Give `sequences` to the writer: the collector [`collecting`] installed,
/// else the session of the statement now running. Outside both, no session
/// holds a `currval`, and this records nothing.
pub fn record(sequences: RefusedSequences) {
    if sequences.effects.is_empty() {
        return;
    }
    let mut pending = Some(sequences);
    let _ = COLLECTED.try_with(|collected| {
        let mut collected = collected.borrow_mut();
        match (collected.as_mut(), pending.take()) {
            (Some(held), Some(sequences)) => held.effects.extend(sequences.effects),
            (None, sequences) => *collected = sequences,
            (Some(_), None) => {}
        }
    });
    // Left unconsumed only when no collector is installed.
    let Some(sequences) = pending else {
        return;
    };
    let Some(session) = current_sequence_values() else {
        return;
    };
    for effect in &sequences.effects {
        let (name, value) = effect.name_value();
        session.record(
            sequences.database_id.as_u64(),
            sequences.tenant_id.as_u64(),
            name,
            value,
        );
    }
}

/// Run `future` and collect the sequence results every refusal it decodes
/// records, in place of any session.
pub async fn collecting<F: Future>(future: F) -> (F::Output, Option<RefusedSequences>) {
    COLLECTED
        .scope(RefCell::new(None), async move {
            let output = future.await;
            let collected = COLLECTED
                .try_with(|collected| collected.borrow_mut().take())
                .ok()
                .flatten();
            (output, collected)
        })
        .await
}

#[cfg(test)]
#[path = "refused_sequences_tests.rs"]
mod tests;
