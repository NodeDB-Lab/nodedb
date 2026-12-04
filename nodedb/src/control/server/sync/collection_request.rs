// SPDX-License-Identifier: BUSL-1.1

//! The collection name a Lite peer sends, checked against its session database.

use super::session::SyncSession;
use super::wire::{DeltaPushMsg, DeltaRejectMsg, SyncFrame, SyncMessageType};
use crate::control::server::shared::request_collection::request_collection;

impl SyncSession {
    /// The reason an engine frame naming `collection` is refused, or `None`
    /// when the session may dispatch it.
    ///
    /// An unauthenticated session is refused. So is a session with no
    /// tenant. So is a collection name that
    /// is empty, holds a stray `/`, or carries another database's qualifier.
    pub(super) fn entry_refusal(&self, collection: &str) -> Option<String> {
        if !self.authenticated {
            return Some("unauthenticated".to_string());
        }
        if self.tenant_id.is_none() {
            return Some("session has no tenant".to_string());
        }
        request_collection(self.database_id(), collection)
            .err()
            .map(|error| error.to_string())
    }

    /// Rewrite `collection` to the bare name of the session database.
    ///
    /// A name that `entry_refusal` refuses stays as sent.
    pub(super) fn normalize_collection(&self, collection: &mut String) {
        if let Ok(bare) = request_collection(self.database_id(), collection) {
            *collection = bare;
        }
    }

    /// Rewrite the collection of an authenticated session's delta to the bare
    /// session-database name.
    ///
    /// Returns the `DeltaReject` frame when the session has no tenant or the
    /// name is refused. An unauthenticated session returns `None`:
    /// `handle_delta_push` refuses it.
    pub(super) fn refuse_delta_collection(&mut self, msg: &mut DeltaPushMsg) -> Option<SyncFrame> {
        if !self.authenticated {
            return None;
        }
        if self.tenant_id.is_none() {
            self.mutations_rejected += 1;
            let reject = DeltaRejectMsg {
                mutation_id: msg.mutation_id,
                reason: "session has no tenant".to_string(),
                compensation: None,
            };
            return SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject);
        }
        match request_collection(self.database_id(), &msg.collection) {
            Ok(bare) => {
                msg.collection = bare;
                None
            }
            Err(error) => {
                self.mutations_rejected += 1;
                let reject = DeltaRejectMsg {
                    mutation_id: msg.mutation_id,
                    reason: error.to_string(),
                    compensation: None,
                };
                SyncFrame::try_encode(SyncMessageType::DeltaReject, &reject)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::TenantId;
    use nodedb_types::Hlc;

    #[test]
    fn authenticated_session_without_tenant_is_refused() {
        let mut session = SyncSession::new("no-tenant".into());
        session.authenticated = true;
        assert_eq!(
            session.entry_refusal("docs").as_deref(),
            Some("session has no tenant")
        );

        let mut delta = DeltaPushMsg {
            collection: "docs".into(),
            document_id: "d1".into(),
            delta: vec![],
            peer_id: 1,
            mutation_id: 9,
            device_id: 0,
            delta_signature: [0; 32],
            collection_incarnation: Hlc::ZERO,
            checksum: 0,
            valid_from_ms: None,
            valid_until_ms: None,
            interval_only: false,
            device_sent_ms: 0,
            producer_id: 0,
            epoch: 0,
            seq: 0,
        };
        let frame = session
            .refuse_delta_collection(&mut delta)
            .expect("missing tenant must yield DeltaReject");
        assert_eq!(frame.msg_type, SyncMessageType::DeltaReject);
        let reject: DeltaRejectMsg = frame.decode_body().expect("decode DeltaReject");
        assert_eq!(reject.mutation_id, 9);
        assert_eq!(reject.reason, "session has no tenant");
        assert_eq!(session.mutations_rejected, 1);

        session.tenant_id = Some(TenantId::new(1));
        assert_eq!(session.entry_refusal("docs"), None);
        assert!(session.refuse_delta_collection(&mut delta).is_none());
    }
}
