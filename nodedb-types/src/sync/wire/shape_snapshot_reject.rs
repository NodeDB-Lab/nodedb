// SPDX-License-Identifier: Apache-2.0

//! Refusal of a shape snapshot.
//!
//! Origin answers every `ShapeSubscribe` and every `ResyncRequest`. An
//! authorized, admitted request gets a `ShapeSnapshot` frame. Every refused
//! request gets a [`ShapeSnapshotRejectMsg`] that names the shape. The client
//! then holds no new baseline for the shape. A refused subscribe registers no
//! subscription.

use serde::{Deserialize, Serialize};

/// What the client does after a refused subscribe or resync.
///
/// Every [`ShapeSnapshotRefusal`] maps to exactly one class through
/// [`ShapeSnapshotRefusal::class`].
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[repr(u8)]
pub enum ShapeRefusalClass {
    /// The condition clears without client action. Re-send the same request
    /// after a backoff, in this session.
    Retryable = 1,
    /// The same request fails the same way in this session. Drop the
    /// pending subscribe or resync for the shape.
    Permanent = 2,
}

/// Why Origin produced no snapshot for a shape.
#[derive(
    Debug,
    Clone,
    Copy,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
#[repr(u8)]
pub enum ShapeSnapshotRefusal {
    /// A read policy refused the snapshot: the shape's collection carries a
    /// policy the snapshot read cannot apply, or its predicate filters on a
    /// redacted column.
    PolicyRefused = 1,
    /// The snapshot query failed.
    QueryFailed = 2,
    /// The snapshot rows were not in the shape the read produces.
    MalformedRows = 3,
    /// The shape predicate does not decode.
    InvalidPredicate = 4,
    /// The session holds the most shapes one session may hold. A subscribe
    /// succeeds again after the client unsubscribes a shape.
    ShapeLimitReached = 5,
    /// The session sent snapshot reads faster than its rate allows.
    RateLimited = 6,
    /// The session holds no established identity.
    Unauthenticated = 7,
    /// The session identity holds no read grant on the shape's collection.
    PermissionDenied = 8,
    /// The session holds no subscribed shape under the requested ID. An
    /// empty shape ID gets this refusal too.
    UnknownShape = 9,
    /// The admission gate refused the session: a blacklist entry, a
    /// suspended or banned account, or the risk policy.
    AdmissionDenied = 10,
    /// The tenant is over its memory, concurrency or rate quota.
    QuotaExceeded = 11,
    /// The admission scope did not resolve for a transient reason.
    AdmissionUnavailable = 12,
    /// The shape names a collection that is not valid in the session database.
    InvalidCollection = 13,
    /// The request body does not decode. The reject carries an empty shape ID.
    MalformedRequest = 14,
}

impl ShapeSnapshotRefusal {
    /// The action a client takes for this refusal.
    pub fn class(self) -> ShapeRefusalClass {
        match self {
            Self::QueryFailed
            | Self::RateLimited
            | Self::QuotaExceeded
            | Self::AdmissionUnavailable => ShapeRefusalClass::Retryable,
            Self::PolicyRefused
            | Self::MalformedRows
            | Self::InvalidPredicate
            | Self::ShapeLimitReached
            | Self::Unauthenticated
            | Self::PermissionDenied
            | Self::UnknownShape
            | Self::AdmissionDenied
            | Self::InvalidCollection
            | Self::MalformedRequest => ShapeRefusalClass::Permanent,
        }
    }
}

/// Refusal of a shape snapshot (server → client, 0x24).
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    Serialize,
    Deserialize,
    zerompk::ToMessagePack,
    zerompk::FromMessagePack,
)]
pub struct ShapeSnapshotRejectMsg {
    /// Shape ID the refused subscription or resync named.
    pub shape_id: String,
    /// Structured reason for the refusal.
    pub refusal: ShapeSnapshotRefusal,
    /// What the client does next. Always `refusal.class()`.
    pub class: ShapeRefusalClass,
    /// Human-readable reason for logs. Clients never parse it.
    pub detail: String,
}

impl ShapeSnapshotRejectMsg {
    /// A reject whose class is derived from `refusal`.
    pub fn new(
        shape_id: impl Into<String>,
        refusal: ShapeSnapshotRefusal,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            shape_id: shape_id.into(),
            refusal,
            class: refusal.class(),
            detail: detail.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::sync::wire::{SyncFrame, SyncMessageType};

    const ALL: [ShapeSnapshotRefusal; 14] = [
        ShapeSnapshotRefusal::PolicyRefused,
        ShapeSnapshotRefusal::QueryFailed,
        ShapeSnapshotRefusal::MalformedRows,
        ShapeSnapshotRefusal::InvalidPredicate,
        ShapeSnapshotRefusal::ShapeLimitReached,
        ShapeSnapshotRefusal::RateLimited,
        ShapeSnapshotRefusal::Unauthenticated,
        ShapeSnapshotRefusal::PermissionDenied,
        ShapeSnapshotRefusal::UnknownShape,
        ShapeSnapshotRefusal::AdmissionDenied,
        ShapeSnapshotRefusal::QuotaExceeded,
        ShapeSnapshotRefusal::AdmissionUnavailable,
        ShapeSnapshotRefusal::InvalidCollection,
        ShapeSnapshotRefusal::MalformedRequest,
    ];

    #[test]
    fn every_refusal_roundtrips_through_a_frame() {
        for refusal in ALL {
            let msg = ShapeSnapshotRejectMsg::new("s1", refusal, "refused");
            let frame = SyncFrame::new_msgpack(SyncMessageType::ShapeSnapshotReject, &msg)
                .expect("encode reject");
            let bytes = frame.to_bytes();
            assert_eq!(bytes[1], 0x24);
            let decoded: ShapeSnapshotRejectMsg = SyncFrame::from_bytes(&bytes)
                .expect("decode frame")
                .decode_body()
                .expect("decode reject");
            assert_eq!(decoded, msg);
            assert_eq!(decoded.class, refusal.class());
        }
    }

    #[test]
    fn only_transient_conditions_are_retryable() {
        let retryable = [
            ShapeSnapshotRefusal::QueryFailed,
            ShapeSnapshotRefusal::RateLimited,
            ShapeSnapshotRefusal::QuotaExceeded,
            ShapeSnapshotRefusal::AdmissionUnavailable,
        ];
        for refusal in ALL {
            let expected = if retryable.contains(&refusal) {
                ShapeRefusalClass::Retryable
            } else {
                ShapeRefusalClass::Permanent
            };
            assert_eq!(refusal.class(), expected, "{refusal:?}");
        }
    }
}
