// SPDX-License-Identifier: BUSL-1.1

//! pgwire error shape: `(SQLSTATE, message)`.

use super::gateway_map::GatewayErrorMap;
use crate::Error;

impl GatewayErrorMap {
    /// Map a gateway error into `(sqlstate, message)` for pgwire.
    ///
    /// One table answers for the direct and the routed path, so a client sees
    /// the same class and message for a given error either way.
    pub fn to_pgwire(err: &Error) -> (&'static str, String) {
        let (_severity, state, message) =
            crate::control::server::pgwire::types::error_to_sqlstate(err);
        (state, message)
    }
}

#[cfg(test)]
mod tests {
    use super::super::test_fixtures::{
        authz, deadline, internal, not_found, not_leader, schema_changed, serialization,
    };
    use super::*;
    use nodedb_types::error::sqlstate;

    #[test]
    fn pgwire_not_leader() {
        let (code, _msg) = GatewayErrorMap::to_pgwire(&not_leader());
        assert_eq!(code, sqlstate::DATABASE_DROPPED);
    }

    #[test]
    fn pgwire_deadline() {
        let (code, _) = GatewayErrorMap::to_pgwire(&deadline());
        assert_eq!(code, sqlstate::QUERY_CANCELED.0);
    }

    /// Both paths answer `SERIALIZATION_FAILURE`, the SQLSTATE a client
    /// retries on, with the variant's own message naming the descriptor.
    #[test]
    fn pgwire_schema_changed() {
        let (code, msg) = GatewayErrorMap::to_pgwire(&schema_changed());
        assert_eq!(code, sqlstate::SERIALIZATION_FAILURE);
        assert!(msg.contains("users"));
    }

    #[test]
    fn pgwire_not_found() {
        let (code, msg) = GatewayErrorMap::to_pgwire(&not_found());
        assert_eq!(code, sqlstate::UNDEFINED_TABLE);
        assert!(msg.contains("missing_col"));
    }

    #[test]
    fn pgwire_authz() {
        let (code, _) = GatewayErrorMap::to_pgwire(&authz());
        assert_eq!(code, sqlstate::INSUFFICIENT_PRIVILEGE);
    }

    #[test]
    fn pgwire_internal() {
        let (code, _) = GatewayErrorMap::to_pgwire(&internal());
        assert_eq!(code, sqlstate::INTERNAL_ERROR);
    }

    #[test]
    fn pgwire_serialization() {
        let (code, _) = GatewayErrorMap::to_pgwire(&serialization());
        assert_eq!(code, sqlstate::INTERNAL_ERROR);
    }

    /// For every classified variant, the routed class equals the direct class,
    /// and the direct class is not `XX000`.
    #[test]
    fn gateway_and_direct_mapper_agree_on_classified_errors() {
        use crate::types::TenantId;

        let samples = vec![
            Error::RejectedConstraint {
                collection: "orders".into(),
                constraint: "unique".into(),
                detail: "duplicate key".into(),
            },
            Error::UndefinedFunction {
                name: "no_such_fn".into(),
            },
            Error::UndefinedOperator {
                detail: "operator does not exist: integer = boolean".into(),
            },
            Error::UndefinedObject {
                kind: "sequence",
                name: "s".into(),
            },
            Error::ObjectNotInPrerequisiteState {
                object: "s".into(),
                detail: "currval before nextval".into(),
            },
            Error::UndefinedColumn {
                column: "nope".into(),
            },
            Error::AmbiguousColumn {
                column: "id".into(),
            },
            Error::UnknownStrictField {
                collection: "c".into(),
                column: "x".into(),
            },
            Error::ReservedStrictField {
                collection: "c".into(),
                column: "__valid_from_ms".into(),
            },
            Error::DivisionByZero,
            Error::DataException {
                detail: "vector_distance(): vector dimension mismatch: expected 3, got 2".into(),
            },
            Error::InvalidLimitValue {
                clause: "LIMIT",
                value: "-1".into(),
            },
            Error::DocumentNotFound {
                collection: "c".into(),
                document_id: "d".into(),
            },
            Error::ConflictRetry {
                collection: "c".into(),
                document_id: "d".into(),
            },
            Error::CalvinSerializationConflict,
            Error::CalvinParticipantError,
            Error::CloneWriteRequiresMaterialize {
                collection: "c".into(),
                engine: "kv".into(),
                database: "db".into(),
                reason: "shadowed",
            },
            Error::RateExceeded {
                gate: "write".into(),
                detail: "over budget".into(),
                retry_after_ms: 50,
            },
            Error::MemoryExhausted {
                engine: "kv".into(),
            },
            Error::MaterializedSumTargetNotFound {
                target_collection: "t".into(),
                join_column: "k".into(),
                join_value: "1".into(),
            },
            Error::CollectionDeactivated {
                tenant_id: TenantId::new(0),
                collection: "c".into(),
                retention_expires_at_ns: 1,
            },
            Error::FeatureNotSupported {
                detail: "sparse".into(),
            },
            Error::BackupTenantMismatch {
                expected: 1,
                actual: 2,
            },
            Error::BackupKeyMismatch,
            Error::StorageQuotaExceeded {
                scope: "database 1".into(),
                used: 2048,
                limit: 1024,
            },
            Error::WalReadOnly {
                detail: "no space left on device".into(),
            },
            Error::DispatchCapacity {
                scope: crate::DispatchCapacityScope::QueueFull {
                    core_id: 0,
                    capacity: 4,
                },
            },
        ];

        for err in samples {
            let (_sev, direct, _msg) =
                crate::control::server::pgwire::types::error_to_sqlstate(&err);
            let (gateway, _) = GatewayErrorMap::to_pgwire(&err);
            assert_ne!(
                direct,
                sqlstate::INTERNAL_ERROR,
                "sample has no class of its own: {err:?}"
            );
            assert_eq!(gateway, direct, "routed class differs for {err:?}");
        }
    }
}
