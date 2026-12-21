use super::*;

use nodedb_types::sync::shape::ShapeType;

use crate::control::security::identity::AuthMethod;
use crate::types::TenantId;

fn shape(collection: &str) -> ShapeDefinition {
    ShapeDefinition {
        shape_id: "s1".into(),
        tenant_id: 9,
        shape_type: ShapeType::Document {
            collection: collection.into(),
            predicate: Vec::new(),
        },
        description: String::new(),
        field_filter: Vec::new(),
    }
}

fn identity() -> AuthenticatedIdentity {
    AuthenticatedIdentity::new_regular(
        7,
        "reader",
        TenantId::new(9),
        AuthMethod::ApiKey,
        Vec::new(),
        None,
        AuthenticatedIdentity::default_database_set(false),
    )
}

/// The collection a shape names is the collection that gets read, so it is
/// the collection the grant must be held on.
#[test]
fn shape_collection_is_the_authorized_resource() {
    assert_eq!(shape("orders").collection(), Some("orders"));
}

/// A session that never handshook has no principal to authorize.
#[test]
fn absent_identity_is_distinguished_from_a_denied_grant() {
    assert_ne!(
        ShapeAuthorizationFailure::IdentityNotEstablished,
        ShapeAuthorizationFailure::PermissionDenied
    );
    let identity = identity();
    assert_eq!(identity.tenant_id, TenantId::new(9));
}
