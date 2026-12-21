use super::*;
use crate::control::security::catalog::StoredOwner;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

#[tokio::test]
async fn buffered_owner_create_and_drop_are_visible_in_txn() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        assert_eq!(resolve_owner("spatial_index", 0, 1, "idx", None), None);
        assert!(ddl_buffer::try_buffer(CatalogEntry::PutOwner(Box::new(
            StoredOwner {
                database_id: 0,
                object_type: "spatial_index".into(),
                object_name: "idx".into(),
                tenant_id: 1,
                owner_username: "alice".into(),
            }
        ))));
        assert_eq!(
            resolve_owner("spatial_index", 0, 1, "idx", None),
            Some("alice".to_string())
        );
        assert!(ddl_buffer::try_buffer(CatalogEntry::DeleteOwner {
            object_type: "spatial_index".into(),
            database_id: 0,
            tenant_id: 1,
            object_name: "idx".into(),
        }));
        assert_eq!(resolve_owner("spatial_index", 0, 1, "idx", None), None);
    })
    .await;
}
