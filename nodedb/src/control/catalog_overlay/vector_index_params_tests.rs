use super::*;
use crate::control::server::shared::session::{conn_scope, ddl_buffer};

fn params(m: usize) -> StoredVectorIndexParams {
    StoredVectorIndexParams {
        database_id: 0,
        tenant_id: 1,
        collection: "docs".to_owned(),
        field_name: "emb".to_owned(),
        dim: 3,
        metric: "cosine".to_owned(),
        m,
        ef_construction: 200,
        index_type: "hnsw".to_owned(),
        pq_m: 0,
        ivf_cells: 0,
        ivf_nprobe: 0,
        modification_hlc: nodedb_types::Hlc::ZERO,
    }
}

fn resolve(committed: Option<StoredVectorIndexParams>) -> Option<StoredVectorIndexParams> {
    resolve_vector_index_params(0, 1, "docs", "emb", committed)
}

#[tokio::test]
async fn a_buffered_create_then_alter_resolves_to_the_altered_row() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(CatalogEntry::PutVectorIndexParams(Box::new(params(16))));
        ddl_buffer::try_buffer(CatalogEntry::PutVectorIndexParams(Box::new(params(32))));
        assert_eq!(resolve(None).map(|p| p.m), Some(32));
    })
    .await;
}

#[tokio::test]
async fn a_buffered_drop_hides_the_committed_row() {
    conn_scope::scoped(async {
        ddl_buffer::activate();
        ddl_buffer::try_buffer(CatalogEntry::DeleteVectorIndexParams {
            database_id: 0,
            tenant_id: 1,
            collection: "docs".to_owned(),
            field_name: "emb".to_owned(),
            target_hlc: nodedb_types::Hlc::ZERO,
        });
        assert!(resolve(Some(params(16))).is_none());
    })
    .await;
}

#[tokio::test]
async fn outside_a_transaction_the_committed_row_wins() {
    conn_scope::scoped(async {
        assert_eq!(resolve(Some(params(16))).map(|p| p.m), Some(16));
    })
    .await;
}
