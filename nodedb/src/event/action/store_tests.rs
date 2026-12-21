use super::*;
use crate::event::action::record::{ActionContext, ActionId, ActionKey, ActionPayload};

fn action(name: &str) -> FailedAction {
    FailedAction {
        key: ActionKey {
            source_lsn: 1,
            source_sequence: 1,
            source_vshard: 1,
            action: ActionId::TriggerRow {
                trigger_name: name.into(),
            },
        },
        payload: ActionPayload::TriggerStatement {
            operation: "INSERT".into(),
        },
        context: ActionContext {
            database_id: nodedb_types::DatabaseId::DEFAULT,
            tenant_id: 1,
            collection: "orders".into(),
            row_id: String::new(),
            cascade_depth: 0,
        },
        attempts: 0,
        last_error: String::new(),
    }
}

#[test]
fn remove_forgets_only_the_named_record() {
    let dir = tempfile::tempdir().unwrap();
    let store = ActionStore::open(dir.path(), 0).unwrap();
    let done = action("done");
    let kept = action("kept");
    store.put(&done).unwrap();
    store.put(&kept).unwrap();

    store.remove(&done.key).unwrap();

    let pending = store.load_all().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].key, kept.key);
}
