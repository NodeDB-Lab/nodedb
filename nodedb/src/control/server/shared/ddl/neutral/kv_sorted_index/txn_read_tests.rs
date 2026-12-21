use super::*;

fn register(index_name: &str) -> DeferredDdlEffect {
    DeferredDdlEffect::SortedIndexRegister {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        collection: "board".to_string(),
        plan: PhysicalPlan::Kv(KvOp::RegisterSortedIndex {
            collection: QualifiedCollection::new(DatabaseId::DEFAULT, "board"),
            index_name: index_name.to_string(),
            sort_columns: vec![("score".to_string(), "DESC".to_string())],
            key_column: "id".to_string(),
            window_type: "none".to_string(),
            window_timestamp_column: String::new(),
            window_start_ms: 0,
            window_end_ms: 0,
        }),
    }
}

fn drop_effect(index_name: &str) -> DeferredDdlEffect {
    DeferredDdlEffect::SortedIndexDrop {
        tenant_id: TenantId::new(1),
        database_id: DatabaseId::DEFAULT,
        collection: "board".to_string(),
        index_name: index_name.to_string(),
    }
}

fn replay(effects: &[DeferredDdlEffect], index_name: &str) -> Option<SortedIndexSpec> {
    effects.iter().fold(None, |current, effect| {
        step(
            current,
            effect,
            TenantId::new(1),
            DatabaseId::DEFAULT,
            index_name,
        )
    })
}

#[test]
fn a_buffered_create_carries_its_definition() {
    let spec = replay(&[register("lb")], "lb").expect("the create is pending");
    assert_eq!(spec.key_column, "id");
    assert_eq!(
        spec.sort_columns,
        vec![("score".to_string(), "DESC".to_string())]
    );
}

#[test]
fn a_later_drop_cancels_the_create_and_other_names_are_ignored() {
    assert!(replay(&[register("lb"), drop_effect("lb")], "lb").is_none());
    assert!(replay(&[register("other")], "lb").is_none());
    assert!(replay(&[drop_effect("lb"), register("lb")], "lb").is_some());
}
