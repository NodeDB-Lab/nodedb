use nodedb_physical::physical_plan::{ColumnarOp, ExchangeMode, ExchangeOp, KvOp};
use nodedb_types::{QualifiedCollection, SystemTimeScope};

use super::super::scan_leaf::{columnar_leaf, kv_leaf};
use super::*;

fn tail(offset: usize, distinct: bool, window_functions: Vec<u8>) -> ScanTail {
    let database_id = DatabaseId::DEFAULT;
    ScanTail {
        vshard: nodedb_types::CollectionKey::from_bare(database_id, "c").vshard(),
        tenant_id: TenantId::new(1),
        database_id,
        projection: vec!["v".into()],
        tail_projection: vec!["key".into(), "v".into()],
        computed_columns: Vec::new(),
        window_functions,
        sort_keys: Vec::new(),
        limit: Some(3),
        offset,
        distinct,
    }
}

fn collection() -> QualifiedCollection {
    QualifiedCollection::new(DatabaseId::DEFAULT, "c")
}

fn kv_task(tail: ScanTail) -> PhysicalTask {
    scan_task(tail, |cut| {
        kv_leaf(collection(), Vec::new(), SystemTimeScope::Current, cut)
    })
}

fn columnar_task(tail: ScanTail) -> PhysicalTask {
    scan_task(tail, |cut| {
        columnar_leaf(
            collection(),
            Vec::new(),
            SystemTimeScope::Current,
            None,
            cut,
        )
    })
}

#[test]
fn a_plain_scan_keeps_its_count_on_the_core() {
    match kv_task(tail(0, false, Vec::new())).plan {
        PhysicalPlan::Kv(KvOp::Scan { count, .. }) => assert_eq!(count, 3),
        other => panic!("expected a kv scan, got {other:?}"),
    }
    match columnar_task(tail(0, false, Vec::new())).plan {
        PhysicalPlan::Columnar(ColumnarOp::Scan {
            limit, projection, ..
        }) => {
            assert_eq!(limit, 3);
            assert_eq!(projection, vec!["v".to_string()]);
        }
        other => panic!("expected a columnar scan, got {other:?}"),
    }
}

#[test]
fn an_offset_reads_every_kv_row_under_a_tail() {
    let PhysicalPlan::Query(QueryOp::PostProcess {
        input,
        limit,
        offset,
        ..
    }) = kv_task(tail(2, false, Vec::new())).plan
    else {
        panic!("expected a post-process tail");
    };
    assert_eq!((limit, offset), (Some(3), 2));
    match *input {
        PhysicalPlan::Kv(KvOp::Scan {
            count, sort_keys, ..
        }) => {
            assert_eq!(count, usize::MAX);
            assert!(sort_keys.is_empty());
        }
        other => panic!("expected a kv scan body, got {other:?}"),
    }
}

#[test]
fn distinct_gathers_every_columnar_row_once_under_a_tail() {
    let PhysicalPlan::Query(QueryOp::PostProcess {
        input, distinct, ..
    }) = columnar_task(tail(0, true, Vec::new())).plan
    else {
        panic!("expected a post-process tail");
    };
    assert!(distinct);
    let PhysicalPlan::Query(QueryOp::Exchange(ExchangeOp { child, mode })) = *input else {
        panic!("expected the columnar body under a gather");
    };
    assert!(matches!(
        mode,
        ExchangeMode::Gather {
            as_aggregate: false
        }
    ));
    match *child {
        PhysicalPlan::Columnar(ColumnarOp::Scan {
            limit,
            projection,
            sort_keys,
            ..
        }) => {
            assert_eq!(limit, usize::MAX);
            assert!(projection.is_empty());
            assert!(sort_keys.is_empty());
        }
        other => panic!("expected a columnar scan body, got {other:?}"),
    }
}

#[test]
fn a_window_function_reads_under_a_tail() {
    let task = columnar_task(tail(0, false, vec![0x90]));
    assert!(matches!(
        task.plan,
        PhysicalPlan::Query(QueryOp::PostProcess { .. })
    ));
}
