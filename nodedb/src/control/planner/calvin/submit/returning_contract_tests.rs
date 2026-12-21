use nodedb_query::expr::{BinaryOp, SqlExpr};
use nodedb_types::{ReturningColumns, ReturningItem, Value};

use super::*;

/// A plan that routes to two vShards splits its share between them: the
/// two participants together answer at most the plan's share.
#[test]
fn a_plan_on_several_vshards_splits_its_share() {
    use nodedb_physical::physical_plan::GraphOp;
    use nodedb_types::Surrogate;
    let vshard = |key: &str| crate::types::VShardId::from_key(key.as_bytes()).as_u32();
    let dst = (0..2048)
        .map(|i| format!("node_{i}"))
        .find(|key| vshard(key) != vshard("node_src"))
        .expect("a key on another vShard");
    let plan = PhysicalPlan::Graph(GraphOp::EdgePut {
        collection: QualifiedCollection::new(nodedb_types::DatabaseId::DEFAULT, "follows"),
        src_id: "node_src".to_owned(),
        label: "knows".to_owned(),
        dst_id: dst,
        edge_id: String::new(),
        properties: Vec::new(),
        src_surrogate: Surrogate::new(1),
        dst_surrogate: Surrogate::new(2),
        valid_from_ms: None,
        valid_until_ms: None,
    });
    let participants = plan_participants(&plan, nodedb_types::DatabaseId::DEFAULT).len();
    assert_eq!(participants, 2, "an edge on two homes has two participants");
    let limits = ReturningContractLimits {
        rows: 12,
        columns: 8,
        cells: 96,
        payload_bytes: 1200,
    };
    let share = limits_share(limits, participants);
    let total = |per: u64| per * u64::try_from(participants).expect("a count");
    assert!(total(share.rows) <= limits.rows);
    assert!(total(share.cells) <= limits.cells);
    assert!(total(share.payload_bytes) <= limits.payload_bytes);
    assert_eq!(share.columns, limits.columns);
    assert_eq!(limits_share(limits, 3).rows, 4);
}

/// Two plans each take half the rows, cells and bytes, and every column.
#[test]
fn several_plans_share_the_limits() {
    let limits = ReturningContractLimits {
        rows: 5,
        columns: 8,
        cells: 40,
        payload_bytes: 1000,
    };
    assert_eq!(limits_share(limits, 1), limits);
    assert_eq!(
        limits_share(limits, 2),
        ReturningContractLimits {
            rows: 2,
            columns: 8,
            cells: 20,
            payload_bytes: 500,
        }
    );
}

fn computed(name: &str, expression: SqlExpr) -> ReturningItem {
    ReturningItem::Computed {
        name: name.into(),
        expression: zerompk::to_msgpack_vec(&expression).expect("encode expression"),
    }
}

fn accessor(function: &str, sequence: SqlExpr) -> SqlExpr {
    SqlExpr::Function {
        name: function.into(),
        args: vec![sequence],
    }
}

fn list(items: Vec<ReturningItem>) -> ReturningSpec {
    ReturningSpec {
        columns: ReturningColumns::Named(items),
        precommit: None,
    }
}

fn read(spec: &ReturningSpec) -> SequenceRefs {
    let mut refs = SequenceRefs::default();
    refs.add(&PlanAccessors::of(spec).expect("read accessors"));
    refs
}

#[test]
fn literal_names_in_nested_calls_are_collected_once() {
    let name = |text: &str| SqlExpr::Literal(Value::String(text.into()));
    let spec = list(vec![
        ReturningItem::Column {
            name: "id".into(),
            alias: None,
        },
        computed(
            "sum",
            SqlExpr::BinaryOp {
                left: Box::new(accessor("NEXTVAL", name("a"))),
                op: BinaryOp::Add,
                right: Box::new(accessor("currval", name("b"))),
            },
        ),
        computed("again", accessor("currval", name("a"))),
    ]);
    let refs = read(&spec);
    assert_eq!(
        refs.names.iter().map(String::as_str).collect::<Vec<_>>(),
        ["a", "b"]
    );
    assert!(!refs.dynamic);
}

#[test]
fn a_name_read_from_a_column_marks_the_list_dynamic() {
    let spec = list(vec![computed(
        "next",
        accessor("nextval", SqlExpr::Column("seq".into())),
    )]);
    let refs = read(&spec);
    assert!(refs.names.is_empty());
    assert!(refs.dynamic);
}

#[test]
fn a_list_with_no_accessor_names_nothing() {
    let refs = read(&ReturningSpec {
        columns: ReturningColumns::Star,
        precommit: None,
    });
    assert!(refs.names.is_empty() && !refs.dynamic);
}
