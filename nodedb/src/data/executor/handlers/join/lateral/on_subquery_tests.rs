use super::*;

fn row(fields: &[(&str, Value)]) -> Vec<u8> {
    let object = Value::Object(
        fields
            .iter()
            .map(|(key, value)| ((*key).to_owned(), value.clone()))
            .collect(),
    );
    zerompk::to_msgpack_vec(&object).expect("row")
}

fn text(s: &str) -> Value {
    Value::String(s.into())
}

fn on(test: LateralOnTest, keys: &[(&str, &str)]) -> LateralOnSubquery {
    LateralOnSubquery {
        plan: Box::new(nodedb_physical::physical_plan::PhysicalPlan::Meta(
            nodedb_physical::physical_plan::MetaOp::Checkpoint,
        )),
        keys: keys
            .iter()
            .map(|(merged, inner)| ((*merged).to_owned(), (*inner).to_owned()))
            .collect(),
        test,
        filters: Vec::new(),
    }
}

/// The scalars a merged row of `id` attaches, decoded.
fn attached(tests: &OnSubqueryTests<'_>, id: Value) -> crate::Result<HashMap<String, Value>> {
    let mut scratch = ProbeScratch::default();
    let bytes = tests.row_scalars(&row(&[("u.id", id)]), &mut scratch)?;
    match zerompk::from_msgpack::<Value>(&bytes).expect("object") {
        Value::Object(map) => Ok(map),
        other => panic!("expected an object, got {other:?}"),
    }
}

/// A correlated scalar attaches its key's one value and presence marker.
/// A key with no row attaches NULL to both. Two rows on a key fail with
/// 21000 only for a merged row that reads that key.
#[test]
fn a_keyed_scalar_reads_the_merged_rows_one_row() {
    let subquery = on(
        LateralOnTest::ScalarKeyed {
            value_field: "v".into(),
            row_field: "q.v".into(),
            present_field: "p".into(),
            present_row_field: "q.p".into(),
        },
        &[("u.id", "c")],
    );
    let rows = vec![
        row(&[
            ("c", text("u1")),
            ("v", Value::Integer(30)),
            ("p", Value::Integer(2)),
        ]),
        row(&[("c", text("u2")), ("v", Value::Integer(1))]),
        row(&[("c", text("u2")), ("v", Value::Integer(2))]),
    ];
    let mut tests = OnSubqueryTests::default();
    tests.add(&subquery, rows).expect("add");

    let one = attached(&tests, text("u1")).expect("u1");
    assert_eq!(one.get("q.v"), Some(&Value::Integer(30)));
    assert_eq!(one.get("q.p"), Some(&Value::Integer(2)));

    let none = attached(&tests, text("u3")).expect("u3");
    assert_eq!(none.get("q.v"), Some(&Value::Null));
    assert_eq!(none.get("q.p"), Some(&Value::Null));
    let null_key = attached(&tests, Value::Null).expect("NULL key");
    assert_eq!(null_key.get("q.v"), Some(&Value::Null));

    assert!(matches!(
        attached(&tests, text("u2")),
        Err(crate::Error::CardinalityViolation { .. })
    ));
}

/// A correlated NOT IN reads the merged row's own group.
#[test]
fn a_correlated_not_in_reads_the_merged_rows_group() {
    let subquery = on(
        LateralOnTest::AntiNullAwareCorrelated,
        &[("u.id", "c"), ("x.v", "val")],
    );
    let rows = vec![
        row(&[("c", text("u1")), ("val", Value::Integer(10))]),
        row(&[("c", text("u2")), ("val", Value::Null)]),
    ];
    let mut tests = OnSubqueryTests::default();
    tests.add(&subquery, rows).expect("add");
    let crs = nodedb_crs::CrsContext::builtin_only();
    let mut scratch = ProbeScratch::default();
    let mut pass = |id: Value, v: Value| {
        tests
            .pass(&row(&[("u.id", id), ("x.v", v)]), &crs, &mut scratch)
            .expect("pass")
    };
    assert!(!pass(text("u1"), Value::Integer(10)));
    assert!(pass(text("u1"), Value::Integer(5)));
    assert!(!pass(text("u1"), Value::Null));
    assert!(!pass(text("u2"), Value::Integer(5)));
    assert!(pass(text("u3"), Value::Null));
    assert!(pass(Value::Null, Value::Integer(10)));
}
