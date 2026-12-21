use super::*;

fn one(dst: &str, system_from: i64) -> EdgeUnit {
    EdgeUnit {
        versions: vec![RestoredEdgeVersion {
            collection: "follows".into(),
            src_id: "a".into(),
            label: "L".into(),
            dst_id: dst.into(),
            edge_id: String::new(),
            src_surrogate: 1,
            dst_surrogate: 2,
            system_from,
            properties: Some(Vec::new()),
            valid_time: Some((0, i64::MAX)),
        }],
        identities: Vec::new(),
        homes: RecordHomes::edge("a", dst),
    }
}

/// Adjacent versions of one edge join one unit, in order. Another edge
/// opens a unit of its own.
#[test]
fn an_edges_versions_form_one_unit() {
    let mut units = Vec::new();
    for unit in [one("b", 1), one("b", 2), one("c", 1), one("c", 3)] {
        push_version(&mut units, unit);
    }
    let shape: Vec<(String, Vec<i64>)> = units
        .iter()
        .map(|unit| {
            (
                unit.versions[0].dst_id.clone(),
                unit.versions.iter().map(|v| v.system_from).collect(),
            )
        })
        .collect();
    assert_eq!(
        shape,
        vec![("b".into(), vec![1, 2]), ("c".into(), vec![1, 3])]
    );
}
