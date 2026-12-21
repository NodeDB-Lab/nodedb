use super::*;

#[test]
fn build_record_round_trips() {
    let record = DocumentIndexBuildRecord {
        collection: "users".into(),
        path: "$.email".into(),
        is_array: false,
        unique: true,
        case_insensitive: true,
        predicate: Some("active = true".into()),
        owner: nodedb_physical::physical_plan::DocIndexOwner::Named("by_email".into()),
        fence: nodedb_physical::physical_plan::DocIndexFence {
            incarnation: nodedb_types::Hlc::new(5, 0),
            descriptor_version: 3,
        },
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(
        DocumentIndexBuildRecord::from_bytes(&bytes).expect("decode"),
        record
    );
}

#[test]
fn retire_record_round_trips() {
    let record = DocumentIndexRetireRecord {
        collection: "users".into(),
        field: "$.email".into(),
        owner: nodedb_physical::physical_plan::DocIndexOwner::Declared,
        fence: nodedb_physical::physical_plan::DocIndexFence {
            incarnation: nodedb_types::Hlc::new(5, 0),
            descriptor_version: 4,
        },
    };
    let bytes = record.to_bytes().expect("encode");
    assert_eq!(
        DocumentIndexRetireRecord::from_bytes(&bytes).expect("decode"),
        record
    );
}
