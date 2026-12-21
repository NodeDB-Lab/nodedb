use super::*;

#[test]
fn each_failure_maps_to_its_sqlstate() {
    let name = || "https://h.example/a.tif".to_string();
    assert_eq!(
        FetchError::Changed {
            source_name: name(),
            what: "ETag".into()
        }
        .sqlstate(),
        "55000"
    );
    assert_eq!(
        FetchError::RangeIgnored {
            source_name: name(),
            status: 200
        }
        .sqlstate(),
        "0A000"
    );
    assert_eq!(
        FetchError::Egress {
            source_name: name(),
            error: EgressError::IpLiteral
        }
        .sqlstate(),
        "42501"
    );
}
