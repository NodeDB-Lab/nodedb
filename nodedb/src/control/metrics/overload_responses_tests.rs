use super::*;

#[test]
fn each_protocol_counts_apart() {
    let responses = OverloadResponses::new();
    responses.record(OverloadProtocol::Http);
    responses.record(OverloadProtocol::Http);
    responses.record(OverloadProtocol::Resp);

    assert_eq!(responses.sent(OverloadProtocol::Pgwire), 0);
    assert_eq!(responses.sent(OverloadProtocol::Native), 0);
    assert_eq!(responses.sent(OverloadProtocol::Http), 2);
    assert_eq!(responses.sent(OverloadProtocol::Resp), 1);
}

#[test]
fn exposition_has_one_series_per_protocol() {
    let responses = OverloadResponses::new();
    responses.record(OverloadProtocol::Native);
    let mut out = String::new();
    responses.write_prometheus(&mut out);

    assert!(
        out.contains("# TYPE nodedb_server_overload_responses_total counter"),
        "{out}"
    );
    for (label, count) in [("pgwire", 0), ("native", 1), ("http", 0), ("resp", 0)] {
        let series =
            format!(r#"nodedb_server_overload_responses_total{{protocol="{label}"}} {count}"#);
        assert!(out.contains(&series), "{out}");
    }
    assert_eq!(
        out.lines().count(),
        2 + OverloadProtocol::ALL.len(),
        "{out}"
    );
}
