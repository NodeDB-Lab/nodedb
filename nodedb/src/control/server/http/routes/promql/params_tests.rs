use super::*;

fn params(query: &str) -> PromParams {
    PromParams::from_request(Some(query), &HeaderMap::new(), &[]).unwrap()
}

#[test]
fn repeated_keys_and_escapes_decode() {
    let p = params("match%5B%5D=up%7Bjob%3D%22a+b%22%7D&match[]=down&time=1.5");
    assert_eq!(p.all("match[]"), vec!["up{job=\"a b\"}", "down"]);
    assert_eq!(p.time_ms("time").unwrap(), Some(1500));
}

#[test]
fn form_body_is_read_on_post() {
    let mut headers = HeaderMap::new();
    headers.insert(
        axum::http::header::CONTENT_TYPE,
        "application/x-www-form-urlencoded".parse().unwrap(),
    );
    let p = PromParams::from_request(None, &headers, b"query=up&time=2").unwrap();
    assert_eq!(p.required("query").unwrap(), "up");
    assert_eq!(p.time_ms("time").unwrap(), Some(2000));
}

#[test]
fn rfc3339_time_with_offset_parses() {
    assert_eq!(parse_time_ms("1970-01-01T01:00:00+01:00"), Some(0));
    assert_eq!(parse_time_ms("1970-01-01T00:00:01.250Z"), Some(1250));
    assert_eq!(parse_time_ms("not a time"), None);
    assert_eq!(parse_time_ms("NaN"), None);
}

#[test]
fn bad_input_is_an_error() {
    assert!(PromParams::from_request(Some("a=%zz"), &HeaderMap::new(), &[]).is_err());
    assert!(params("time=x").time_ms("time").is_err());
    assert!(params("").required("query").is_err());
}
