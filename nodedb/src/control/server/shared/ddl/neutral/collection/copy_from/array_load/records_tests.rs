use super::*;

fn records(src: &str, format: CopyStdinFormat, delimiter: char) -> Vec<Vec<Option<String>>> {
    let mut reader = RecordReader::new(src, format, delimiter, 1).expect("reader");
    let mut out = Vec::new();
    let mut fields = Fields::new();
    while reader.next_into(&mut fields).expect("record") {
        out.push(
            fields
                .iter()
                .map(|f| f.as_ref().map(|s| s.to_string()))
                .collect(),
        );
    }
    out
}

fn s(v: &str) -> Option<String> {
    Some(v.to_string())
}

#[test]
fn csv_splits_quotes_and_nulls() {
    let got = records(
        "1,\"a,b\",\n2,\"say \"\"hi\"\"\",\"\"\r\n",
        CopyStdinFormat::Csv,
        ',',
    );
    assert_eq!(
        got,
        vec![
            vec![s("1"), s("a,b"), None],
            vec![s("2"), s("say \"hi\""), s("")],
        ]
    );
}

#[test]
fn csv_quoted_field_spans_lines() {
    let got = records("1,\"x\ny\"\n2,z", CopyStdinFormat::Csv, ',');
    assert_eq!(got, vec![vec![s("1"), s("x\ny")], vec![s("2"), s("z")]]);
}

#[test]
fn csv_unterminated_quote_is_refused() {
    let mut reader = RecordReader::new("1,\"x", CopyStdinFormat::Csv, ',', 1).expect("reader");
    let mut fields = Fields::new();
    let err = reader.next_into(&mut fields).expect_err("unterminated");
    assert_eq!(err.sqlstate, "22P02");
}

#[test]
fn text_decodes_escapes_and_null_marker() {
    let got = records(
        "1\t\\N\ta\\tb\n2\t\\\\\t\\x41\\101\n\\.\n9\t9\t9",
        CopyStdinFormat::Text,
        '\t',
    );
    assert_eq!(
        got,
        vec![
            vec![s("1"), None, s("a\tb")],
            vec![s("2"), s("\\"), s("AA")],
        ]
    );
}

#[test]
fn empty_lines_are_skipped_and_counted() {
    let mut reader = RecordReader::new("a\n\nb\n", CopyStdinFormat::Text, '\t', 1).expect("reader");
    let mut fields = Fields::new();
    assert!(reader.next_into(&mut fields).expect("first"));
    assert!(reader.next_into(&mut fields).expect("second"));
    assert_eq!(reader.record_no(), 3);
    assert_eq!(fields, vec![Some(Cow::Borrowed("b"))]);
    assert!(!reader.next_into(&mut fields).expect("end"));
}

#[test]
fn a_quote_delimiter_is_refused() {
    assert!(RecordReader::new("", CopyStdinFormat::Csv, '"', 1).is_err());
}

#[test]
fn record_numbers_continue_from_the_first_record_number() {
    let mut reader = RecordReader::new("a\nb\n", CopyStdinFormat::Text, '\t', 41).expect("reader");
    let mut fields = Fields::new();
    assert!(reader.next_into(&mut fields).expect("first"));
    assert_eq!(reader.record_no(), 41);
    assert!(reader.next_into(&mut fields).expect("second"));
    assert_eq!(reader.record_no(), 42);
}

#[test]
fn the_end_marker_is_reported() {
    let mut reader =
        RecordReader::new("a\n\\.\nb\n", CopyStdinFormat::Text, '\t', 1).expect("reader");
    let mut fields = Fields::new();
    assert!(reader.next_into(&mut fields).expect("first"));
    assert!(!reader.next_into(&mut fields).expect("end"));
    assert!(reader.at_end_marker());
}

/// Every record end of `src`, scanned in slices of `step` bytes.
fn ends(src: &str, format: CopyStdinFormat, step: usize) -> Vec<usize> {
    let mut boundary = RecordBoundary::new(format, ',');
    let bytes = src.as_bytes();
    let mut out = Vec::new();
    let mut at = 0;
    while at < bytes.len() {
        let stop = (at + step).min(bytes.len());
        let mut from = at;
        while let Some(end) = boundary.scan(&bytes[from..stop], true) {
            out.push(from + end);
            from += end;
        }
        at = stop;
    }
    out
}

#[test]
fn csv_boundaries_skip_line_breaks_in_quoted_fields() {
    let src = "1,\"a\nb\"\n2,\"say \"\"hi\"\"\"\n3,x\"y\n";
    let whole = ends(src, CopyStdinFormat::Csv, src.len());
    assert_eq!(whole, vec![8, 23, 29]);
    for step in 1..src.len() {
        assert_eq!(ends(src, CopyStdinFormat::Csv, step), whole, "step {step}");
    }
}

#[test]
fn text_boundaries_are_line_breaks() {
    assert_eq!(ends("a\"\nb\n", CopyStdinFormat::Text, 2), vec![3, 5]);
}

#[test]
fn a_last_scan_reports_the_last_record_end() {
    let mut boundary = RecordBoundary::new(CopyStdinFormat::Csv, ',');
    assert_eq!(boundary.scan(b"1,a\n2,b\n3,\"c", false), Some(8));
    assert_eq!(boundary.scan(b"\nd\"\n", false), Some(4));
}
