// SPDX-License-Identifier: BUSL-1.1

use super::*;
use nodedb_types::Value;

fn encode_flat(rows: &[Vec<u8>]) -> Vec<u8> {
    let mut flat = Vec::new();
    msgpack_scan::write_array_header(&mut flat, rows.len());
    for row in rows {
        flat.extend_from_slice(row);
    }
    flat
}

fn decode_flat_keys(flat: &[u8]) -> Vec<Vec<String>> {
    let mut out = Vec::new();
    crate::data::executor::response_codec::for_each_flat_row_in_context(
        flat,
        crate::data::executor::response_codec::RowContext::Flat,
        |r| {
            let keys = ObjectView::new(r)
                .expect("view")
                .fields()
                .map(|f| f.expect("field").0.to_owned())
                .collect();
            out.push(keys);
            Ok(())
        },
    )
    .expect("decode");
    out
}

#[test]
fn longest_prefix_preserves_dotted_fields_and_nested_qualifiers() {
    let sides = vec!["d".to_string(), "d.t".to_string(), "t".to_string()];
    assert_eq!(match_side_prefix("d.t.g", &sides), Some((1, "g")));
    assert_eq!(match_side_prefix("t.a.b", &sides), Some((2, "a.b")));
    assert_eq!(match_side_prefix("d.x", &sides), Some((0, "x")));
    assert_eq!(match_side_prefix("bare", &sides), None);
}

#[test]
fn single_owner_stays_bare_and_multi_owner_uses_internal_keys_with_masking() {
    let row1 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("t.id".into(), Value::Integer(1)),
        ("t.g".into(), Value::String("x".into())),
    ])))
    .expect("encode row1");
    let row2 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("t.id".into(), Value::Integer(2)),
        ("t.g".into(), Value::String("y".into())),
        ("r.id".into(), Value::Integer(20)),
        ("r.g".into(), Value::String("y".into())),
        ("r.name".into(), Value::String("Wy".into())),
    ])))
    .expect("encode row2");
    let mut sources = vec![
        GatheredSource::Collection("t".into()),
        GatheredSource::Collection("r".into()),
        GatheredSource::MergedJoin(vec!["t".into(), "r".into()]),
    ];
    let out = rekey_inline_if_merged(
        encode_flat(&[row1, row2]),
        &mut sources,
        &SideOrigins::default(),
    )
    .expect("rekey");
    let keys = decode_flat_keys(&out);
    assert_eq!(keys.len(), 2);

    assert!(keys[0].contains(&"\u{0}r0:id".to_string()), "{keys:?}");
    assert!(keys[0].contains(&"\u{0}r0:g".to_string()), "{keys:?}");
    assert!(keys[1].contains(&"name".to_string()), "{keys:?}");
    assert!(
        keys[1].iter().position(|k| k == "\u{0}r0:id")
            < keys[1].iter().position(|k| k == "\u{0}r1:id"),
        "first side precedes second: {keys:?}"
    );
    let has_internal_g = sources.iter().any(
        |s| matches!(s, GatheredSource::Renamed(r) if r.output == "\u{0}r0:g" && r.column == "g"),
    );
    let has_shown_g = sources
        .iter()
        .any(|s| matches!(s, GatheredSource::Renamed(r) if r.output == "g" && r.column == "g"));
    assert!(has_internal_g && has_shown_g, "{sources:?}");
    let has_single_name = sources.iter().any(
        |s| matches!(s, GatheredSource::Renamed(r) if r.output == "name" && r.column == "name"),
    );
    assert!(has_single_name, "{sources:?}");
}

#[test]
fn nested_internal_mark_is_stripped_before_applying_new_mark() {
    let row1 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("q.\u{0}0:g".into(), Value::String("x".into())),
        ("s.g".into(), Value::String("x".into())),
    ])))
    .expect("encode");
    let mut sources = vec![
        GatheredSource::Collection("q".into()),
        GatheredSource::Collection("s".into()),
        GatheredSource::MergedJoin(vec!["q".into(), "s".into()]),
    ];
    let out = rekey_inline_if_merged(encode_flat(&[row1]), &mut sources, &SideOrigins::default())
        .expect("rekey");
    let keys = decode_flat_keys(&out);
    assert!(keys[0].contains(&"\u{0}r0:g".to_string()), "{keys:?}");
    assert!(keys[0].contains(&"\u{0}r1:g".to_string()), "{keys:?}");
}

/// Regression: `SELECT * FROM (SELECT * FROM r xx LEFT JOIN (SELECT *, g AS m FROM t) d ON 1=1) o LEFT JOIN r yy ON 1=1`
/// must rewrite `d.m -> t.g` to `m -> t.g` so the outer join masks `o.m`.
#[test]
fn renamed_column_follows_single_owner_rekey() {
    let row1 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("xx.id".into(), Value::Integer(1)),
        ("d.g".into(), Value::String("SECRET1".into())),
        ("d.m".into(), Value::String("SECRET1".into())),
    ])))
    .expect("encode");
    let mut sources = vec![
        GatheredSource::Collection("r".into()),
        GatheredSource::Collection("t".into()),
        GatheredSource::Renamed(RenamedColumn {
            output: "d.m".into(),
            collection: "t".into(),
            column: "g".into(),
        }),
        GatheredSource::MergedJoin(vec!["xx".into(), "d".into()]),
    ];
    let out = rekey_inline_if_merged(encode_flat(&[row1]), &mut sources, &SideOrigins::default())
        .expect("rekey");
    let keys = decode_flat_keys(&out);
    assert!(keys[0].contains(&"m".to_string()), "{keys:?}");
    assert!(
        sources.iter().any(|s| matches!(
            s,
            GatheredSource::Renamed(r)
                if r.output == "m" && r.collection == "t" && r.column == "g"
        )),
        "d.m rename must follow re-key to m: {sources:?}"
    );
}

/// A duplicate column under a rename and a three-level nested key both rewrite
/// `Renamed.output` through the same owner map.
#[test]
fn renamed_column_follows_duplicate_and_nested_rekey() {
    let row1 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("xx.m".into(), Value::String("pub".into())),
        ("d.\u{0}0:m".into(), Value::String("SECRET1".into())),
    ])))
    .expect("encode");
    let mut sources = vec![
        GatheredSource::Collection("r".into()),
        GatheredSource::Collection("t".into()),
        GatheredSource::Renamed(RenamedColumn {
            output: "d.\u{0}0:m".into(),
            collection: "t".into(),
            column: "g".into(),
        }),
        GatheredSource::MergedJoin(vec!["xx".into(), "d".into()]),
    ];
    let _ = rekey_inline_if_merged(encode_flat(&[row1]), &mut sources, &SideOrigins::default())
        .expect("rekey");
    assert!(
        sources.iter().any(|s| matches!(
            s,
            GatheredSource::Renamed(r)
                if r.output == "\u{0}r1:m" && r.collection == "t" && r.column == "g"
        )),
        "d.\\u{{0}}0:m rename must follow re-key to \\u{{0}}1:m: {sources:?}"
    );
}

#[test]
fn renamed_column_follows_spill_rekey() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("rekey.frames");
    let row1 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("xx.id".into(), Value::Integer(1)),
        ("d.m".into(), Value::String("SECRET1".into())),
    ])))
    .expect("encode");
    let mut framed = Vec::new();
    framed.extend_from_slice(&(row1.len() as u32).to_le_bytes());
    framed.extend_from_slice(&row1);
    std::fs::write(&path, framed).expect("write");
    let mut sources = vec![
        GatheredSource::Collection("r".into()),
        GatheredSource::Collection("t".into()),
        GatheredSource::Renamed(RenamedColumn {
            output: "d.m".into(),
            collection: "t".into(),
            column: "g".into(),
        }),
        GatheredSource::MergedJoin(vec!["xx".into(), "d".into()]),
    ];
    rekey_spill_if_merged(&path, &mut sources, &SideOrigins::default()).expect("rekey spill");
    assert!(
        sources.iter().any(|s| matches!(
            s,
            GatheredSource::Renamed(r)
                if r.output == "m" && r.collection == "t" && r.column == "g"
        )),
        "spill re-key must update d.m rename to m: {sources:?}"
    );
}

#[test]
fn truncated_spill_frame_header_returns_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let path = dir.path().join("trunc.frames");
    std::fs::write(&path, [0x01u8, 0x02u8]).expect("write");
    let mut sources = vec![GatheredSource::MergedJoin(vec!["t".into(), "r".into()])];
    assert!(rekey_spill_if_merged(&path, &mut sources, &SideOrigins::default()).is_err());
}

/// R7: when side `t` belongs to `t_r7` and side `r` belongs to `r_r7`, each
/// re-keyed duplicate column records `Renamed` only against its own collection.
#[test]
fn rekeyed_duplicate_column_takes_only_its_own_side_collection() {
    let row1 = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("t.ssn".into(), Value::String("SECRET-T".into())),
        ("r.ssn".into(), Value::String("PUBLIC-R".into())),
    ])))
    .expect("encode");
    let mut sources = vec![
        GatheredSource::Collection("t_r7".into()),
        GatheredSource::Collection("r_r7".into()),
        GatheredSource::MergedJoin(vec!["t".into(), "r".into()]),
    ];
    let collections = HashMap::from([
        ("t".to_string(), "t_r7".to_string()),
        ("r".to_string(), "r_r7".to_string()),
    ]);
    let origins = SideOrigins {
        collections,
        masked: false,
    };
    let _ = rekey_inline_if_merged(encode_flat(&[row1]), &mut sources, &origins).expect("rekey");
    assert!(sources.iter().any(|s| matches!(
        s,
        GatheredSource::Renamed(r)
            if r.output == "\u{0}r0:ssn" && r.collection == "t_r7" && r.column == "ssn"
    )));
    assert!(sources.iter().any(|s| matches!(
        s,
        GatheredSource::Renamed(r)
            if r.output == "\u{0}r1:ssn" && r.collection == "r_r7" && r.column == "ssn"
    )));
    assert!(
        !sources.iter().any(|s| matches!(
            s,
            GatheredSource::Renamed(r) if r.output == "\u{0}r1:ssn" && r.collection == "t_r7"
        )),
        "r.ssn must not inherit t_r7 rule: {sources:?}"
    );
    assert!(
        !sources.iter().any(|s| matches!(
            s,
            GatheredSource::Renamed(r) if r.output == "ssn" && r.collection == "t_r7"
        )),
        "multi-owner ssn must not emit bare ssn entry: {sources:?}"
    );
}

/// The rows of a set operation are masked. A record of their renamed cells
/// would mask each cell a second time.
#[test]
fn rows_that_redaction_ran_on_record_no_renamed_cell() {
    let row = nodedb_types::value_to_msgpack(&Value::Object(HashMap::from([
        ("t.g".into(), Value::String("***".into())),
        ("r.name".into(), Value::Integer(1)),
    ])))
    .expect("encode");
    for (masked, renamed) in [(false, true), (true, false)] {
        let mut sources = vec![
            GatheredSource::Collection("t".into()),
            GatheredSource::MergedJoin(vec!["t".into(), "r".into()]),
        ];
        let origins = SideOrigins {
            masked,
            ..SideOrigins::default()
        };
        rekey_inline_if_merged(
            encode_flat(std::slice::from_ref(&row)),
            &mut sources,
            &origins,
        )
        .expect("rekey");
        let recorded = sources
            .iter()
            .any(|source| matches!(source, GatheredSource::Renamed(_)));
        assert_eq!(recorded, renamed, "masked: {masked}");
    }
}
