use std::borrow::Cow;

use super::parse::{find_qbc_long, find_qbc_short};
use super::{
    ExtractedValue, PathTrie, ScalarValue, extract_fields, scan_and_extract_range,
    scan_and_extract_range_str, scan_and_extract_stream, scan_and_extract_stream_str,
    validate_field_path, validate_json_object,
};
use crate::error::{Error, Result};

fn extract<'a>(doc: &'a [u8], paths: &[&str]) -> Result<Vec<Option<ExtractedValue<'a>>>> {
    let trie = PathTrie::new(paths);
    let mut out = vec![None; trie.field_count()];
    extract_fields(doc, &trie, &mut out)?;
    Ok(out)
}

#[test]
fn extracts_top_level_fields_and_borrows_unescaped_strings() {
    let doc = br#"{"id":"287947","title":"Shazam!","poster":"https://example.com/a.jpg","overview":"A long description that should be skipped quickly.","release_date":1553299200,"active":true,"deleted":false,"extra":null}"#;
    let out = extract(
        doc,
        &["id", "title", "release_date", "active", "deleted", "extra"],
    )
    .unwrap();

    assert_eq!(out[0], Some(ExtractedValue::Str(Cow::Borrowed("287947"))));
    assert_eq!(out[1], Some(ExtractedValue::Str(Cow::Borrowed("Shazam!"))));
    assert_eq!(out[2], Some(ExtractedValue::Int(1553299200)));
    assert_eq!(out[3], Some(ExtractedValue::Bool(true)));
    assert_eq!(out[4], Some(ExtractedValue::Bool(false)));
    assert_eq!(out[5], Some(ExtractedValue::Null));

    assert!(matches!(out[0], Some(ExtractedValue::Str(Cow::Borrowed(_)))));
    assert!(matches!(out[1], Some(ExtractedValue::Str(Cow::Borrowed(_)))));
}

#[test]
fn extracts_nested_dot_paths_and_skips_siblings() {
    let doc = br#"{
        "meta": {"ignored": [1, 2, {"deep": "value"}]},
        "user": {
            "name": "Ada",
            "profile": {"bio": "Skip this { } [ ] \"quoted\" string"},
            "address": {
                "street": "10 Downing",
                "city": "London",
                "zip": 10001
            },
            "extra_after_address": {"a": 1, "b": [true, false, null]}
        },
        "score": 98.5
    }"#;

    let out = extract(
        doc,
        &["user.name", "user.address.city", "user.address.zip", "score"],
    )
    .unwrap();
    assert_eq!(out[0], Some(ExtractedValue::Str(Cow::Borrowed("Ada"))));
    assert_eq!(out[1], Some(ExtractedValue::Str(Cow::Borrowed("London"))));
    assert_eq!(out[2], Some(ExtractedValue::Int(10001)));
    assert_eq!(out[3], Some(ExtractedValue::Float(98.5)));
}

#[test]
fn extracts_multivalued_scalar_arrays_and_preserves_three_state_presence() {
    let doc = br#"{
        "tags": ["action", "sci-fi", null, "escaped\nval"],
        "scores": [1, -2, 3.5, true, false],
        "empty": [],
        "only_nulls": [null, null],
        "explicit_null": null,
        "nested": {"items": ["a", "b"]}
    }"#;
    let out = extract(
        doc,
        &[
            "tags",
            "scores",
            "empty",
            "only_nulls",
            "explicit_null",
            "absent_field",
            "nested.items",
        ],
    )
    .unwrap();

    assert_eq!(
        out[0],
        Some(ExtractedValue::Array(vec![
            ScalarValue::Str(Cow::Borrowed("action")),
            ScalarValue::Str(Cow::Borrowed("sci-fi")),
            ScalarValue::Str(Cow::Owned("escaped\nval".to_string())),
        ]))
    );
    assert_eq!(
        out[1],
        Some(ExtractedValue::Array(vec![
            ScalarValue::Int(1),
            ScalarValue::Int(-2),
            ScalarValue::Float(3.5),
            ScalarValue::Bool(true),
            ScalarValue::Bool(false),
        ]))
    );
    // Empty array and null-only array are present non-null (`Array(vec![])`), distinct from
    // `Some(Null)` and `None` (missing).
    assert_eq!(out[2], Some(ExtractedValue::Array(Vec::new())));
    assert_eq!(out[3], Some(ExtractedValue::Array(Vec::new())));
    assert_eq!(out[4], Some(ExtractedValue::Null));
    assert_eq!(out[5], None);
    assert_eq!(
        out[6],
        Some(ExtractedValue::Array(vec![
            ScalarValue::Str(Cow::Borrowed("a")),
            ScalarValue::Str(Cow::Borrowed("b")),
        ]))
    );
}

#[test]
fn indexed_array_rejects_nested_containers_with_type_mismatch_and_malformed_with_invalid_json() {
    let err_obj = extract(br#"{"tags": ["ok", {"a": 1}]}"#, &["tags"]).unwrap_err();
    assert!(
        matches!(err_obj, Error::TypeMismatch { ref field, ref found, .. } if field == "tags" && found == "object"),
        "expected TypeMismatch for nested object in array, got {err_obj:?}"
    );

    let err_arr = extract(br#"{"tags": [[1, 2]]}"#, &["tags"]).unwrap_err();
    assert!(
        matches!(err_arr, Error::TypeMismatch { ref field, ref found, .. } if field == "tags" && found == "array"),
        "expected TypeMismatch for nested array in array, got {err_arr:?}"
    );

    // Malformed nested object inside an indexed array must still surface as `InvalidJson`.
    let err_bad = extract(br#"{"tags": [{"a": 1,}]}"#, &["tags"]).unwrap_err();
    assert!(matches!(err_bad, Error::InvalidJson(_)));

    // Unindexed arrays with arbitrary nested objects/arrays are valid and skipped cleanly.
    let ok = extract(br#"{"tags": [{"a": [1, 2]}], "id": 7}"#, &["id"]).unwrap();
    assert_eq!(ok[0], Some(ExtractedValue::Int(7)));
}

#[test]
fn unescapes_all_rfc8259_escapes_and_surrogate_pairs() {
    let doc = br#"{
        "basic": "quote:\" slash:\\ fwd:\/ bs:\b ff:\f nl:\n cr:\r tab:\t end",
        "bmp": "caf\u00e9 \u0041 \u2603 \u0000",
        "surrogates": "rocket:\uD83D\uDE80 clef:\uD834\uDD1E smile:\ud83d\ude00",
        "long_prefix_before_escape": "0123456789abcdef0123456789abcdef\n0123456789abcdef"
    }"#;

    let out = extract(
        doc,
        &["basic", "bmp", "surrogates", "long_prefix_before_escape"],
    )
    .unwrap();

    assert_eq!(
        out[0],
        Some(ExtractedValue::Str(Cow::Owned(
            "quote:\" slash:\\ fwd:/ bs:\x08 ff:\x0C nl:\n cr:\r tab:\t end".to_string()
        )))
    );
    assert_eq!(
        out[1],
        Some(ExtractedValue::Str(Cow::Owned("café A ☃ \0".to_string())))
    );
    assert_eq!(
        out[2],
        Some(ExtractedValue::Str(Cow::Owned(
            "rocket:🚀 clef:𝄞 smile:😀".to_string()
        )))
    );
    assert_eq!(
        out[3],
        Some(ExtractedValue::Str(Cow::Owned(
            "0123456789abcdef0123456789abcdef\n0123456789abcdef".to_string()
        )))
    );
}

#[test]
fn borrows_multibyte_utf8_strings_without_allocation() {
    let doc = "{\"title\":\"Captain Marvel’s Café — 東京 🚀\",\"n\":1}".as_bytes();
    let out = extract(doc, &["title", "n"]).unwrap();
    assert_eq!(
        out[0],
        Some(ExtractedValue::Str(Cow::Borrowed(
            "Captain Marvel’s Café — 東京 🚀"
        )))
    );
    assert!(matches!(out[0], Some(ExtractedValue::Str(Cow::Borrowed(_)))));
    assert_eq!(out[1], Some(ExtractedValue::Int(1)));
}

#[test]
fn parses_integers_boundaries_floats_exponents_and_overflow_fallback() {
    let doc = br#"{
        "zero": 0,
        "neg_zero": -0,
        "neg": -42,
        "i64_max": 9223372036854775807,
        "i64_min": -9223372036854775808,
        "overflow_pos": 9223372036854775808,
        "overflow_neg": -9223372036854775809,
        "huge_int": 184467440737095516160000,
        "frac": -12.345,
        "exp_pos": 1e10,
        "exp_neg": -2.5E-4,
        "exp_plus": 6.022e+23
    }"#;

    let out = extract(
        doc,
        &[
            "zero",
            "neg_zero",
            "neg",
            "i64_max",
            "i64_min",
            "overflow_pos",
            "overflow_neg",
            "huge_int",
            "frac",
            "exp_pos",
            "exp_neg",
            "exp_plus",
        ],
    )
    .unwrap();

    assert_eq!(out[0], Some(ExtractedValue::Int(0)));
    assert_eq!(out[1], Some(ExtractedValue::Int(0)));
    assert_eq!(out[2], Some(ExtractedValue::Int(-42)));
    assert_eq!(out[3], Some(ExtractedValue::Int(i64::MAX)));
    assert_eq!(out[4], Some(ExtractedValue::Int(i64::MIN)));
    assert_eq!(out[5], Some(ExtractedValue::Float(9223372036854775808.0)));
    assert_eq!(out[6], Some(ExtractedValue::Float(-9223372036854775809.0)));
    assert_eq!(
        out[7],
        Some(ExtractedValue::Float(184467440737095516160000.0))
    );
    assert_eq!(out[8], Some(ExtractedValue::Float(-12.345)));
    assert_eq!(out[9], Some(ExtractedValue::Float(1e10)));
    assert_eq!(out[10], Some(ExtractedValue::Float(-2.5e-4)));
    assert_eq!(out[11], Some(ExtractedValue::Float(6.022e23)));
}

#[test]
fn skips_complex_nested_structures_with_braces_and_escapes_in_strings() {
    let doc = br#"{
        "skip_obj": {
            "str_with_braces": "}}]]{{[[ \" } \" \\\" ] \\\\ \uD83D\uDE80 \u00e9",
            "nested_arr": [1, -2.5e3, true, false, null, {}, [], {"inner": ["[}", "{\"k\":\"v\"}"]}],
            "long_str": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa}}}}"
        },
        "skip_arr": [[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[[1]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]]],
        "target": "found_it"
    }"#;

    let out = extract(doc, &["target"]).unwrap();
    assert_eq!(out[0], Some(ExtractedValue::Str(Cow::Borrowed("found_it"))));
    validate_json_object(doc).unwrap();
}

#[test]
fn missing_fields_non_scalar_leaves_and_prefix_overlapping_paths() {
    let doc = br#"{"a": [1, 2, 3], "b": {"x": 1}, "c": "scalar"}"#;
    let out = extract(doc, &["a", "b", "c", "missing", "c.nested", "b.missing"]).unwrap();
    assert_eq!(
        out[0],
        Some(ExtractedValue::Array(vec![
            ScalarValue::Int(1),
            ScalarValue::Int(2),
            ScalarValue::Int(3),
        ]))
    );
    assert_eq!(out[1], None);
    assert_eq!(out[2], Some(ExtractedValue::Str(Cow::Borrowed("scalar"))));
    assert_eq!(out[3], None);
    assert_eq!(out[4], None);
    assert_eq!(out[5], None);

    let obj_doc = br#"{"user": {"name": "Grace", "extra": 1}, "id": 9}"#;
    let out_obj = extract(obj_doc, &["user", "user.name", "id"]).unwrap();
    assert_eq!(out_obj[0], None);
    assert_eq!(out_obj[1], Some(ExtractedValue::Str(Cow::Borrowed("Grace"))));
    assert_eq!(out_obj[2], Some(ExtractedValue::Int(9)));

    let scalar_doc = br#"{"user": "anon", "id": 9}"#;
    let out_scalar = extract(scalar_doc, &["user", "user.name", "id"]).unwrap();
    assert_eq!(
        out_scalar[0],
        Some(ExtractedValue::Str(Cow::Borrowed("anon")))
    );
    assert_eq!(out_scalar[1], None);
    assert_eq!(out_scalar[2], Some(ExtractedValue::Int(9)));
}

#[test]
fn duplicate_keys_use_last_key_wins_semantics() {
    let doc = br#"{"a": 1, "ignored": "ok", "a": 2}"#;
    assert_eq!(extract(doc, &["a"]).unwrap()[0], Some(ExtractedValue::Int(2)));

    let doc_null = br#"{"a": 1, "a": null}"#;
    assert_eq!(
        extract(doc_null, &["a"]).unwrap()[0],
        Some(ExtractedValue::Null)
    );

    let doc_arr = br#"{"a": 1, "a": [2, 3]}"#;
    assert_eq!(
        extract(doc_arr, &["a"]).unwrap()[0],
        Some(ExtractedValue::Array(vec![
            ScalarValue::Int(2),
            ScalarValue::Int(3),
        ]))
    );

    let doc_obj = br#"{"a": [2, 3], "a": {"k": 1}}"#;
    assert_eq!(extract(doc_obj, &["a"]).unwrap()[0], None);

    let doc3 = br#"{"user": {"name": "Alice", "age": 30}, "user": {"name": "Bob"}}"#;
    let out3 = extract(doc3, &["user.name", "user.age"]).unwrap();
    assert_eq!(out3[0], Some(ExtractedValue::Str(Cow::Borrowed("Bob"))));
    assert_eq!(out3[1], None);

    let doc4 = br#"{"user": {"name": "Alice"}, "user": null}"#;
    let out4 = extract(doc4, &["user", "user.name"]).unwrap();
    assert_eq!(out4[0], Some(ExtractedValue::Null));
    assert_eq!(out4[1], None);
}

#[test]
fn handles_escaped_keys_reused_output_buffer_and_duplicate_paths() {
    let trie = PathTrie::new(&[
        "title".to_string(),
        "title".to_string(),
        "count".to_string(),
    ]);
    assert_eq!(trie.field_count(), 3);
    assert_eq!(trie.field_name(2), Some("count"));
    let mut out = vec![None; trie.field_count()];

    let doc1 = br#"{"tit\u006ce": "First", "count": 10}"#;
    extract_fields(doc1, &trie, &mut out).unwrap();
    assert_eq!(out[0], Some(ExtractedValue::Str(Cow::Borrowed("First"))));
    assert_eq!(out[1], Some(ExtractedValue::Str(Cow::Borrowed("First"))));
    assert_eq!(out[2], Some(ExtractedValue::Int(10)));

    let doc2 = br#"{"title": "Second"}"#;
    extract_fields(doc2, &trie, &mut out).unwrap();
    assert_eq!(out[0], Some(ExtractedValue::Str(Cow::Borrowed("Second"))));
    assert_eq!(out[1], Some(ExtractedValue::Str(Cow::Borrowed("Second"))));
    assert_eq!(out[2], None);
}

#[test]
fn handles_empty_object_empty_trie_long_keys_and_large_child_sets() {
    let out = extract(br#"{}"#, &["a", "b"]).unwrap();
    assert_eq!(out, vec![None, None]);
    validate_json_object(br#"{}"#).unwrap();
    validate_json_object(b"  { \n\t }  ").unwrap();

    let empty_trie = PathTrie::new(&[] as &[&str]);
    assert_eq!(empty_trie.field_count(), 0);
    let mut empty_out = Vec::new();
    extract_fields(br#"{"a": 1}"#, &empty_trie, &mut empty_out).unwrap();
    assert!(extract_fields(br#"{"a": 1,}"#, &empty_trie, &mut empty_out).is_err());

    let long_key = "k".repeat(70);
    let long_doc = format!(r#"{{"short":1,"{long_key}":99}}"#);
    let long_trie = PathTrie::new(&[long_key.as_str()]);
    let mut long_out = vec![None; 1];
    extract_fields(long_doc.as_bytes(), &long_trie, &mut long_out).unwrap();
    assert_eq!(long_out[0], Some(ExtractedValue::Int(99)));

    let names: Vec<String> = (0..25).map(|i| format!("field_{i:02}")).collect();
    let trie = PathTrie::new(&names);
    let mut out = vec![None; trie.field_count()];
    let doc = br#"{"field_00": 0, "field_12": 12, "field_24": 24, "unindexed": "x"}"#;
    extract_fields(doc, &trie, &mut out).unwrap();
    assert_eq!(out[0], Some(ExtractedValue::Int(0)));
    assert_eq!(out[12], Some(ExtractedValue::Int(12)));
    assert_eq!(out[24], Some(ExtractedValue::Int(24)));
    assert_eq!(out[1], None);
}

#[test]
fn rejects_all_strict_rfc8259_malformed_json_probes() {
    let probes: &[(&str, &[u8])] = &[
        ("trailing_comma_after_indexed_field", br#"{"x":1,}"#),
        ("unindexed_invalid_escape_q", br#"{"x":1,"u":"\q"}"#),
        ("indexed_invalid_escape_q", br#"{"x":"\q"}"#),
        ("unindexed_lone_high_surrogate", br#"{"x":1,"u":"\uD800"}"#),
        ("unindexed_lone_low_surrogate", br#"{"x":1,"u":"\uDC00"}"#),
        ("unindexed_bad_surrogate_pair", br#"{"x":1,"u":"\uD83D\u0041"}"#),
        ("unindexed_bad_hex_escape", br#"{"x":1,"u":"\u123G"}"#),
        ("unindexed_raw_ctrl_0x01", b"{\"x\":1,\"u\":\"hi\x01lo\"}"),
        ("unindexed_raw_newline", b"{\"x\":1,\"u\":\"hi\nlo\"}"),
        ("trailing_garbage_after_object", br#"{"x":1} garbage"#),
        ("extra_closing_brace", br#"{"x":1}}"#),
        ("unindexed_leading_zero", br#"{"x":1,"n":01}"#),
        ("unindexed_neg_leading_zero", br#"{"x":1,"n":-01}"#),
        ("unindexed_leading_plus", br#"{"x":1,"n":+1}"#),
        ("unindexed_trailing_dot", br#"{"x":1,"n":1.}"#),
        ("unindexed_leading_dot", br#"{"x":1,"n":.5}"#),
        ("unindexed_empty_exp", br#"{"x":1,"n":1e}"#),
        ("unindexed_plus_only_exp", br#"{"x":1,"n":1e+}"#),
        ("unindexed_nan_literal", br#"{"x":1,"n":NaN}"#),
        ("unindexed_infinity_literal", br#"{"x":1,"n":Infinity}"#),
        ("indexed_float_overflow_1e309", br#"{"x":1e309}"#),
        ("indexed_neg_float_overflow", br#"{"x":-1e309}"#),
        ("unindexed_float_overflow_1e309", br#"{"x":1,"n":1e309}"#),
        ("unindexed_neg_float_overflow", br#"{"x":1,"n":-1e400}"#),
        ("unindexed_array_trailing_comma", br#"{"x":1,"a":[1,]}"#),
        ("indexed_array_trailing_comma", br#"{"x":[1,]}"#),
        ("indexed_array_missing_comma", br#"{"x":[1 2]}"#),
        ("indexed_array_leading_comma", br#"{"x":[,1]}"#),
        ("indexed_array_bad_escape", br#"{"x":["\q"]}"#),
        ("indexed_array_bad_number", br#"{"x":[01]}"#),
        ("indexed_array_unterminated", br#"{"x":[1"#),
        ("unindexed_nested_obj_trailing_comma", br#"{"x":1,"o":{"k":2,}}"#),
        ("missing_comma_between_members", br#"{"x":1 "b":2}"#),
        ("unquoted_object_key", br#"{"x":1, b:2}"#),
        ("unquoted_root_key", br#"{x:1}"#),
        ("missing_colon", br#"{"x":1,"b" 2}"#),
        ("duplicate_comma", br#"{"x":1,,"b":2}"#),
        ("mismatched_nested_bracket", br#"{"x":1,"a":[1,2}}"#),
        ("truncated_string", br#"{"x":1,"s":"unterminated"#),
        ("truncated_object", br#"{"x":1,"o":{"k":2"#),
        ("invalid_utf8_in_unindexed_string", b"{\"x\":1,\"u\":\"\xff\"}"),
        ("invalid_utf8_in_indexed_string", b"{\"x\":\"\xfe\"}"),
        ("invalid_escape_in_unindexed_key", br#"{"x":1,"bad\q":2}"#),
        ("indexed_number_trailing_alpha", br#"{"x":123abc}"#),
        ("indexed_literal_trailing_digit", br#"{"x":true1}"#),
    ];

    let trie = PathTrie::new(&["x"]);
    let mut out = vec![None; 1];

    for &(name, raw) in probes {
        assert!(
            matches!(extract_fields(raw, &trie, &mut out), Err(Error::InvalidJson(_))),
            "extract_fields accepted malformed probe '{name}'"
        );
        assert!(
            matches!(validate_json_object(raw), Err(Error::InvalidJson(_))),
            "validate_json_object accepted malformed probe '{name}'"
        );

        let mut arr = Vec::with_capacity(raw.len() + 2);
        arr.push(b'[');
        arr.extend_from_slice(raw);
        arr.push(b']');
        assert!(
            scan_and_extract_stream(&arr, &trie, |_, _, _| Ok(())).is_err(),
            "scan_and_extract_stream (array) accepted malformed probe '{name}'"
        );
        assert!(
            scan_and_extract_range(&arr, 1, arr.len(), true, &trie, |_, _, _| Ok(())).is_err(),
            "scan_and_extract_range (array) accepted malformed probe '{name}'"
        );
        assert!(
            scan_and_extract_stream(raw, &trie, |_, _, _| Ok(())).is_err(),
            "scan_and_extract_stream (ndjson) accepted malformed probe '{name}'"
        );
        assert!(
            scan_and_extract_range(raw, 0, raw.len(), false, &trie, |_, _, _| Ok(())).is_err(),
            "scan_and_extract_range (ndjson) accepted malformed probe '{name}'"
        );
    }

    let trie2 = PathTrie::new(&["a", "b"]);
    let mut tiny = vec![None; 1];
    assert!(matches!(
        extract_fields(br#"{"a": 1}"#, &trie2, &mut tiny),
        Err(Error::InvalidQuery(_))
    ));
    assert!(extract(b"", &["a"]).is_err());
    assert!(extract(b"[1, 2]", &["a"]).is_err());
}

#[test]
fn stream_and_range_match_extract_on_arrays_ndjson_and_str_entry_points() {
    let array_input = r#"[
        {"id":"1","title":"Shazam!","genres":["action","comedy"],"release_date":1553299200,"extra":[1,2,{"k":"}"}]},
        {"id":"2","user":{"address":{"city":"Tokyo"}},"title":"Escaped\nTitle","genres":[]},
        {"title":"MissingId","release_date":-50,"genres":null,"user":{"address":{"city":"Paris","zip":75001}}}
    ]"#;
    let bytes = array_input.as_bytes();
    let trie = PathTrie::new(&["id", "title", "release_date", "user.address.city", "genres"]);

    let mut streamed_bytes = Vec::new();
    scan_and_extract_stream(bytes, &trie, |s, e, vals| {
        streamed_bytes.push((s, e, vals.iter_mut().map(Option::take).collect::<Vec<_>>()));
        Ok(())
    })
    .unwrap();

    let mut streamed_str = Vec::new();
    scan_and_extract_stream_str(array_input, &trie, |s, e, vals| {
        streamed_str.push((s, e, vals.iter_mut().map(Option::take).collect::<Vec<_>>()));
        Ok(())
    })
    .unwrap();
    assert_eq!(streamed_bytes, streamed_str);
    assert_eq!(streamed_bytes.len(), 3);

    // Split across boundaries with `scan_and_extract_range_str` + mid-doc crossing.
    let starts = [streamed_bytes[0].0, streamed_bytes[1].0, bytes.len()];
    let mut ranged = Vec::new();
    for w in starts.windows(2) {
        scan_and_extract_range_str(array_input, w[0], w[1], true, &trie, |s, e, vals| {
            ranged.push((s, e, vals.iter_mut().map(Option::take).collect::<Vec<_>>()));
            Ok(())
        })
        .unwrap();
    }
    assert_eq!(ranged, streamed_bytes);

    // Verify 3-state presence on genres across the 3 docs.
    assert_eq!(
        streamed_bytes[0].2[4],
        Some(ExtractedValue::Array(vec![
            ScalarValue::Str(Cow::Borrowed("action")),
            ScalarValue::Str(Cow::Borrowed("comedy")),
        ]))
    );
    assert_eq!(streamed_bytes[1].2[4], Some(ExtractedValue::Array(Vec::new())));
    assert_eq!(streamed_bytes[2].2[4], Some(ExtractedValue::Null));

    // NDJSON & callback error propagation.
    let ndjson = "{\"id\":\"10\"}\n{\"id\":\"20\"}\n";
    let simple = PathTrie::new(&["id"]);
    let err = scan_and_extract_stream_str(ndjson, &simple, |_, _, _| {
        Err(Error::InvalidQuery("stop".into()))
    });
    assert!(matches!(err, Err(Error::InvalidQuery(_))));
}

#[test]
fn swar_scanners_match_scalar_across_all_bytes_and_alignments() {
    for byte in 0u8..=255 {
        for pos in 0..24 {
            let mut buf = vec![b'a'; 32];
            buf[pos] = byte;
            if pos > 0 {
                buf[pos - 1] = 0xE2;
            }
            let want_qbc = buf
                .iter()
                .position(|&b| b == b'"' || b == b'\\' || b < 0x20);
            assert_eq!(find_qbc_long(&buf, 0), want_qbc);
            assert_eq!(find_qbc_short(&buf, 0), want_qbc);
        }
    }
}

#[test]
fn validate_field_path_rejects_empty_and_malformed_dot_segments() {
    for valid in ["id", "title", "user.name", "a.b.c.d"] {
        assert!(validate_field_path(valid).is_ok(), "should accept '{valid}'");
    }
    for invalid in ["", ".", "..", ".a", "a.", "a..b", ".a..b.", "a.b."] {
        assert!(
            matches!(validate_field_path(invalid), Err(Error::InvalidSchema(_))),
            "should reject '{invalid}'"
        );
        assert!(matches!(
            PathTrie::try_new(&[invalid]),
            Err(Error::InvalidSchema(_))
        ));
    }
    assert!(PathTrie::try_new(&["title", "user.address.city"]).is_ok());
}
