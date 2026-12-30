use super::spans::*;
use super::swar::*;

fn reference_escaped(bytes: &[u8]) -> Vec<bool> {
    let mut out = vec![false; bytes.len()];
    let mut esc = false;
    for (i, &b) in bytes.iter().enumerate() {
        out[i] = esc;
        if esc {
            esc = false;
        } else if b == b'\\' {
            esc = true;
        }
    }
    out
}

#[test]
fn swar_classify_matches_scalar_for_all_256_byte_values() {
    for base in (0..=255u8).step_by(64) {
        let mut block = [0u8; 64];
        for (i, slot) in block.iter_mut().enumerate() {
            *slot = base.wrapping_add(i as u8);
        }
        let m = classify_block_64(&block);
        let swar = classify_block_64_swar(&block);
        assert_eq!(m.quotes, swar.quotes);
        assert_eq!(m.backslashes, swar.backslashes);
        assert_eq!(m.opens, swar.opens);
        assert_eq!(m.closes, swar.closes);
        for (i, &b) in block.iter().enumerate() {
            let bit = 1u64 << i;
            assert_eq!((m.quotes & bit) != 0, b == b'"', "quote mismatch for 0x{b:02x}");
            assert_eq!(
                (m.backslashes & bit) != 0,
                b == b'\\',
                "backslash mismatch for 0x{b:02x}"
            );
            assert_eq!(
                (m.opens & bit) != 0,
                b == b'{' || b == b'[',
                "open mismatch for 0x{b:02x}"
            );
            assert_eq!(
                (m.closes & bit) != 0,
                b == b'}' || b == b']',
                "close mismatch for 0x{b:02x}"
            );
        }
    }
}

#[test]
fn escaped_mask_matches_reference_across_block_boundaries() {
    let cases: Vec<Vec<u8>> = vec![
        br#"\"hello\\""#.to_vec(),
        br#"\\\"a\\\\"b\\\\\"c"#.to_vec(),
        vec![b'\\'; 130],
        {
            let mut v = vec![b'a'; 63];
            v.push(b'\\');
            v.push(b'"');
            v.extend_from_slice(&[b'\\'; 64]);
            v.push(b'"');
            v
        },
        {
            let mut v = vec![b'a'; 62];
            v.push(b'\\');
            v.push(b'\\');
            v.push(b'"');
            v.push(b'\\');
            v
        },
    ];

    for case in cases {
        let expected = reference_escaped(&case);
        let mut prev_esc = 0u64;
        let mut pos = 0;
        while pos < case.len() {
            let end = (pos + 64).min(case.len());
            let m = classify_tail(&case[pos..end]);
            let (esc_mask, next_esc) = compute_escaped_mask(m.backslashes, prev_esc);
            prev_esc = next_esc;
            for i in 0..(end - pos) {
                let got = ((esc_mask >> i) & 1) != 0;
                assert_eq!(got, expected[pos + i], "mismatch at byte {}", pos + i);
            }
            pos = end;
        }
    }
}

#[test]
fn scans_array_and_ndjson_with_braces_inside_strings() {
    let input = br#"[
        {"id":"1","text":"hello { } [ ] \"quoted }\" \\"},
        {"id":"2","nested":{"a":[1,2,{"b":"}"}]}}
    ]"#;
    let spans = scan_document_spans(input).unwrap();
    assert_eq!(spans.len(), 2);
    assert!(
        std::str::from_utf8(&input[spans[0].0..spans[0].1])
            .unwrap()
            .starts_with(r#"{"id":"1""#)
    );
    assert!(
        std::str::from_utf8(&input[spans[1].0..spans[1].1])
            .unwrap()
            .starts_with(r#"{"id":"2""#)
    );

    let ndjson = b"{\"a\":1}\n{\"a\":2,\"s\":\"{\\\"}\"}\n";
    let spans2 = scan_document_spans(ndjson).unwrap();
    assert_eq!(spans2.len(), 2);
    assert_eq!(&ndjson[spans2[0].0..spans2[0].1], b"{\"a\":1}");
    assert_eq!(
        &ndjson[spans2[1].0..spans2[1].1],
        b"{\"a\":2,\"s\":\"{\\\"}\"}"
    );
}

#[test]
fn parallel_scan_matches_single_threaded_on_large_array() {
    let mut buf = Vec::with_capacity(400_000);
    buf.push(b'[');
    for i in 0..4000 {
        if i > 0 {
            buf.push(b',');
        }
        let item = format!(
            r#"{{"id":"{i}","msg":"value {{ with }} \"escapes\" \\\\ and [brackets] {i}","n":{i}}}"#
        );
        buf.extend_from_slice(item.as_bytes());
    }
    buf.push(b']');
    assert!(buf.len() >= PARALLEL_THRESHOLD);

    let spans = scan_document_spans(&buf).unwrap();
    assert_eq!(spans.len(), 4000);
    assert_eq!(&buf[spans[0].0..spans[0].0 + 9], br#"{"id":"0""#);
    assert_eq!(&buf[spans[3999].0..spans[3999].0 + 12], br#"{"id":"3999""#);
}

#[test]
fn rejects_unterminated_string_and_unbalanced_braces() {
    assert!(scan_document_spans(br#"[{"a": "unterminated}]"#).is_err());
    assert!(scan_document_spans(br#"[{"a": 1}"#).is_err());
    assert!(scan_document_spans(br#"123"#).is_err());
    assert!(scan_document_spans(b"   \n\t  ").unwrap().is_empty());
    assert!(scan_document_spans(b"[[} {]]").is_err());
    assert!(scan_document_spans(b"{}} {").is_err());
}

#[test]
fn parallel_scan_rejects_inverted_spans_and_negative_depth() {
    let mut inverted = vec![b' '; PARALLEL_THRESHOLD + 64];
    inverted[0..7].copy_from_slice(b"[[} {]]");
    assert!(scan_document_spans(&inverted).is_err());

    let mut neg_depth = vec![b' '; PARALLEL_THRESHOLD + 64];
    neg_depth[0..5].copy_from_slice(b"{}} {");
    assert!(scan_document_spans(&neg_depth).is_err());
}

#[test]
fn find_parallel_chunk_starts_finds_valid_top_level_object_boundaries() {
    let mut buf = Vec::with_capacity(400_000);
    buf.push(b'[');
    for i in 0..4000 {
        if i > 0 {
            buf.push(b',');
        }
        let item = format!(
            r#"{{"id":"{i}","msg":"value {{ with }} \"escapes\" \\\\ and [brackets] {i}","n":{i}}}"#
        );
        buf.extend_from_slice(item.as_bytes());
    }
    buf.push(b']');
    assert!(buf.len() >= PARALLEL_THRESHOLD);

    let all_spans = scan_document_spans(&buf).unwrap();
    let (is_array, chunk_starts) = find_parallel_chunk_starts(&buf, 4).unwrap();
    assert!(is_array);
    assert!(chunk_starts.len() >= 2);
    assert_eq!(chunk_starts[0], all_spans[0].0);

    let mut span_start_set: crate::ds::FlatSet<usize> =
        crate::ds::FlatSet::with_capacity(all_spans.len());
    for &(s, _) in &all_spans {
        span_start_set.insert(s);
    }
    for w in chunk_starts.windows(2) {
        assert!(w[0] < w[1]);
    }
    for &s in &chunk_starts {
        assert!(span_start_set.contains(&s), "chunk start {s} is not a top-level doc start");
        assert_eq!(buf[s], b'{');
    }

    // Empty array and empty input.
    assert_eq!(find_parallel_chunk_starts(b"  []  ", 4).unwrap(), (true, vec![]));
    assert_eq!(find_parallel_chunk_starts(b"   ", 4).unwrap(), (false, vec![]));

    // Single huge doc spanning > PARALLEL_THRESHOLD produces exactly 1 chunk start.
    let mut huge = Vec::with_capacity(PARALLEL_THRESHOLD + 2048);
    huge.extend_from_slice(br#"[{"id":"big","pad":""#);
    huge.resize(PARALLEL_THRESHOLD + 1024, b'x');
    huge.extend_from_slice(br#""}]"#);
    let (is_arr, huge_starts) = find_parallel_chunk_starts(&huge, 4).unwrap();
    assert!(is_arr);
    assert_eq!(huge_starts, vec![1]);
}
