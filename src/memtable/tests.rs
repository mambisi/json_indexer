//! Unit and multi-threaded concurrency stress tests for [`crate::memtable`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread;

use crate::error::Error;
use crate::extract::ExtractedValue;
use crate::format::{CompositeRangeOp, CompositeVal, FieldTable, FieldType, SstableView};
use crate::fulltext::FullTextView;
use crate::num::NumberKey;
use crate::query::{Op, QueryValue};

use super::{CompositeIndexSpec, FieldKey, MemTable, MemTableFieldSpec, SkipList, StringKey};

#[test]
fn skiplist_basic_ordering_duplicates_ranges_min_max_and_keyset() {
    let list: SkipList<i64> = SkipList::new();
    assert!(list.is_empty());
    assert!(list.min_entry().is_none());
    assert!(list.max_entry().is_none());

    assert!(list.insert(30, 1).unwrap());
    assert!(list.insert(10, 2).unwrap());
    assert!(list.insert(20, 3).unwrap());
    assert!(list.insert(20, 1).unwrap());
    assert!(list.insert(20, 4).unwrap());
    assert!(!list.insert(20, 3).unwrap());

    assert_eq!(list.len(), 5);
    assert_eq!(list.min_entry(), Some((&10, 2)));
    assert_eq!(list.max_entry(), Some((&30, 1)));
    assert!(list.contains(&20, 1));
    assert!(!list.contains(&20, 99));

    let all: Vec<(i64, u32)> = list.iter().map(|(&k, id)| (k, id)).collect();
    assert_eq!(all, vec![(10, 2), (20, 1), (20, 3), (20, 4), (30, 1)]);

    assert_eq!(list.eq(&20), vec![1, 3, 4]);
    assert_eq!(list.ne(&20), vec![2, 1]);
    assert_eq!(list.lt(&20), vec![2]);
    assert_eq!(list.lte(&20), vec![2, 1, 3, 4]);
    assert_eq!(list.gt(&20), vec![1]);
    assert_eq!(list.gte(&20), vec![1, 3, 4, 1]);
    assert_eq!(list.between(&15, &25), vec![1, 3, 4]);
    assert_eq!(list.between(&30, &10), Vec::<u32>::new());

    // Keyset seek strictly after (20, 1) -> yields (20, 3), (20, 4), (30, 1).
    let mut after = Vec::new();
    list.for_each_from_keyset_asc(|k| k.cmp(&20), 1, |&k, id| after.push((k, id)));
    assert_eq!(after, vec![(20, 3), (20, 4), (30, 1)]);
}

#[test]
fn skiplist_crosses_multiple_arena_pages() {
    let list: SkipList<i64> = SkipList::new();
    let n = 3_000i64;
    for i in 0..n {
        let key = (i * 7919) % n;
        assert!(list.insert(key, i as u32).unwrap());
    }
    assert_eq!(list.len(), n as usize);
    assert!(list.max_height() >= 3);
    assert_eq!(list.min_entry().map(|(&k, _)| k), Some(0));
    assert_eq!(list.max_entry().map(|(&k, _)| k), Some(n - 1));

    let collected: Vec<i64> = list.iter().map(|(&k, _)| k).collect();
    assert_eq!(collected.len(), n as usize);
    for (idx, &k) in collected.iter().enumerate() {
        assert_eq!(k, idx as i64);
    }
}

#[test]
fn skiplist_string_key_shared_prefix_ilike_and_contains() {
    let list: SkipList<StringKey> = SkipList::new();
    let names = [
        "Jumanji: Welcome to the Jungle",
        "jumanji",
        "JUMANJI: The Next Level",
        "Avatar",
        "Café Royal",
    ];
    for (i, s) in names.iter().enumerate() {
        list.insert(StringKey::new(s), i as u32).unwrap();
    }

    let mut ilike_ids = Vec::new();
    list.for_each_ilike("JuMaNjI*", |_, id| ilike_ids.push(id));
    ilike_ids.sort_unstable();
    assert_eq!(ilike_ids, vec![0, 1, 2]);

    let mut contains_ids = Vec::new();
    list.for_each_contains("Jungle", |_, id| contains_ids.push(id));
    assert_eq!(contains_ids, vec![0]);

    let mut unicode_ci = Vec::new();
    list.for_each_ilike("café*", |_, id| unicode_ci.push(id));
    assert_eq!(unicode_ci, vec![4]);

    // Unicode Kelvin sign 'K' (U+212A) folds to 'k' under Unicode case folding!
    list.insert(StringKey::new("\u{212A}ite"), 5).unwrap();
    list.insert(StringKey::new("Kite"), 6).unwrap();
    list.insert(StringKey::new("a\u{212A}ite"), 7).unwrap();
    let mut kelvin_hits = Vec::new();
    list.for_each_ilike("ki*", |_, id| kelvin_hits.push(id));
    kelvin_hits.sort_unstable();
    assert_eq!(kelvin_hits, vec![5, 6]);

    let mut mid_kelvin_hits = Vec::new();
    list.for_each_ilike("ak*", |_, id| mid_kelvin_hits.push(id));
    assert_eq!(mid_kelvin_hits, vec![7]);
}

#[test]
fn memtable_lossless_mixed_int_float_preserves_two_pow_53_plus_one() {
    let mt = MemTable::from_field_names(["n"]).unwrap();
    let p53 = 9_007_199_254_740_992_i64;
    let p53_plus_1 = 9_007_199_254_740_993_i64;

    let d0 = mt
        .insert_str(&format!(r#"{{"n": {p53_plus_1}}}"#))
        .unwrap();
    assert_eq!(mt.eq("n", p53), Vec::<u32>::new());
    assert_eq!(mt.eq("n", p53_plus_1), vec![d0]);

    // Promoting the field by inserting 1.5 MUST NOT round 2^53+1 into 2^53!
    let d1 = mt.insert_str(r#"{"n": 1.5}"#).unwrap();
    let d2 = mt.insert_str(&format!(r#"{{"n": {p53}}}"#)).unwrap();

    assert_eq!(mt.eq("n", p53), vec![d2]);
    assert_eq!(mt.eq("n", p53_plus_1), vec![d0]);
    assert_eq!(mt.eq("n", 1.5f64), vec![d1]);
    assert_eq!(mt.gt("n", p53), vec![d0]);
    assert_eq!(mt.iter_field_doc_ids("n").collect::<Vec<_>>(), vec![d1, d2, d0]);

    // Verify O(N) flush emits lossless MixedNumber JIDX0005 column!
    let sst = mt.flush_all_to_sstable().unwrap();
    let view = SstableView::parse(&sst).unwrap();
    match view.field_table("n").unwrap() {
        FieldTable::Float(ft) => {
            assert!(ft.is_mixed());
            assert_eq!(ft.eq_number(NumberKey::Int(p53)).to_vec(), vec![2]);
            assert_eq!(ft.eq_number(NumberKey::Int(p53_plus_1)).to_vec(), vec![0]);
            assert_eq!(ft.eq_number(NumberKey::Float(1.5)).to_vec(), vec![1]);
        }
        other => panic!("expected Float(MixedNumber), got {other:?}"),
    }
}

#[test]
fn memtable_composite_index_and_fulltext_queries_and_jidx5_flush() {
    let mt = MemTable::with_extras(
        vec![
            MemTableFieldSpec::auto("region"),
            MemTableFieldSpec::auto("latency"),
        ],
        vec![CompositeIndexSpec {
            name: "region_latency".to_string(),
            fields: vec!["region".to_string(), "latency".to_string()],
        }],
        vec!["body".to_string()],
    )
    .unwrap();

    let d0 = mt
        .insert_str(r#"{"region": "us", "latency": 12, "body": "Fast Rust JSON search engine"}"#)
        .unwrap();
    let d1 = mt
        .insert_str(r#"{"region": "us", "latency": 45, "body": "Rust engine for JSON documents"}"#)
        .unwrap();
    let d2 = mt
        .insert_str(r#"{"region": "eu", "latency": 10, "body": "Search engine in pure Rust"}"#)
        .unwrap();
    let d3 = mt
        .insert_str(r#"{"region": "us", "latency": 90, "body": "Deleted rust document"}"#)
        .unwrap();

    assert_eq!(mt.composite_index_names(), vec!["region_latency"]);
    assert_eq!(mt.fulltext_fields(), vec!["body"]);
    assert_eq!(
        mt.composite_prefix_eq("region_latency", &[QueryValue::from("eu")]),
        vec![d2]
    );
    assert_eq!(
        mt.composite_prefix_eq("region_latency", &[QueryValue::from("us")]),
        vec![d0, d1, d3]
    );
    assert_eq!(
        mt.composite_prefix_eq_and_range(
            "region_latency",
            &[QueryValue::from("us")],
            Op::Lt,
            QueryValue::from(50i64),
        ),
        vec![d0, d1]
    );
    assert_eq!(
        mt.composite_prefix_eq_and_between(
            "region_latency",
            &[QueryValue::from("us")],
            QueryValue::from(10i64),
            QueryValue::from(45i64),
        ),
        vec![d0, d1]
    );

    // Live full-text match_all, match_phrase, BM25.
    let ft = mt.fulltext("body").unwrap();
    assert_eq!(ft.match_all("rust json"), vec![d0, d1]);
    assert_eq!(ft.match_phrase("rust json"), vec![d0]);

    // Delete d3 and verify flush preserves both CompositeTable and FullTextView in JIDX0005!
    assert!(mt.delete(d3));
    assert_eq!(
        mt.composite_prefix_eq("region_latency", &[QueryValue::from("us")]),
        vec![d0, d1]
    );

    let sst = mt.flush_all_to_sstable().unwrap();
    let view = SstableView::parse(&sst).unwrap();
    assert_eq!(view.doc_count(), 3);
    let comp = view.composite_table("region_latency").unwrap();
    let range = comp.prefix_eq_and_range(
        &[CompositeVal::Str("us")],
        CompositeRangeOp::Lt,
        CompositeVal::Int(50),
        None,
    );
    assert_eq!(comp.doc_ids_in_range(range).to_vec(), vec![0, 1]);

    let ft_bytes = view.fulltext_bytes("body").unwrap();
    let ft_view = FullTextView::parse(ft_bytes).unwrap();
    assert_eq!(ft_view.match_all("rust json"), vec![0, 1]);
    assert_eq!(ft_view.match_phrase("rust json"), vec![0]);
    assert!(ft_view.match_all("deleted").is_empty());
}

#[test]
fn memtable_rejects_malformed_schema_paths_and_validate_insert_raw_is_pure() {
    for bad in ["", ".a", "a.", "a..b", ".a..b."] {
        let err = MemTable::from_field_names([bad]).unwrap_err();
        assert!(
            matches!(err, Error::InvalidSchema(_)),
            "expected InvalidSchema for path {bad:?}, got {err:?}"
        );
    }

    let mt = MemTable::from_field_names(["x"]).unwrap();
    mt.validate_insert_raw(br#"{"x": 42}"#).unwrap();
    // Pre-validation must NEVER infer or lock the field type!
    assert_eq!(mt.field_type("x"), None);
    assert_eq!(mt.doc_count(), 0);

    mt.insert_str(r#"{"x": 10}"#).unwrap();
    assert!(mt.validate_insert_raw(br#"{"x": 1.5}"#).is_ok());
    // Still Int until actually inserted!
    assert_eq!(mt.field_type("x"), Some(FieldType::Int));
    assert!(matches!(
        mt.validate_insert_raw(br#"{"x": "bad"}"#),
        Err(Error::TypeMismatch { .. })
    ));
    assert!(matches!(
        mt.validate_insert_raw(br#"{"x": 1,}"#),
        Err(Error::InvalidJson(_))
    ));
}

#[test]
fn memtable_three_state_presence_and_flush_roundtrip() {
    let mt = MemTable::from_field_names(["x", "tags"]).unwrap();
    // d0: x present (10), tags present non-empty
    let d0 = mt.insert_str(r#"{"x": 10, "tags": ["rust"]}"#).unwrap();
    // d1: x explicit null, tags empty array [] (present non-null!)
    let d1 = mt.insert_str(r#"{"x": null, "tags": []}"#).unwrap();
    // d2: x missing, tags explicit null
    let d2 = mt.insert_str(r#"{"tags": null}"#).unwrap();
    // d3: both missing (will be tombstoned)
    let d3 = mt.insert_str(r#"{"other": 1}"#).unwrap();
    // d4: x present (20), tags missing
    let d4 = mt.insert_str(r#"{"x": 20}"#).unwrap();

    assert!(mt.doc_is_present("x", d0));
    assert!(!mt.doc_is_null("x", d0));
    assert!(!mt.doc_is_missing("x", d0));

    assert!(mt.doc_is_null("x", d1));
    assert!(!mt.doc_is_present("x", d1));
    assert!(!mt.doc_is_missing("x", d1));

    assert!(mt.doc_is_missing("x", d2));
    assert!(mt.doc_is_present("tags", d1)); // empty array [] is present!
    assert!(mt.doc_is_null("tags", d2));
    assert!(mt.doc_is_missing("tags", d4));

    assert_eq!(mt.exists("x"), vec![d0, d4]);
    assert_eq!(mt.is_null("x"), vec![d1]);
    assert_eq!(mt.is_missing("x"), vec![d2, d3]);
    assert_eq!(mt.exists("tags"), vec![d0, d1]);
    assert_eq!(mt.is_null("tags"), vec![d2]);
    assert_eq!(mt.is_missing("tags"), vec![d3, d4]);

    // NE excludes null and missing docs!
    assert_eq!(mt.ne("x", 10i64), vec![d4]);
    assert_eq!(mt.not_in("x", &[QueryValue::Int(10)]), vec![d4]);

    // Tombstone d3 and flush to JIDX0004 SSTable.
    assert!(mt.delete(d3));
    let fields = vec!["x".to_string(), "tags".to_string()];
    let (sst, surviving) = mt.flush_to_sstable_with_mapping(&fields).unwrap();
    assert_eq!(surviving, vec![d0, d1, d2, d4]);

    let view = SstableView::parse(&sst).unwrap();
    assert_eq!(view.doc_count(), 4);

    let x_tbl = view.field_table("x").unwrap();
    assert!(!x_tbl.is_multivalue());
    assert!(x_tbl.is_present(0));
    assert!(x_tbl.is_null(1));
    assert!(x_tbl.is_missing(2));
    assert!(x_tbl.is_present(3));

    let tags_tbl = view.field_table("tags").unwrap();
    assert!(tags_tbl.is_multivalue());
    assert!(tags_tbl.is_present(0));
    assert!(tags_tbl.is_present(1)); // empty [] preserved across flush!
    assert!(tags_tbl.is_null(2));
    assert!(tags_tbl.is_missing(3));
}

#[test]
fn memtable_multivalue_arrays_dedup_promotion_and_verbs() {
    let mt = MemTable::from_field_names(["tags", "nums"]).unwrap();

    // Duplicate elements within a single document are deduplicated cleanly.
    let d0 = mt
        .insert_str(r#"{"tags": ["rust", "fast", "rust"], "nums": [1, 2, 3]}"#)
        .unwrap();
    let d1 = mt
        .insert_str(r#"{"tags": ["Rust", "zero-copy", "safe"], "nums": [2, 4.5]}"#)
        .unwrap();
    let d2 = mt
        .insert_str(r#"{"tags": ["fast", "safe"], "nums": []}"#)
        .unwrap();
    let d3 = mt
        .insert_str(r#"{"tags": ["other"], "nums": [10]}"#)
        .unwrap();

    assert!(mt.field_is_multivalue("tags"));
    assert!(mt.field_is_multivalue("nums"));
    assert_eq!(mt.field_type("nums"), Some(FieldType::Float));

    assert_eq!(mt.array_contains("tags", "rust"), vec![d0]);
    assert_eq!(mt.array_contains("tags", "fast"), vec![d0, d2]);
    assert_eq!(
        mt.array_contains_all("tags", &[QueryValue::from("fast"), QueryValue::from("rust")]),
        vec![d0]
    );
    assert_eq!(
        mt.array_contains_all("tags", &[QueryValue::from("fast"), QueryValue::from("safe")]),
        vec![d2]
    );
    assert_eq!(mt.array_contains_all("tags", &[]), vec![d0, d1, d2, d3]);

    // ILIKE and CONTAINS deduplicate multi-valued hits per doc.
    assert_eq!(mt.ilike("tags", "rust"), vec![d0, d1]);
    assert_eq!(mt.contains("tags", "copy"), vec![d1]);
    assert_eq!(
        mt.in_values("tags", &[QueryValue::from("rust"), QueryValue::from("fast")]),
        vec![d0, d2]
    );
    assert_eq!(
        mt.not_in("tags", &[QueryValue::from("fast"), QueryValue::from("safe")]),
        vec![d3]
    );

    // Numeric array Int -> Float promotion preserved prior integer elements (1, 2, 3).
    assert_eq!(mt.array_contains("nums", 2i64), vec![d0, d1]);
    assert_eq!(mt.array_contains("nums", 4.5f64), vec![d1]);
    assert_eq!(mt.not_in("nums", &[QueryValue::from(2i64)]), vec![d2, d3]);

    // Delete cleanup immediately removes tombstoned array doc from all verbs.
    assert!(mt.delete(d0));
    assert!(mt.doc_str_including_deleted(d0).unwrap().contains("rust"));
    assert_eq!(mt.array_contains("tags", "rust"), Vec::<u32>::new());
    assert_eq!(mt.array_contains("tags", "fast"), vec![d2]);
    assert_eq!(mt.array_contains("nums", 2i64), vec![d1]);

    // value_for_doc resolves exact extracted value.
    assert!(matches!(
        mt.value_for_doc("tags", d1),
        Some(ExtractedValue::Array(ref v)) if v.len() == 3
    ));
}

#[test]
fn memtable_in_not_in_and_large_key_list() {
    let mt = MemTable::from_field_names(["id", "name"]).unwrap();
    for i in 0..200i64 {
        mt.insert_str(&format!(r#"{{"id": {i}, "name": "item_{i:03}"}}"#))
            .unwrap();
    }

    let targets: Vec<QueryValue<'static>> = (0..100i64)
        .map(|k| QueryValue::Int((k * 2) % 200))
        .chain([QueryValue::Int(0), QueryValue::Int(2)]) // intentional duplicates
        .collect();

    let hits = mt.in_values("id", &targets);
    assert_eq!(hits.len(), 100);
    assert!(hits.iter().all(|&id| id.is_multiple_of(2)));

    let misses = mt.not_in("id", &targets);
    assert_eq!(misses.len(), 100);
    assert!(misses.iter().all(|&id| !id.is_multiple_of(2)));

    assert_eq!(mt.min_entry("id"), Some((FieldKey::Int(0), 0)));
    assert_eq!(mt.max_entry("id"), Some((FieldKey::Int(199), 199)));
}

#[test]
fn memtable_int_to_float_promotion_and_type_atomicity() {
    let mt = MemTable::new(vec![
        MemTableFieldSpec::auto("score"),
        MemTableFieldSpec::typed("tag", FieldType::String),
    ])
    .unwrap();

    let d0 = mt.insert_str(r#"{"score": 10, "tag": "a"}"#).unwrap();
    let d1 = mt.insert_str(r#"{"score": -5, "tag": "b"}"#).unwrap();
    assert_eq!(mt.field_type("score"), Some(FieldType::Int));

    assert_eq!(mt.gt("score", 9.5f64), vec![d0]);
    assert_eq!(mt.lt("score", -4.5f64), vec![d1]);
    assert_eq!(mt.eq("score", 9.5f64), Vec::<u32>::new());
    assert_eq!(mt.eq("score", 10.0f64), vec![d0]);
    assert_eq!(mt.between("score", -5.5f64, 9.9f64), vec![d1]);

    // Failed insert returns Error::TypeMismatch and leaves MemTable untouched.
    let err = mt
        .insert_str(r#"{"score": 3.5, "tag": 123}"#)
        .unwrap_err();
    assert!(matches!(err, Error::TypeMismatch { .. }));
    assert_eq!(mt.doc_count(), 2);
    assert_eq!(mt.field_type("score"), Some(FieldType::Int));

    let d2 = mt.insert_str(r#"{"score": 3.5, "tag": "c"}"#).unwrap();
    let d3 = mt.insert_str(r#"{"score": -0.0, "tag": "d"}"#).unwrap();
    let d4 = mt.insert_str(r#"{"score": 7, "tag": "e"}"#).unwrap();
    assert_eq!(mt.field_type("score"), Some(FieldType::Float));

    let ordered: Vec<u32> = mt.iter_field_doc_ids("score").collect();
    assert_eq!(ordered, vec![d1, d3, d2, d4, d0]);
    assert_eq!(mt.eq("score", 0.0f64), vec![d3]);
    assert_eq!(mt.eq("score", 10i64), vec![d0]);
    assert_eq!(mt.gt("score", f64::NAN), Vec::<u32>::new());
}

#[test]
fn memtable_numeric_boundary_queries_above_two_pow_53() {
    let mt = MemTable::new(vec![
        MemTableFieldSpec::typed("n", FieldType::Int),
        MemTableFieldSpec::typed("f", FieldType::Float),
    ])
    .unwrap();

    let p53 = 9_007_199_254_740_992_i64;
    let d0 = mt
        .insert_str(&format!(r#"{{"n": {}, "f": -1e100}}"#, i64::MIN))
        .unwrap();
    let d1 = mt
        .insert_str(&format!(r#"{{"n": {p53}, "f": -0.0}}"#))
        .unwrap();
    let d2 = mt
        .insert_str(&format!(r#"{{"n": {}, "f": 1e100}}"#, p53 + 1))
        .unwrap();
    let d3 = mt
        .insert_str(&format!(r#"{{"n": {}, "f": 2.0}}"#, i64::MAX))
        .unwrap();

    // Lossless cmp_int_float above 2^53!
    assert_eq!(mt.eq("n", p53 as f64), vec![d1]);
    assert_eq!(mt.gt("n", p53 as f64), vec![d2, d3]);
    assert_eq!(mt.lt("n", 9_223_372_036_854_775_808.0f64), vec![d0, d1, d2, d3]);
    assert_eq!(mt.gte("n", 9_223_372_036_854_775_808.0f64), Vec::<u32>::new());
    assert_eq!(mt.eq("n", f64::NAN), Vec::<u32>::new());
    assert_eq!(mt.eq("f", 0.0f64), vec![d1]);
}

#[test]
fn memtable_insert_raw_strict_rfc8259_validation() {
    let bad_probes: &[&[u8]] = &[
        b"",
        b"   ",
        b"[]",
        b"123",
        b"{\"x\":1,}",
        b"{\"x\":1,\"other\":\"bad\\qescape\"}",
        b"{\"x\":1,\"other\":\"\\uD800\"}",
        b"{\"x\":1,\"other\":\"\\uDC00\"}",
        b"{\"x\":1,\"other\":\"\\u123G\"}",
        b"{\"x\":1,\"other\":\"raw\x01ctrl\"}",
        b"{\"x\":1} trailing",
        b"{\"x\":1}}",
        b"{\"x\":01}",
        b"{\"x\":-01}",
        b"{\"x\":+1}",
        b"{\"x\":1.}",
        b"{\"x\":.5}",
        b"{\"x\":1e+}",
        b"{\"x\":1,\"arr\":[1,]}",
        b"{\"x\":1 \"y\":2}",
        b"{x:1}",
        b"{\"x\":1,\"u\":NaN}",
        b"{\"x\":1,\xff:\"bad_utf8\"}",
    ];

    let mt_indexed = MemTable::from_field_names(["x"]).unwrap();
    for (idx, probe) in bad_probes.iter().enumerate() {
        assert!(
            mt_indexed.insert_raw(probe).is_err(),
            "indexed MemTable accepted malformed probe #{idx}"
        );
    }
    assert_eq!(mt_indexed.doc_count(), 0);

    // Duplicate key uses last-key-wins semantics.
    let dup_id = mt_indexed.insert_str(r#"{"x": 1, "x": 2}"#).unwrap();
    assert_eq!(mt_indexed.eq("x", 1i64), Vec::<u32>::new());
    assert_eq!(mt_indexed.eq("x", 2i64), vec![dup_id]);

    let mt_empty = MemTable::new(Vec::new()).unwrap();
    for (idx, probe) in bad_probes.iter().enumerate() {
        assert!(
            mt_empty.insert_raw(probe).is_err(),
            "0-field MemTable accepted malformed probe #{idx}"
        );
    }
    assert_eq!(mt_empty.doc_count(), 0);
}

#[test]
fn memtable_insert_batch_raw_atomic_all_or_nothing() {
    let mt = MemTable::from_field_names(["id", "score", "tags"]).unwrap();
    assert_eq!(mt.insert_batch_raw_atomic(&[]).unwrap(), Vec::<u32>::new());

    // Malformed JSON in doc #2 commits 0 docs.
    assert!(
        mt.insert_batch_raw_atomic(&[
            br#"{"id": 1, "score": 10, "tags": ["a"]}"#,
            br#"{"id": 2, "score": 20,}"#,
        ])
        .is_err()
    );
    assert_eq!(mt.doc_count(), 0);

    // Intra-batch type conflict (Int then String) commits 0 docs.
    let err = mt
        .insert_batch_raw_atomic(&[
            br#"{"id": 1, "score": 10, "tags": ["a"]}"#,
            br#"{"id": 2, "score": "bad", "tags": ["b"]}"#,
        ])
        .unwrap_err();
    assert!(matches!(err, Error::TypeMismatch { .. }));
    assert_eq!(mt.doc_count(), 0);
    assert_eq!(mt.field_type("score"), None);

    // Valid batch with intra-batch Int -> Float promotion + array commits all atomically.
    let ids = mt
        .insert_batch_raw_atomic(&[
            br#"{"id": 1, "score": 10, "tags": ["a", "b"]}"#,
            br#"{"id": 2, "score": 2.5, "tags": ["b", "c"]}"#,
            br#"{"id": 3, "score": 7, "tags": []}"#,
        ])
        .unwrap();
    assert_eq!(ids, vec![0, 1, 2]);
    assert_eq!(mt.doc_count(), 3);
    assert_eq!(mt.field_type("score"), Some(FieldType::Float));
    assert_eq!(mt.array_contains("tags", "b"), vec![0, 1]);
}

#[test]
fn memtable_flush_empty_and_all_deleted() {
    let mt = MemTable::from_field_names(["a", "b"]).unwrap();
    let fields = vec!["a".to_string(), "b".to_string()];

    let empty_bytes = mt.flush_to_sstable(&fields).unwrap();
    let view = SstableView::parse(&empty_bytes).unwrap();
    assert_eq!(view.doc_count(), 0);

    let d0 = mt.insert_str(r#"{"a": 1, "b": "x"}"#).unwrap();
    assert!(mt.delete(d0));
    let all_del_bytes = mt.flush_all_to_sstable().unwrap();
    let view2 = SstableView::parse(&all_del_bytes).unwrap();
    assert_eq!(view2.doc_count(), 0);
}

#[test]
fn multithreaded_memtable_concurrent_read_write_arrays_and_flush() {
    let mt = Arc::new(MemTable::from_field_names(["id", "title", "score", "tags"]).unwrap());
    let writers_done = Arc::new(AtomicBool::new(false));
    let num_writers = 4usize;
    let docs_per_writer = 600usize;

    let mut reader_handles = Vec::new();
    for r in 0..4usize {
        let mt = Arc::clone(&mt);
        let writers_done = Arc::clone(&writers_done);
        reader_handles.push(thread::spawn(move || {
            let mut prev_doc_count = 0u32;
            let mut iterations = 0usize;
            while !writers_done.load(Ordering::Acquire) || iterations < 10 {
                let dc = mt.doc_count();
                assert!(
                    dc >= prev_doc_count,
                    "reader {r} saw doc_count regress: {dc} < {prev_doc_count}"
                );
                prev_doc_count = dc;

                for id in mt.ilike("title", "MOVIE_1*") {
                    assert!(mt.doc_raw_including_deleted(id).is_some());
                }
                for id in mt.contains("title", "_50") {
                    assert!(mt.doc_raw_including_deleted(id).is_some());
                }
                for id in mt.array_contains("tags", "hot") {
                    assert!(mt.doc_raw_including_deleted(id).is_some());
                }
                for id in mt.in_values("id", &[QueryValue::Int(10), QueryValue::Int(20)]) {
                    assert!(mt.doc_raw_including_deleted(id).is_some());
                }
                let _ = mt.exists("tags");
                let _ = mt.is_null("score");
                iterations += 1;
            }
        }));
    }

    let mut writer_handles = Vec::new();
    for w in 0..num_writers {
        let mt = Arc::clone(&mt);
        writer_handles.push(thread::spawn(move || {
            for i in 0..docs_per_writer {
                let g = (w * docs_per_writer + i) as i64;
                let doc = if w == 0 && i == 200 {
                    format!(
                        r#"{{"id": {g}, "title": "movie_{g}", "score": 12.5, "tags": ["hot", "g{}"]}}"#,
                        i % 4
                    )
                } else if i.is_multiple_of(10) {
                    format!(
                        r#"{{"id": {g}, "title": "movie_{g}", "score": null, "tags": []}}"#
                    )
                } else {
                    format!(
                        r#"{{"id": {g}, "title": "movie_{g}", "score": {}, "tags": ["g{}", "hot"]}}"#,
                        i % 50,
                        i % 4
                    )
                };
                let local_id = mt.insert_str(&doc).unwrap();
                assert!(mt.doc_raw(local_id).is_some());
                assert!(mt.eq("id", g).contains(&local_id));
                if i.is_multiple_of(4) {
                    assert!(mt.delete(local_id));
                }
            }
        }));
    }

    for h in writer_handles {
        h.join().unwrap();
    }
    writers_done.store(true, Ordering::Release);
    for h in reader_handles {
        h.join().unwrap();
    }

    let total = (num_writers * docs_per_writer) as u32;
    let expected_deleted = (num_writers * (docs_per_writer / 4)) as u32;
    let expected_live = total - expected_deleted;
    assert_eq!(mt.doc_count(), total);
    assert_eq!(mt.live_doc_count(), expected_live);
    assert_eq!(mt.field_type("score"), Some(FieldType::Float));
    assert!(mt.field_is_multivalue("tags"));

    let sst = mt.flush_all_to_sstable().unwrap();
    let view = SstableView::parse(&sst).unwrap();
    assert_eq!(view.doc_count(), expected_live);
    assert!(view.field_table("tags").unwrap().is_multivalue());
    assert!(view.field_table("score").unwrap().has_nulls());

    let mt_hot = mt.array_contains("tags", "hot").len();
    let sst_hot = match view.field_table("tags").unwrap() {
        FieldTable::String(t) => t.eq("hot").len(),
        other => panic!("expected String table, got {other:?}"),
    };
    assert_eq!(mt_hot, sst_hot);
}
