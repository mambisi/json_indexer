//! Integration & unit tests for the static [`crate::Index`] query engine:
//! all 7 new Round-2 query verbs, `EXPLAIN`, 3-state presence, multi-valued
//! arrays, keyset pagination, pushdown aggregations, `GROUP BY`, strict RFC 8259
//! validation, full-file checksums, and parallel parity.

use crate::build::par_sort_by;
use crate::{
    AggValue, ConcurrentIndex, Cursor, CursorKind, Error, GroupKey, Index, Op, Order,
    OrderStrategy, PlanStrategy, ProjectedValue, ProjectionStrategy,
};

fn sample_movies_json() -> &'static str {
    r#"[
        {"id": "8844", "title": "Jumanji", "release_date": 818985600, "rating": 7.1, "active": true, "meta": {"studio": "TriStar"}, "tags": ["adventure", "family"]},
        {"id": "353486", "title": "Jumanji: Welcome to the Jungle", "release_date": 1512777600, "rating": 7.0, "active": true, "meta": {"studio": "Sony"}, "tags": ["adventure", "comedy"]},
        {"id": "512200", "title": "Jumanji 3", "release_date": 1576022400, "rating": 6.8, "active": true, "meta": {"studio": "Sony"}, "tags": ["adventure", "comedy", "action"]},
        {"id": "287947", "title": "Shazam!", "release_date": 1553299200, "rating": 7.2, "active": false, "meta": {"studio": "Warner"}, "tags": ["action", "comedy"]},
        {"id": "299537", "title": "Captain Marvel", "release_date": 1551830400, "rating": 6.9, "active": true, "meta": {"studio": "Marvel"}, "tags": ["action", "sci-fi"]}
    ]"#
}

#[test]
fn ne_and_not_use_index_complement_and_exclude_null_and_missing() {
    let json = r#"[
        {"id": "0", "status": "open", "score": 10},
        {"id": "1", "status": "closed", "score": 20},
        {"id": "2", "status": "pending", "score": 20},
        {"id": "3", "status": null, "score": null},
        {"id": "4"}
    ]"#;
    let idx = Index::builder()
        .fields(["status", "score"])
        .from_json(json)
        .unwrap();

    // NE excludes both null (doc 3) and missing (doc 4).
    let q_ne = idx.ne("status", "closed");
    assert_eq!(q_ne.explain().steps[0].strategy, PlanStrategy::IndexComplement);
    let mut ids = q_ne.doc_ids();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 2]);

    let q_score_ne = idx.ne("score", 20);
    assert_eq!(q_score_ne.doc_ids(), vec![0]);

    // NOT (score > 10) -> score <= 10 among present non-null docs -> [0].
    let q_not = idx.not("score", Op::Gt, 10);
    assert_eq!(q_not.explain().steps[0].strategy, PlanStrategy::IndexComplement);
    assert_eq!(q_not.doc_ids(), vec![0]);

    // NOT (status LIKE "c*") -> ["open", "pending"] -> [0, 2].
    let q_not_like = idx.not("status", Op::Like, "c*");
    assert_eq!(q_not_like.explain().steps[0].strategy, PlanStrategy::IndexComplement);
    assert_eq!(q_not_like.doc_ids(), vec![0, 2]);

    // Compound AND_NE and AND_NOT.
    let c = idx.gte("score", 10).and_ne("status", "closed");
    let mut c_ids = c.doc_ids();
    c_ids.sort_unstable();
    assert_eq!(c_ids, vec![0, 2]);
}

#[test]
fn in_values_and_not_in_handle_duplicates_large_lists_and_composition() {
    let mut buf = String::from("[");
    for i in 0..500i64 {
        if i > 0 {
            buf.push(',');
        }
        buf.push_str(&format!(
            r#"{{"id":"{i}","code":{},"bucket":"b{}"}}"#,
            i,
            i % 10
        ));
    }
    buf.push(']');

    let idx = Index::builder()
        .fields(["id", "code", "bucket"])
        .from_json(&buf)
        .unwrap();

    // 100 keys with duplicates -> deduplicated, exact count.
    let mut keys: Vec<i64> = (0..100).map(|i| i * 3).collect();
    keys.extend((0..20).map(|i| i * 3)); // intentional duplicates
    let q_in = idx.in_values("code", keys.clone());
    assert_eq!(q_in.explain().steps[0].strategy, PlanStrategy::IndexInList);
    assert_eq!(q_in.count(), 100);

    // NOT IN complements cleanly.
    let q_not_in = idx.not_in("code", keys);
    assert_eq!(
        q_not_in.explain().steps[0].strategy,
        PlanStrategy::IndexNotInList
    );
    assert_eq!(q_not_in.count(), 400);

    // Composable with AND + ORDER BY + LIMIT.
    let top3 = idx
        .in_values("bucket", ["b1", "b2", "b1"])
        .and_not_in("code", [492, 491])
        .order_by("code", Order::Desc)
        .limit(3)
        .doc_ids();
    assert_eq!(top3, vec![482, 481, 472]);
}

#[test]
fn three_state_presence_and_sparse_order_by_nulls_last() {
    let json = r#"[
        {"id": "0", "rank": 20},
        {"id": "1", "rank": null},
        {"id": "2"},
        {"id": "3", "rank": 10},
        {"id": "4", "rank": 20},
        {"id": "5", "rank": null},
        {"id": "6"}
    ]"#;
    let idx = Index::builder()
        .fields(["id", "rank"])
        .from_json(json)
        .unwrap();

    let mut exists = idx.exists("rank").doc_ids();
    exists.sort_unstable();
    assert_eq!(exists, vec![0, 3, 4]);
    assert_eq!(idx.is_null("rank").doc_ids(), vec![1, 5]);
    assert_eq!(idx.is_missing("rank").doc_ids(), vec![2, 6]);
    assert_eq!(
        idx.is_null("rank").explain().steps[0].strategy,
        PlanStrategy::IndexPresenceBitmap
    );

    // Deterministic (rank ASC, doc_id ASC) with Value < Null < Missing.
    assert_eq!(
        idx.order_by("rank", Order::Asc).doc_ids(),
        vec![3, 0, 4, 1, 5, 2, 6]
    );
    // Deterministic (rank DESC, doc_id ASC) with Value < Null < Missing!
    // Notice doc 0 and doc 4 both have rank=20 -> doc 0 MUST precede doc 4!
    assert_eq!(
        idx.order_by("rank", Order::Desc).doc_ids(),
        vec![0, 4, 3, 1, 5, 2, 6]
    );
    assert_eq!(
        idx.order_by("rank", Order::Desc).explain().order.unwrap().strategy,
        OrderStrategy::IndexedSparseNullsLast
    );
}

#[test]
fn offset_and_keyset_pagination_walk_all_pages_without_skips_or_dups() {
    let json = r#"[
        {"id": "0", "score": 30},
        {"id": "1", "score": 20},
        {"id": "2", "score": 20},
        {"id": "3", "score": 20},
        {"id": "4", "score": null},
        {"id": "5"},
        {"id": "6", "score": 10},
        {"id": "7", "score": null},
        {"id": "8"}
    ]"#;
    let idx = Index::builder()
        .fields(["id", "score"])
        .from_json(json)
        .unwrap();

    for order in [Order::Asc, Order::Desc] {
        let full = idx.order_by("score", order).doc_ids();
        assert_eq!(full.len(), 9);

        // Verify OFFSET + LIMIT reproduces every 2-row slice identically.
        let mut via_offset = Vec::new();
        for off in (0..full.len()).step_by(2) {
            via_offset.extend(idx.order_by("score", order).offset(off).limit(2).doc_ids());
        }
        assert_eq!(via_offset, full);

        // Verify keyset cursor pagination (`after` + `next_cursor`) reproduces
        // every single page across values, duplicate ties, nulls, and missing!
        let mut via_cursor = Vec::new();
        let mut cur: Option<Cursor> = None;
        loop {
            let mut q = idx.order_by("score", order).limit(2);
            if let Some(c) = cur.clone() {
                q = q.after(c);
                assert_eq!(
                    q.explain().order.unwrap().strategy,
                    OrderStrategy::IndexedKeysetSeek
                );
            }
            let page = q.doc_ids();
            if page.is_empty() {
                break;
            }
            via_cursor.extend(page);
            cur = q.next_cursor();
            assert!(cur.is_some());
        }
        assert_eq!(via_cursor, full);
    }

    // Direct cursor constructors check.
    let c_null = Cursor::null(4);
    assert_eq!(c_null.kind, CursorKind::Null);
    assert_eq!(
        idx.order_by("score", Order::Desc).after(c_null).doc_ids(),
        vec![7, 5, 8]
    );
}

#[test]
fn contains_and_ilike_match_accurately_with_prefix_branching() {
    let idx = Index::builder()
        .fields(["id", "title"])
        .from_json(sample_movies_json())
        .unwrap();

    // Prefix-accelerated ILIKE.
    let q_ilike = idx.ilike("title", "jUmAnJi*");
    assert_eq!(
        q_ilike.explain().steps[0].strategy,
        PlanStrategy::IndexPrefixMultiBranch
    );
    let mut ids = q_ilike.doc_ids();
    ids.sort_unstable();
    assert_eq!(ids, vec![0, 1, 2]);

    // Leading-wildcard ILIKE.
    let q_wild = idx.ilike("title", "*JUNGLE*");
    assert_eq!(q_wild.doc_ids(), vec![1]);

    // Substring CONTAINS.
    let q_contains = idx.contains("title", "Marvel");
    assert_eq!(
        q_contains.explain().steps[0].strategy,
        PlanStrategy::IndexSubstringScan
    );
    assert_eq!(q_contains.doc_ids(), vec![4]);
}

#[test]
fn multi_valued_array_indexing_deduplicates_and_supports_all_and_empty_arrays() {
    let json = r#"[
        {"id": "0", "tags": ["rust", "db", "rust"]},
        {"id": "1", "tags": ["rust", "wasm"]},
        {"id": "2", "tags": ["db", "simd"]},
        {"id": "3", "tags": []},
        {"id": "4", "tags": null},
        {"id": "5"}
    ]"#;
    let idx = Index::builder()
        .fields(["id", "tags"])
        .from_json(json)
        .unwrap();

    assert!(idx.field_is_multivalue("tags"));
    assert_eq!(idx.array_contains("tags", "rust").doc_ids(), vec![0, 1]);
    assert_eq!(
        idx.array_contains_all("tags", ["rust", "db"]).doc_ids(),
        vec![0]
    );
    assert_eq!(
        idx.array_contains_all("tags", ["rust", "simd"]).doc_ids(),
        Vec::<u32>::new()
    );

    // 3-state presence on array field: empty array [] (doc 3) EXISTS!
    let mut exists = idx.exists("tags").doc_ids();
    exists.sort_unstable();
    assert_eq!(exists, vec![0, 1, 2, 3]);
    assert_eq!(idx.is_null("tags").doc_ids(), vec![4]);
    assert_eq!(idx.is_missing("tags").doc_ids(), vec![5]);

    // Multi-value NE excludes any doc containing "rust" (docs 0 and 1), keeping 2 and 3.
    let mut ne_rust = idx.ne("tags", "rust").doc_ids();
    ne_rust.sort_unstable();
    assert_eq!(ne_rust, vec![2, 3]);

    // Save -> Open roundtrip preserves multi-value + empty-array presence bitmaps!
    let reopened = Index::from_bytes(idx.to_bytes()).unwrap();
    assert!(reopened.field_is_multivalue("tags"));
    assert_eq!(reopened.array_contains("tags", "rust").doc_ids(), vec![0, 1]);
    assert_eq!(reopened.exists("tags").count(), 4);
    assert_eq!(reopened.is_null("tags").doc_ids(), vec![4]);
    assert_eq!(reopened.is_missing("tags").doc_ids(), vec![5]);
}

#[test]
fn pushdown_aggregations_and_group_by_cover_all_filtered_and_null_missing_buckets() {
    let json = r#"[
        {"dept": "eng", "salary": 100},
        {"dept": "eng", "salary": 200},
        {"dept": "sales", "salary": 150},
        {"dept": null, "salary": 50},
        {"salary": 75}
    ]"#;
    let idx = Index::builder()
        .fields(["dept", "salary"])
        .from_json(json)
        .unwrap();

    // Unfiltered pushdown aggregations.
    let st = idx.all().stats("salary");
    assert_eq!(st.count, 5);
    assert_eq!(st.min, Some(AggValue::Int(50)));
    assert_eq!(st.max, Some(AggValue::Int(200)));
    assert_eq!(st.sum, Some(575.0));
    assert_eq!(st.avg, Some(115.0));
    assert_eq!(idx.all().min("salary"), Some(AggValue::Int(50)));
    assert_eq!(idx.all().max("salary"), Some(AggValue::Int(200)));

    // Filtered aggregation.
    let eng = idx.eq("dept", "eng").stats("salary");
    assert_eq!(eng.count, 2);
    assert_eq!(eng.sum, Some(300.0));
    assert_eq!(eng.avg, Some(150.0));

    // GROUP BY count & top_k (includes Null and Missing buckets).
    let counts = idx.all().group_by("dept").count();
    assert_eq!(counts.len(), 4);
    assert_eq!(counts[0].key, GroupKey::Value(AggValue::Str("eng".into())));
    assert_eq!(counts[0].count, 2);

    let top2 = idx.all().group_by("dept").top_k(2);
    assert_eq!(top2.len(), 2);
    assert_eq!(top2[0].key, GroupKey::Value(AggValue::Str("eng".into())));
    assert_eq!(top2[0].count, 2);

    // GROUP BY stats / sum / avg (indexed column join, zero JSON materialization).
    let gstats = idx.all().group_by("dept").stats("salary");
    let eng_g = gstats
        .iter()
        .find(|g| g.key == GroupKey::Value(AggValue::Str("eng".into())))
        .unwrap();
    assert_eq!(eng_g.count, 2);
    assert_eq!(eng_g.sum, Some(300.0));
    assert_eq!(eng_g.avg, Some(150.0));
    let null_g = gstats.iter().find(|g| g.key == GroupKey::Null).unwrap();
    assert_eq!(null_g.sum, Some(50.0));
    let miss_g = gstats.iter().find(|g| g.key == GroupKey::Missing).unwrap();
    assert_eq!(miss_g.sum, Some(75.0));
}

#[test]
fn unindexed_i64_above_2_pow_53_sorts_losslessly_and_checksum_rejects_corruption() {
    let big_json = r#"[
        {"id": "a", "big": 9007199254740993},
        {"id": "b", "big": 9007199254740992},
        {"id": "c", "big": 9007199254740994},
        {"id": "d", "big": 9007199254740992.0}
    ]"#;
    let idx = Index::builder().field("id").from_json(big_json).unwrap();
    // 9007199254740992 (doc 1) == 9007199254740992.0 (doc 3), tie-broken by doc_id ASC:
    // both strictly precede 9007199254740993 (doc 0) and 9007199254740994 (doc 2).
    assert_eq!(idx.order_by("big", Order::Asc).doc_ids(), vec![1, 3, 0, 2]);
    assert_eq!(idx.order_by("big", Order::Desc).doc_ids(), vec![2, 0, 1, 3]);

    // Checksum corruption must return Error::CorruptedChecksum.
    let bytes = idx.to_bytes();
    let mut bad = bytes.clone();
    bad[0] ^= 0x01;
    assert!(matches!(
        Index::from_bytes(bad),
        Err(Error::CorruptedChecksum { .. })
    ));
}

#[test]
fn strict_rfc8259_rejects_malformed_json_and_parallel_matches_single_threaded() {
    let malformed: &[&[u8]] = &[
        br#"[{"x":1,}]"#,
        br#"[{"x":1,"arr":[1,]}]"#,
        br#"[{"x":1,"y":"bad\q"}]"#,
        br#"[{"x":1,"y":"\uD800"}]"#,
        br#"[{"x":1,"y":"\uDC00"}]"#,
        br#"[{"x":1,"y":"\u123G"}]"#,
        b"[{\"x\":1,\"y\":\"a\x01b\"}]",
        br#"[{"x":1}] garbage"#,
        br#"{"x":1}}"#,
        br#"[{"x":1,"n":01}]"#,
        br#"[{"x":1,"n":-01}]"#,
        br#"[{"x":1,"n":1.}]"#,
        br#"[{"x":1,"n":1e+}]"#,
        br#"[{"x":1 "y":2}]"#,
        br#"[{x:1}]"#,
        br#"[{"x":1,"y":"unterminated"#,
        br#"[{"x":1,"y":tru}]"#,
        br#"[{"x":1,"n":NaN}]"#,
        b"[{\"x\":1,\"y\":\"\xFF\xFE\"}]",
        br#"[{"x":1},]"#,
    ];
    for &input in malformed {
        for threads in [1usize, 4] {
            assert!(
                Index::builder()
                    .threads(threads)
                    .field("x")
                    .from_json_bytes(input.to_vec())
                    .is_err()
            );
        }
    }

    // Parallel fused build matches 1-thread build byte-for-byte on > 350 KiB with escapes.
    let mut arr = String::with_capacity(420_000);
    arr.push('[');
    for i in 0..3_500u32 {
        if i > 0 {
            arr.push(',');
        }
        let title = if i.is_multiple_of(5) {
            format!(r#"Escaped \"Quote\" \n \u0041 \uD83D\uDE00 #{i}"#)
        } else {
            format!("Plain Title #{i:04}")
        };
        arr.push_str(&format!(
            r#"{{"id":"{i}","title":"{title}","release_date":{}}}"#,
            1_400_000_000i64 + (i as i64) * 1000
        ));
    }
    arr.push(']');

    let st = Index::builder()
        .threads(1)
        .fields(["id", "title", "release_date"])
        .from_json(&arr)
        .unwrap();
    let mt = Index::builder()
        .threads(4)
        .fields(["id", "title", "release_date"])
        .from_json(&arr)
        .unwrap();
    assert_eq!(st.to_bytes(), mt.to_bytes());
    assert_eq!(
        mt.eq("title", "Escaped \"Quote\" \n A \u{1F600} #2500").doc_ids(),
        vec![2500]
    );

    // Parallel quicksort stress check.
    let mut dup_data: Vec<(i64, u32)> = (0..40_000u32).map(|i| ((i % 7) as i64, i)).collect();
    let mut expected = dup_data.clone();
    par_sort_by(&mut dup_data, 4, &Ord::cmp);
    expected.sort_unstable();
    assert_eq!(dup_data, expected);
}

#[test]
fn static_index_and_concurrent_snapshot_agree_on_all_round2_verbs() {
    let docs = [
        r#"{"id":"0","dept":"eng","salary":100,"tags":["rust","db"],"title":"Alpha Core"}"#,
        r#"{"id":"1","dept":"eng","salary":200,"tags":["rust","simd"],"title":"alpha core 2"}"#,
        r#"{"id":"2","dept":"ops","salary":150,"tags":["db","ops"],"title":"Beta Ops"}"#,
        r#"{"id":"3","dept":null,"salary":50,"tags":[],"title":"Gamma Null"}"#,
        r#"{"id":"4","salary":75,"tags":["rust"],"title":"Delta Missing"}"#,
    ];
    let json_array = format!("[{}]", docs.join(","));
    let fields = ["id", "dept", "salary", "tags", "title"];

    let static_idx = Index::builder()
        .fields(fields)
        .from_json(&json_array)
        .unwrap();

    let conc = ConcurrentIndex::builder().fields(fields).build().unwrap();
    // Split across flushed SSTable and live MemTable stripes to test full LSM parity.
    for d in &docs[..3] {
        conc.insert_raw(d.as_bytes()).unwrap();
    }
    conc.flush().unwrap();
    for d in &docs[3..] {
        conc.insert_raw(d.as_bytes()).unwrap();
    }
    let snap = conc.snapshot();

    let to_u64 = |v: Vec<u32>| -> Vec<u64> { v.into_iter().map(u64::from).collect() };

    assert_eq!(to_u64(static_idx.ne("dept", "eng").doc_ids()), snap.ne("dept", "eng").doc_ids());
    assert_eq!(
        to_u64(static_idx.not("dept", Op::Eq, "eng").doc_ids()),
        snap.not("dept", Op::Eq, "eng").doc_ids()
    );
    assert_eq!(
        to_u64(static_idx.in_values("dept", ["eng", "ops"]).doc_ids()),
        snap.in_values("dept", ["eng", "ops"]).doc_ids()
    );
    assert_eq!(
        to_u64(static_idx.not_in("dept", ["eng"]).doc_ids()),
        snap.not_in("dept", ["eng"]).doc_ids()
    );
    assert_eq!(to_u64(static_idx.exists("dept").doc_ids()), snap.exists("dept").doc_ids());
    assert_eq!(to_u64(static_idx.is_null("dept").doc_ids()), snap.is_null("dept").doc_ids());
    assert_eq!(to_u64(static_idx.is_missing("dept").doc_ids()), snap.is_missing("dept").doc_ids());
    assert_eq!(to_u64(static_idx.ilike("title", "alpha*").doc_ids()), snap.ilike("title", "alpha*").doc_ids());
    assert_eq!(to_u64(static_idx.contains("title", "Core").doc_ids()), snap.contains("title", "Core").doc_ids());
    assert_eq!(
        to_u64(static_idx.array_contains("tags", "rust").doc_ids()),
        snap.array_contains("tags", "rust").doc_ids()
    );
    assert_eq!(
        to_u64(static_idx.array_contains_all("tags", ["rust", "db"]).doc_ids()),
        snap.array_contains_all("tags", ["rust", "db"]).doc_ids()
    );
    assert_eq!(to_u64(static_idx.exists("tags").doc_ids()), snap.exists("tags").doc_ids());
    assert_eq!(
        to_u64(static_idx.order_by("dept", Order::Asc).doc_ids()),
        snap.order_by("dept", Order::Asc).doc_ids()
    );
    assert_eq!(
        to_u64(static_idx.order_by("dept", Order::Desc).offset(1).limit(3).doc_ids()),
        snap.order_by("dept", Order::Desc).offset(1).limit(3).doc_ids()
    );

    // Keyset pagination parity.
    let s_p1 = static_idx.order_by("salary", Order::Desc).limit(2);
    let c_p1 = snap.order_by("salary", Order::Desc).limit(2);
    let s_cur = s_p1.next_cursor().unwrap();
    let c_cur = c_p1.next_cursor().unwrap();
    assert_eq!(s_cur, c_cur);
    assert_eq!(
        to_u64(static_idx.order_by("salary", Order::Desc).after(s_cur).limit(3).doc_ids()),
        snap.order_by("salary", Order::Desc).after(c_cur).limit(3).doc_ids()
    );

    // Pushdown aggregations & GROUP BY parity.
    assert_eq!(static_idx.all().stats("salary"), snap.all().stats("salary"));
    assert_eq!(
        static_idx.all().group_by("dept").top_k(10),
        snap.all().group_by("dept").top_k(10)
    );
    let mut s_gs = static_idx.all().group_by("dept").stats("salary");
    let mut c_gs = snap.all().group_by("dept").stats("salary");
    s_gs.sort_by(|a, b| a.key.cmp(&b.key));
    c_gs.sort_by(|a, b| a.key.cmp(&b.key));
    assert_eq!(s_gs, c_gs);

    // EXPLAIN works on both Index and Snapshot.
    let sp = static_idx.ilike("title", "alpha*").explain();
    let cp = snap.ilike("title", "alpha*").explain();
    assert!(sp.segments.is_none());
    assert!(cp.segments.is_some());
    assert!(!sp.to_string().is_empty() && !cp.to_string().is_empty());
}

#[test]
fn round3_crush_bugs_rejected_and_lossless_mixed_number_and_unicode_ilike() {
    // 1. Overflowing floats like 1e309 / -1e400 rejected on bulk AND incremental build.
    assert!(matches!(
        Index::builder().field("x").from_json(r#"[{"x": 1e309}]"#),
        Err(Error::InvalidJson(_))
    ));
    assert!(matches!(
        Index::builder().field("x").from_json(r#"[{"x": 1, "skip": -1e400}]"#),
        Err(Error::InvalidJson(_))
    ));
    let mut b = Index::builder().field("x");
    b.insert_str(r#"{"x": 1e309}"#);
    assert!(matches!(b.build(), Err(Error::InvalidJson(_))));

    // 2. Malformed dot-paths rejected with InvalidSchema.
    for bad in ["", ".a", "a.", "a..b", ".a..b."] {
        assert!(matches!(
            Index::builder().field(bad).from_json(r#"[{"a":1}]"#),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            Index::builder().fulltext_field(bad).from_json(r#"[{"a":"x"}]"#),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            Index::builder()
                .composite_index("c", ["a", bad])
                .from_json(r#"[{"a":1}]"#),
            Err(Error::InvalidSchema(_))
        ));
    }

    // 3. Lossless mixed Int + Float column: 2^53 + 1 != 2^53 even when 1.5 is present!
    let mixed_json = r#"[
        {"id": "0", "n": 9007199254740993},
        {"id": "1", "n": 9007199254740992},
        {"id": "2", "n": 1.5}
    ]"#;
    let mixed = Index::builder()
        .fields(["id", "n"])
        .from_json(mixed_json)
        .unwrap();
    assert_eq!(mixed.eq("n", 9_007_199_254_740_993_i64).doc_ids(), vec![0]);
    assert_eq!(mixed.eq("n", 9_007_199_254_740_992_i64).doc_ids(), vec![1]);
    assert_eq!(mixed.gt("n", 9_007_199_254_740_992_i64).doc_ids(), vec![0]);
    assert_eq!(mixed.order_by("n", Order::Asc).doc_ids(), vec![2, 1, 0]);
    let proj = mixed.all().select(&["id", "n"]).unwrap();
    assert_eq!(proj[0].get("n"), Some(&ProjectedValue::Int(9_007_199_254_740_993)));
    assert_eq!(proj[2].get("n"), Some(&ProjectedValue::Float(1.5)));

    // 4. Unicode ILIKE (Kelvin sign U+212A 'K' -> 'k').
    let uni_json = "[{\"w\":\"\u{212A}ite\"},{\"w\":\"kite\"},{\"w\":\"a\u{212A}ite\"},{\"w\":\"other\"}]";
    let uni = Index::builder().field("w").from_json(uni_json).unwrap();
    let mut ki_ids = uni.ilike("w", "ki*").doc_ids();
    ki_ids.sort_unstable();
    assert_eq!(ki_ids, vec![0, 1]);
    let mut aki_ids = uni.ilike("w", "aki*").doc_ids();
    aki_ids.sort_unstable();
    assert_eq!(aki_ids, vec![2]);

    // 5. Multi-valued array canonical ordering + EmptyArray [] + limit(1) keyset parity.
    let arr_json = r#"[
        {"id": "0", "tags": ["z", "a"]},
        {"id": "1", "tags": ["b", "y"]},
        {"id": "2", "tags": []},
        {"id": "3", "tags": null},
        {"id": "4"}
    ]"#;
    let arr = Index::builder().fields(["id", "tags"]).from_json(arr_json).unwrap();
    for dir in [Order::Asc, Order::Desc] {
        let full = arr.order_by("tags", dir).doc_ids();
        assert_eq!(full.len(), 5);
        // Empty array (doc 2) strictly before null (doc 3) strictly before missing (doc 4).
        assert_eq!(&full[2..], &[2, 3, 4]);
        let mut paged = Vec::new();
        let mut cur: Option<Cursor> = None;
        loop {
            let mut q = arr.order_by("tags", dir).limit(1);
            if let Some(c) = cur.take() {
                q = q.after(c);
            }
            let ids = q.doc_ids();
            if ids.is_empty() {
                break;
            }
            paged.extend(ids);
            cur = q.next_cursor();
        }
        assert_eq!(paged, full, "array limit(1) pagination must match full order for {dir:?}");
    }

    // 6. Unordered after(cursor) enforces doc_id ASC and drops zero rows.
    let u_json = r#"[
        {"n": 50},
        {"n": 10},
        {"n": 40},
        {"n": 20},
        {"n": 30}
    ]"#;
    let u_idx = Index::builder().field("n").from_json(u_json).unwrap();
    let after1 = u_idx.gt("n", 0).after(Cursor::value(0, 1)).doc_ids();
    assert_eq!(after1, vec![2, 3, 4]);
}

#[test]
fn round3_composite_indexes_prefix_range_order_pushdown_and_explain() {
    let json = r#"[
        {"region": "us", "latency": 40, "service": "api"},
        {"region": "us", "latency": 15, "service": "api"},
        {"region": "us", "latency": 80, "service": "db"},
        {"region": "eu", "latency": 10, "service": "api"},
        {"region": "us", "latency": 15, "service": "db"}
    ]"#;

    // Composite-only prefix reuse (no standalone single-field indexes needed!).
    let comp_only = Index::builder()
        .composite_index("region_lat", ["region", "latency"])
        .from_json(json)
        .unwrap();
    assert_eq!(comp_only.composite_names(), vec!["region_lat"]);

    let p_prefix = comp_only.eq("region", "us");
    assert_eq!(p_prefix.count(), 4);
    assert_eq!(p_prefix.explain().steps[0].strategy, PlanStrategy::CompositePrefixScan);

    let q_range = comp_only
        .eq("region", "us")
        .and("latency", Op::Lt, 50)
        .order_by("latency", Order::Asc);
    assert_eq!(q_range.doc_ids(), vec![1, 4, 0]);
    let plan = q_range.explain();
    assert_eq!(plan.steps[1].strategy, PlanStrategy::CompositeEqRangeScan);
    assert_eq!(
        plan.order.as_ref().unwrap().strategy,
        OrderStrategy::CompositeRangeOrderPushdown
    );
    assert!(plan.to_string().contains("region_lat"));

    // Descending ORDER BY pushdown preserves (latency DESC, doc_id ASC).
    let q_desc = comp_only
        .eq("region", "us")
        .and_between("latency", 15, 50)
        .order_by("latency", Order::Desc);
    assert_eq!(q_desc.doc_ids(), vec![0, 1, 4]);

    // Persistence roundtrip preserves composite index.
    let reloaded = Index::from_bytes(comp_only.to_bytes()).unwrap();
    assert_eq!(
        reloaded
            .eq("region", "us")
            .and("latency", Op::Lt, 50)
            .order_by("latency", Order::Asc)
            .doc_ids(),
        vec![1, 4, 0]
    );
}

#[test]
fn round3_projections_covering_index_hybrid_and_selective_extract() {
    let idx = Index::builder()
        .fields(["id", "title", "release_date", "active"])
        .from_json(sample_movies_json())
        .unwrap();

    // Covering-index fast path (zero raw-JSON parse across String + Int + Bool).
    let q = idx.eq("title", "Jumanji");
    let cover_plan = q.explain_projection(&["title", "release_date", "active"]).unwrap();
    assert_eq!(cover_plan.strategy, ProjectionStrategy::CoveringIndex);
    assert_eq!(cover_plan.covered_fields, vec!["title", "release_date", "active"]);
    assert!(cover_plan.extracted_fields.is_empty());

    let rows = q.select(&["title", "release_date", "active"]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].get("title"), Some(&ProjectedValue::Str("Jumanji".into())));
    assert_eq!(rows[0].get("release_date"), Some(&ProjectedValue::Int(818_985_600)));
    assert_eq!(rows[0].get("active"), Some(&ProjectedValue::Bool(true)));
    assert_eq!(
        rows[0].to_json_string(),
        r#"{"title":"Jumanji","release_date":818985600,"active":true}"#
    );

    // Hybrid: covered scalar + unindexed nested path.
    let hybrid_plan = q.explain_projection(&["title", "meta.studio"]).unwrap();
    assert_eq!(hybrid_plan.strategy, ProjectionStrategy::HybridCoveringAndExtract);
    let hybrid_rows = q.project(&["title", "meta.studio"]).unwrap();
    assert_eq!(hybrid_rows[0].get("meta.studio"), Some(&ProjectedValue::Str("TriStar".into())));

    // Pure selective extract.
    let sel_plan = q.explain_projection(&["meta.studio"]).unwrap();
    assert_eq!(sel_plan.strategy, ProjectionStrategy::SelectiveExtract);
    assert!(matches!(q.select(&[".bad..path"]), Err(Error::InvalidSchema(_))));
}

#[test]
fn round3_fulltext_match_all_any_phrase_bm25_and_sstable_roundtrip() {
    let json = r#"[
        {"id": "0", "cat": "tech", "body": "Fast Rust JSON index engine for search"},
        {"id": "1", "cat": "tech", "body": "Rust engine builds fast rust search index quickly"},
        {"id": "2", "cat": "news", "body": "Engine built in Rust far from search"},
        {"id": "3", "cat": "tech", "body": "Python web framework tutorial"}
    ]"#;

    let idx = Index::builder()
        .fields(["id", "cat"])
        .fulltext_field("body")
        .from_json(json)
        .unwrap();
    assert_eq!(idx.fulltext_fields(), vec!["body"]);

    // match_all / match_any / match_phrase (rejecting non-adjacent phrase false positives!).
    assert_eq!(idx.match_all("body", "rust engine").unwrap().doc_ids(), vec![0, 1, 2]);
    assert_eq!(idx.match_any("body", "python framework").unwrap().doc_ids(), vec![3]);
    assert_eq!(idx.match_phrase("body", "rust engine").unwrap().doc_ids(), vec![1]);
    assert_eq!(idx.match_phrase("body", "json index engine").unwrap().doc_ids(), vec![0]);

    // Composable with scalar filters + EXPLAIN.
    assert_eq!(
        idx.match_all("body", "rust search").unwrap().explain().steps[0].strategy,
        PlanStrategy::FullTextMatchAll
    );
    let composed = idx
        .eq("cat", "tech")
        .and_match_all("body", "rust search")
        .unwrap();
    assert_eq!(composed.doc_ids(), vec![0, 1]);
    assert_eq!(
        composed.explain().steps[1].strategy,
        PlanStrategy::PostingListIntersection
    );

    // Okapi BM25 ranks doc 1 (2x "rust") above doc 0 & 2.
    let hits = idx.search_bm25("body", "rust search", 3).unwrap();
    assert_eq!(hits.len(), 3);
    assert_eq!(hits[0].doc_id, 1);
    assert!(hits[0].score > hits[1].score);
    assert!(hits[0].doc.contains("Rust engine"));

    // Unknown full-text field returns UnknownField.
    assert!(matches!(idx.match_all("missing", "rust"), Err(Error::UnknownField(_))));

    // Persisted JIDX0005 roundtrip preserves full-text index.
    let reloaded = Index::from_bytes(idx.to_bytes()).unwrap();
    assert_eq!(reloaded.match_phrase("body", "rust engine").unwrap().doc_ids(), vec![1]);
    assert_eq!(reloaded.search_bm25("body", "rust search", 2).unwrap()[0].doc_id, 1);
}
