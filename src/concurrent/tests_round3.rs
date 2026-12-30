//! Round-3 regression tests for [`super::ConcurrentIndex`]:
//! - 3-wave 90% delete-compact churn & epoch-scoped MVCC reclamation
//! - Automatic L0 SSTable compaction on flush
//! - Schema-leak-free `update_raw` on deleted IDs and type mismatches
//! - Multi-valued array canonical `ORDER BY` + `CursorKind::EmptyArray` keyset pagination
//! - Unordered `after(Cursor)` pagination with zero dropped rows
//! - Covering, hybrid, and selective field projections (`select` / `explain_projection`)

use crate::error::Error;
use crate::format::FieldType;
use crate::query::{Cursor, CursorKind, Op, Order, ProjectedValue, ProjectionStrategy};

use super::ConcurrentIndex;

#[test]
fn three_wave_90pct_delete_compact_churn_reclaims_memtables_and_mvcc() {
    let idx = ConcurrentIndex::builder()
        .fields(["wave", "k", "tag"])
        .build()
        .unwrap();

    let mut all_survivors: Vec<u64> = Vec::new();
    let mut all_deleted: Vec<u64> = Vec::new();

    for wave in 0..3u64 {
        let mut wave_ids = Vec::with_capacity(400);
        for k in 0..400u64 {
            let doc = format!(r#"{{"wave":{wave},"k":{k},"tag":"w{wave}_k{}"}}"#, k % 10);
            let id = idx.insert_str(&doc).unwrap();
            wave_ids.push(id);
        }
        // Delete 90% (keep only k % 10 == 0 -> 40 survivors per wave).
        for (i, &id) in wave_ids.iter().enumerate() {
            if !i.is_multiple_of(10) {
                assert!(idx.delete(id));
                all_deleted.push(id);
            } else {
                all_survivors.push(id);
            }
        }
        // Call `compact()` directly WITHOUT calling `flush()` first!
        idx.compact().unwrap();

        assert_eq!(idx.active_memtable_docs(), 0, "compact must flush active memtables");
        assert_eq!(idx.frozen_memtable_count(), 0, "compact must flush frozen memtables");
        assert_eq!(idx.sstable_count(), 1, "compact must produce 1 unified SSTable");
        assert_eq!(
            idx.deleted_count(),
            0,
            "compact must reclaim epoch MVCC tombstones"
        );
        assert_eq!(idx.doc_count(), all_survivors.len());
    }

    assert_eq!(idx.doc_count(), 120);
    for &gid in &all_survivors {
        assert!(idx.doc_str(gid).is_some(), "survivor {gid} must remain readable");
    }
    for &gid in &all_deleted {
        assert!(idx.doc_str(gid).is_none(), "deleted {gid} must remain invisible");
        assert!(!idx.delete(gid), "re-deleting compacted tombstone {gid} must return false");
    }
    assert_eq!(idx.eq("wave", 0).count(), 40);
    assert_eq!(idx.eq("wave", 1).count(), 40);
    assert_eq!(idx.eq("wave", 2).count(), 40);
}

#[test]
fn l0_auto_compact_merges_accumulated_flushes() {
    let idx = ConcurrentIndex::builder()
        .fields(["batch", "v"])
        .build()
        .unwrap();

    for batch in 0..6u64 {
        for v in 0..20u64 {
            idx.insert_str(&format!(r#"{{"batch":{batch},"v":{v}}}"#))
                .unwrap();
        }
        idx.flush().unwrap();
        assert!(
            idx.sstable_count() < 4,
            "L0 auto-compact must prevent >= 4 uncompacted SSTables (got {} at batch {batch})",
            idx.sstable_count()
        );
    }
    assert_eq!(idx.doc_count(), 120);
    assert_eq!(idx.eq("batch", 5).count(), 20);
}

#[test]
fn failed_update_raw_leaves_schema_and_live_doc_untouched() {
    let idx = ConcurrentIndex::builder()
        .fields(["id", "score"])
        .build()
        .unwrap();

    let dead_id = idx.insert_str(r#"{"id": 1}"#).unwrap();
    assert!(idx.delete(dead_id));
    assert_eq!(idx.field_type("score"), None);

    // Updating a deleted doc with a Float must fail WITHOUT leaking Float schema!
    let res = idx.update_str(dead_id, r#"{"id": 1, "score": 1.5}"#);
    assert!(matches!(res, Err(Error::InvalidQuery(_))));
    assert_eq!(idx.field_type("score"), None);

    // Subsequent Int insert still infers FieldType::Int cleanly.
    let live_id = idx.insert_str(r#"{"id": 2, "score": 42}"#).unwrap();
    assert_eq!(idx.field_type("score"), Some(FieldType::Int));

    // Updating a live doc with an incompatible type must fail and leave `live_id` alive!
    let bad = idx.update_str(live_id, r#"{"id": 2, "score": "not-a-number"}"#);
    assert!(matches!(bad, Err(Error::TypeMismatch { .. })));
    assert_eq!(idx.doc_count(), 1);
    assert!(idx.doc_str(live_id).unwrap().contains("42"));
    assert!(idx.delete(live_id));
    assert_eq!(idx.doc_count(), 0);
}

#[test]
fn array_order_by_and_keyset_limit1_matches_full_order_including_empty_arrays() {
    let idx = ConcurrentIndex::builder()
        .fields(["id", "tags"])
        .build()
        .unwrap();

    let d0 = idx.insert_str(r#"{"id":0,"tags":["z","a"]}"#).unwrap();
    let d1 = idx.insert_str(r#"{"id":1,"tags":["m"]}"#).unwrap();
    let d2 = idx.insert_str(r#"{"id":2,"tags":[]}"#).unwrap();
    idx.flush().unwrap();
    let d3 = idx.insert_str(r#"{"id":3,"tags":["a","b"]}"#).unwrap();
    let d4 = idx.insert_str(r#"{"id":4,"tags":null}"#).unwrap();
    let d5 = idx.insert_str(r#"{"id":5}"#).unwrap();

    for dir in [Order::Asc, Order::Desc] {
        let full = idx.order_by("tags", dir).doc_ids();
        assert_eq!(full.len(), 6);
        // Empty array `d2` must come BEFORE Null `d4` and Missing `d5`.
        assert_eq!(&full[3..], &[d2, d4, d5], "tail order mismatch for {dir}");
        if dir == Order::Asc {
            // Canonical min keys: d0="a", d3="a" (tie by gid ASC -> d0, d3), d1="m".
            assert_eq!(&full[..3], &[d0, d3, d1]);
        } else {
            // Canonical max keys: d0="z", d1="m", d3="b".
            assert_eq!(&full[..3], &[d0, d1, d3]);
        }

        // Walk page-by-page with limit(1) + after(next_cursor()) -> must match `full` 100%!
        let mut walked = Vec::new();
        let mut seen_empty_cursor = false;
        let mut cursor: Option<Cursor> = None;
        loop {
            let mut q = idx.order_by("tags", dir).limit(1);
            if let Some(c) = cursor.take() {
                q = q.after(c);
            }
            let page = q.doc_ids();
            if page.is_empty() {
                break;
            }
            walked.extend(page);
            cursor = q.next_cursor();
            if cursor.as_ref().is_some_and(|c| c.kind == CursorKind::EmptyArray) {
                seen_empty_cursor = true;
            }
        }
        assert!(seen_empty_cursor, "expected CursorKind::EmptyArray during {dir} walk");
        assert_eq!(walked, full, "limit(1) keyset walk diverged from full ORDER BY for {dir}");
    }
}

#[test]
fn unordered_after_cursor_visits_every_doc_without_drops() {
    let idx = ConcurrentIndex::builder()
        .fields(["grp", "title"])
        .build()
        .unwrap();

    for i in 0..7 {
        idx.insert_str(&format!(r#"{{"grp":"a","title":"item_{i}"}}"#))
            .unwrap();
        if i == 3 {
            idx.flush().unwrap();
        }
    }

    let expected = idx.eq("grp", "a").doc_ids();
    assert_eq!(expected.len(), 7);

    let mut walked = Vec::new();
    let mut cursor: Option<Cursor> = None;
    loop {
        let mut q = idx.eq("grp", "a").limit(2);
        if let Some(c) = cursor.take() {
            q = q.after(c);
        }
        let page = q.doc_ids();
        if page.is_empty() {
            break;
        }
        walked.extend(page);
        cursor = q.next_cursor();
    }
    assert_eq!(walked, expected);
}

#[test]
fn projections_select_covering_hybrid_and_selective_work() {
    let idx = ConcurrentIndex::builder()
        .fields(["score", "title"])
        .build()
        .unwrap();

    idx.insert_str(r#"{"score":10,"title":"Alpha","extra":"e1"}"#)
        .unwrap();
    idx.insert_str(r#"{"score":20,"title":"Beta","extra":"e2"}"#)
        .unwrap();
    idx.insert_str(r#"{"score":null,"title":"Gamma"}"#)
        .unwrap();
    idx.compact().unwrap();

    let snap = idx.snapshot();
    // Covering SSTable scalar Int column -> CoveringIndex!
    let cov_plan = snap.all().explain_projection(&["score"]).unwrap();
    assert_eq!(cov_plan.strategy, ProjectionStrategy::CoveringIndex);
    let rows = snap.order_by("score", Order::Asc).select(&["score"]).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].get("score"), Some(&ProjectedValue::Int(10)));
    assert_eq!(rows[1].get("score"), Some(&ProjectedValue::Int(20)));
    assert_eq!(rows[2].get("score"), Some(&ProjectedValue::Null));

    // Hybrid (covered `score` + unindexed `extra`)!
    let hyb_plan = snap.all().explain_projection(&["score", "extra"]).unwrap();
    assert_eq!(hyb_plan.strategy, ProjectionStrategy::HybridCoveringAndExtract);
    let hrows = snap
        .order_by("score", Order::Asc)
        .project(&["score", "extra"])
        .unwrap();
    assert_eq!(hrows[0].to_json_string(), r#"{"score":10,"extra":"e1"}"#);
    assert_eq!(hrows[2].get("extra"), Some(&ProjectedValue::Missing));

    // Malformed field path in builder or projection returns InvalidSchema!
    assert!(matches!(
        snap.all().select(&[".a..b."]),
        Err(Error::InvalidSchema(_))
    ));
    assert!(matches!(
        ConcurrentIndex::builder().field(".a..b.").build(),
        Err(Error::InvalidSchema(_))
    ));
}

#[test]
fn all_four_scalar_types_support_covering_projection_after_compact() {
    let idx = ConcurrentIndex::builder()
        .fields(["i", "f", "s", "b"])
        .build()
        .unwrap();

    idx.insert_str(r#"{"i":42,"f":3.5,"s":"hello","b":true}"#)
        .unwrap();
    idx.insert_str(r#"{"i":7,"f":9007199254740993,"s":"world","b":false}"#)
        .unwrap();
    idx.compact().unwrap();

    let snap = idx.snapshot();
    let plan = snap.all().explain_projection(&["i", "f", "s", "b"]).unwrap();
    assert_eq!(plan.strategy, ProjectionStrategy::CoveringIndex);
    assert_eq!(plan.covered_fields, vec!["i", "f", "s", "b"]);
    assert!(plan.extracted_fields.is_empty());

    let rows = snap
        .order_by("i", Order::Asc)
        .select(&["i", "f", "s", "b"])
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].get("i"), Some(&ProjectedValue::Int(7)));
    assert_eq!(
        rows[0].get("f"),
        Some(&ProjectedValue::Int(9_007_199_254_740_993))
    );
    assert_eq!(rows[0].get("s"), Some(&ProjectedValue::Str("world".into())));
    assert_eq!(rows[0].get("b"), Some(&ProjectedValue::Bool(false)));
    assert_eq!(rows[1].get("i"), Some(&ProjectedValue::Int(42)));
    assert_eq!(rows[1].get("f"), Some(&ProjectedValue::Float(3.5)));
    assert_eq!(rows[1].get("s"), Some(&ProjectedValue::Str("hello".into())));
    assert_eq!(rows[1].get("b"), Some(&ProjectedValue::Bool(true)));
}

#[test]
fn composite_multi_column_index_pushdown_and_compaction() {
    use crate::query::{OrderStrategy, PlanStrategy};

    let idx = ConcurrentIndex::builder()
        .fields(["region", "latency", "id"])
        .composite_index("region_latency", ["region", "latency"])
        .build()
        .unwrap();

    assert_eq!(idx.composite_index_names(), vec!["region_latency"]);

    let d0 = idx
        .insert_str(r#"{"id":"a","region":"us","latency":120}"#)
        .unwrap();
    let d1 = idx
        .insert_str(r#"{"id":"b","region":"us","latency":45}"#)
        .unwrap();
    let _d2 = idx
        .insert_str(r#"{"id":"c","region":"eu","latency":30}"#)
        .unwrap();
    idx.flush().unwrap();

    // Mix flushed SSTable + live MemTable docs.
    let d3 = idx
        .insert_str(r#"{"id":"d","region":"us","latency":80}"#)
        .unwrap();
    let d4 = idx
        .insert_str(r#"{"id":"e","region":"us","latency":200}"#)
        .unwrap();

    let check = |stage: &str| {
        let snap = idx.snapshot();
        assert_eq!(snap.composite_index_names(), vec!["region_latency"]);
        let q = snap
            .eq("region", "us")
            .and("latency", Op::Lt, 150)
            .order_by("latency", Order::Asc);
        let plan = q.explain();
        assert_eq!(
            plan.steps[0].strategy,
            PlanStrategy::CompositeEqRangeScan,
            "{stage}: expected CompositeEqRangeScan"
        );
        assert_eq!(
            plan.order.as_ref().map(|o| o.strategy),
            Some(OrderStrategy::CompositeRangeOrderPushdown),
            "{stage}: expected CompositeRangeOrderPushdown"
        );
        assert_eq!(q.doc_ids(), vec![d1, d3, d0], "{stage}: ordered IDs");

        // Prefix-only reuse + ORDER BY on second column.
        let pq = snap.eq("region", "us").order_by("latency", Order::Asc);
        let pplan = pq.explain();
        assert_eq!(
            pplan.steps[0].strategy,
            PlanStrategy::CompositePrefixScan,
            "{stage}: expected CompositePrefixScan"
        );
        assert_eq!(
            pplan.order.as_ref().map(|o| o.strategy),
            Some(OrderStrategy::CompositeRangeOrderPushdown),
            "{stage}: expected CompositeRangeOrderPushdown on prefix"
        );
        assert_eq!(pq.doc_ids(), vec![d1, d3, d0, d4], "{stage}: prefix IDs");
    };

    check("mixed-memtable-and-sstable");
    idx.flush().unwrap();
    check("multi-sstable");
    idx.compact().unwrap();
    assert_eq!(idx.sstable_count(), 1);
    check("post-compact");

    // Delete d3 and verify composite visibility updates immediately & survives compact.
    assert!(idx.delete(d3));
    assert_eq!(
        idx.eq("region", "us")
            .and("latency", Op::Lt, 150)
            .order_by("latency", Order::Asc)
            .doc_ids(),
        vec![d1, d0]
    );
    idx.compact().unwrap();
    assert_eq!(
        idx.eq("region", "us")
            .and("latency", Op::Lt, 150)
            .order_by("latency", Order::Asc)
            .doc_ids(),
        vec![d1, d0]
    );
}

#[test]
fn fulltext_and_corpus_wide_bm25_across_live_flush_compact() {
    use crate::query::PlanStrategy;

    let idx = ConcurrentIndex::builder()
        .fields(["id", "category"])
        .fulltext_field("body")
        .build()
        .unwrap();

    assert_eq!(idx.fulltext_fields(), vec!["body"]);

    let d0 = idx
        .insert_str(r#"{"id":"0","category":"db","body":"fast rust lsm tree storage engine"}"#)
        .unwrap();
    let d1 = idx
        .insert_str(r#"{"id":"1","category":"db","body":"rust storage fast engine"}"#)
        .unwrap();
    let d2 = idx
        .insert_str(r#"{"id":"2","category":"db","body":"fast rust fast rust storage"}"#)
        .unwrap();
    idx.flush().unwrap();

    // Live MemTable doc alongside flushed SSTable.
    let d3 = idx
        .insert_str(r#"{"id":"3","category":"web","body":"fast rust http server"}"#)
        .unwrap();

    let verify = |stage: &str| {
        let snap = idx.snapshot();
        // match_all
        assert_eq!(
            snap.match_all("body", "fast rust").doc_ids(),
            vec![d0, d1, d2, d3],
            "{stage}: match_all"
        );
        // match_phrase: adjacent "fast rust" matches d0, d2, d3 — NOT d1 ("rust storage fast")!
        let pq = snap.match_phrase("body", "fast rust");
        assert_eq!(pq.explain().steps[0].strategy, PlanStrategy::FullTextMatchPhrase);
        assert_eq!(pq.doc_ids(), vec![d0, d2, d3], "{stage}: match_phrase");
        // Compound scalar + fulltext
        assert_eq!(
            snap.eq("category", "db")
                .and_match_phrase("body", "fast rust")
                .doc_ids(),
            vec![d0, d2],
            "{stage}: compound scalar + phrase"
        );
        // match_any
        assert_eq!(
            snap.match_any("body", "lsm http").doc_ids(),
            vec![d0, d3],
            "{stage}: match_any"
        );
        // Corpus-wide Okapi BM25: d2 repeats "fast rust" twice so ranks #1!
        let hits = snap.search_bm25("body", "fast rust", 10).unwrap();
        assert_eq!(hits.len(), 4, "{stage}: bm25 count");
        assert_eq!(hits[0].doc_id, d2, "{stage}: d2 should rank #1");
        assert!(hits[0].score > hits[1].score, "{stage}: strict bm25 desc");
        // Unknown fulltext field returns UnknownField error.
        assert!(matches!(
            snap.search_bm25("category", "db", 5),
            Err(Error::UnknownField(_))
        ));
    };

    verify("mixed-memtable-and-sstable");
    idx.flush().unwrap();
    verify("multi-sstable");
    idx.compact().unwrap();
    verify("post-compact");

    // Delete d2 and verify BM25 and match_phrase immediately reflect the tombstone.
    assert!(idx.delete(d2));
    let hits = idx.search_bm25("body", "fast rust", 10).unwrap();
    assert!(!hits.iter().any(|h| h.doc_id == d2));
    assert_eq!(idx.match_phrase("body", "fast rust").doc_ids(), vec![d0, d3]);
}

#[test]
fn lossless_mixed_int_float_and_unicode_ilike_survive_flush_and_compact() {
    let idx = ConcurrentIndex::builder()
        .fields(["n", "word"])
        .build()
        .unwrap();

    let big_exact: i64 = 9_007_199_254_740_993; // 2^53 + 1
    let big_neighbor: i64 = 9_007_199_254_740_992; // 2^53

    let d_float = idx
        .insert_str(r#"{"n":1.5,"word":"Kite"}"#)
        .unwrap();
    let d_big = idx
        .insert_str(r#"{"n":9007199254740993,"word":"\u212Aite"}"#)
        .unwrap();

    let verify = |stage: &str| {
        assert_eq!(idx.eq("n", big_neighbor).doc_ids(), Vec::<u64>::new(), "{stage}: 2^53 must not alias 2^53+1");
        assert_eq!(idx.eq("n", big_exact).doc_ids(), vec![d_big], "{stage}: 2^53+1 exact match");
        assert_eq!(idx.eq("n", 1.5f64).doc_ids(), vec![d_float], "{stage}: float match");
        assert_eq!(
            idx.all().order_by("n", Order::Asc).doc_ids(),
            vec![d_float, d_big],
            "{stage}: order_by"
        );
        assert_eq!(
            idx.all().max("n"),
            Some(crate::query::AggValue::Int(big_exact)),
            "{stage}: exact i64 max"
        );
        // Unicode Kelvin sign U+212A ('K') case-folds to 'k' in ILIKE!
        assert_eq!(
            idx.ilike("word", "ki*").doc_ids(),
            vec![d_float, d_big],
            "{stage}: unicode ilike"
        );
    };

    verify("live-memtable");
    idx.flush().unwrap();
    verify("post-flush");
    idx.compact().unwrap();
    verify("post-compact");
}
