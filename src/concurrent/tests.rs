//! Unit, parity, MVCC linearizability, and multi-threaded stress tests for
//! [`super::ConcurrentIndex`], [`super::Snapshot`], [`super::SnapshotQuery`],
//! and [`super::ConcurrentQuery`].

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering as AtomicOrdering};
use std::sync::{Arc, Barrier};

use crate::ds::FlatSet;
use crate::error::Error;
use crate::format::FieldType;
use crate::query::{AggValue, Cursor, GroupKey, Op, Order, PlanStrategy};
use crate::Index;

use super::{ConcurrentIndex, DEFAULT_FLUSH_THRESHOLD_DOCS};

#[test]
fn builder_crud_flush_compact_and_save_roundtrip() {
    let idx = ConcurrentIndex::builder()
        .fields(["id", "title", "score", "active"])
        .flush_threshold_docs(DEFAULT_FLUSH_THRESHOLD_DOCS)
        .build()
        .unwrap();

    let id0 = idx
        .insert_str(r#"{"id":"a","title":"Alpha","score":10,"active":true}"#)
        .unwrap();
    let id1 = idx
        .insert_str(r#"{"id":"b","title":"Beta","score":20,"active":false}"#)
        .unwrap();
    let id2 = idx
        .insert_str(r#"{"id":"c","title":"Gamma","score":30,"active":true}"#)
        .unwrap();

    assert_eq!(idx.doc_count(), 3);
    assert_eq!(idx.eq("title", "Beta").doc_ids(), vec![id1]);
    assert!(idx.doc_str(id0).unwrap().contains("Alpha"));

    // Snapshot taken before update/delete stays isolated.
    let snap_before = idx.snapshot();

    let id1_new = idx
        .update_str(id1, r#"{"id":"b","title":"Beta V2","score":25,"active":true}"#)
        .unwrap();
    assert!(idx.delete(id0));
    assert!(!idx.delete(id0));

    assert_eq!(snap_before.doc_count(), 3);
    assert_eq!(snap_before.eq("title", "Beta").doc_ids(), vec![id1]);
    assert_eq!(idx.doc_count(), 2);
    assert_eq!(idx.eq("title", "Beta").count(), 0);
    assert_eq!(idx.eq("title", "Beta V2").doc_ids(), vec![id1_new]);

    // Flush + add more + flush + compact.
    idx.flush().unwrap();
    assert_eq!(idx.sstable_count(), 1);
    assert_eq!(idx.active_memtable_docs(), 0);

    let id3 = idx
        .insert_str(r#"{"id":"d","title":"Delta","score":40,"active":true}"#)
        .unwrap();
    idx.flush().unwrap();
    assert_eq!(idx.sstable_count(), 2);

    idx.compact().unwrap();
    assert_eq!(idx.sstable_count(), 1);
    assert_eq!(idx.doc_count(), 3);
    assert_eq!(
        idx.order_by("score", Order::Asc).doc_ids(),
        vec![id1_new, id2, id3]
    );

    // Export to immutable Index and verify queries match.
    let exported = idx.to_index().unwrap();
    assert_eq!(exported.doc_count(), 3);
    assert_eq!(exported.eq("title", "Delta").count(), 1);

    // Save + reopen roundtrip.
    let tmp = std::env::temp_dir().join(format!(
        "json_indexer_v2_conc_rt_{}.jidx",
        std::process::id()
    ));
    idx.save(&tmp).unwrap();
    let reopened = Index::open(&tmp).unwrap();
    let _ = std::fs::remove_file(&tmp);
    assert_eq!(reopened.doc_count(), 3);
    assert_eq!(reopened.eq("title", "Beta V2").count(), 1);
}

#[test]
fn from_json_from_index_and_insert_batch_json_work() {
    let base = br#"[
        {"id": 1, "name": "Alice", "score": 10},
        {"id": 2, "name": "Bob", "score": 20}
    ]"#;
    let idx = ConcurrentIndex::from_json(["id", "name", "score"], base).unwrap();
    assert_eq!(idx.doc_count(), 2);
    assert_eq!(idx.sstable_count(), 1);
    assert_eq!(idx.field_type("score"), Some(FieldType::Int));

    let added = idx
        .insert_batch_json(
            br#"{"id": 3, "name": "Cara", "score": 30.5}
                {"id": 4, "name": "Dan", "score": 15.0}"#,
        )
        .unwrap();
    assert_eq!(added.len(), 2);
    assert_eq!(idx.doc_count(), 4);
    assert_eq!(idx.sstable_count(), 2);

    // Cross-segment Int + Float compaction promotes score to Float cleanly.
    idx.compact().unwrap();
    assert_eq!(idx.sstable_count(), 1);
    assert_eq!(
        idx.order_by("score", Order::Asc).doc_ids(),
        vec![0, 3, 1, 2]
    );

    // Wrap an existing static Index.
    let static_idx = idx.to_index().unwrap();
    let wrapped = ConcurrentIndex::from_index(static_idx);
    assert_eq!(wrapped.doc_count(), 4);
    let extra = wrapped
        .insert_str(r#"{"id": 5, "name": "Eve", "score": 5.0}"#)
        .unwrap();
    assert_eq!(wrapped.doc_count(), 5);
    assert_eq!(wrapped.order_by("score", Order::Asc).limit(1).doc_ids(), vec![extra]);
}

#[test]
fn round2_verbs_match_static_index_across_memtable_flush_and_compact() {
    let docs = [
        r#"{"id":1,"title":"Jumanji","cat":"adv","rating":8,"tags":["adventure","family"]}"#,
        r#"{"id":2,"title":"jumanji: next level","cat":"adv","rating":7,"tags":["adventure","comedy"]}"#,
        r#"{"id":3,"title":"Shazam!","cat":"act","rating":7,"tags":["action","comedy"]}"#,
        r#"{"id":4,"title":"Empty Tags","cat":null,"rating":null,"tags":[]}"#,
        r#"{"id":5,"title":"Sparse Doc"}"#,
        r#"{"id":6,"title":"The Jungle Book","cat":"fam","rating":9,"tags":["adventure","family","classic"]}"#,
    ];

    let joined_json = format!("[{}]", docs.join(","));
    let static_idx = Index::builder()
        .fields(["id", "title", "cat", "rating", "tags"])
        .from_json(&joined_json)
        .unwrap();

    let conc = ConcurrentIndex::builder()
        .fields(["id", "title", "cat", "rating", "tags"])
        .build()
        .unwrap();

    // Split inserts across active MemTable + flushed SSTable to exercise multi-segment execution.
    for &d in &docs[..3] {
        conc.insert_str(d).unwrap();
    }
    conc.flush().unwrap();
    for &d in &docs[3..] {
        conc.insert_str(d).unwrap();
    }

    let check_all = |c: &ConcurrentIndex, stage: &str| {
        // 1. NE & NOT (exclude null & missing)
        assert_eq!(
            c.ne("cat", "adv").doc_ids(),
            static_idx.ne("cat", "adv").doc_ids().into_iter().map(u64::from).collect::<Vec<_>>(),
            "ne mismatch at {stage}"
        );
        assert_eq!(
            c.not("rating", Op::Gt, 7).doc_ids(),
            static_idx
                .not("rating", Op::Gt, 7)
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "not mismatch at {stage}"
        );

        // 2. IN & NOT IN
        assert_eq!(
            c.in_values("cat", ["adv", "fam", "adv"]).doc_ids(),
            static_idx
                .in_values("cat", ["adv", "fam", "adv"])
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "in_values mismatch at {stage}"
        );
        assert_eq!(
            c.not_in("cat", ["adv"]).doc_ids(),
            static_idx
                .not_in("cat", ["adv"])
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "not_in mismatch at {stage}"
        );

        // 3. EXISTS / IS_NULL / IS_MISSING (3-state presence incl. empty array `[]`)
        assert_eq!(
            c.exists("tags").doc_ids(),
            static_idx.exists("tags").doc_ids().into_iter().map(u64::from).collect::<Vec<_>>(),
            "exists(tags) mismatch at {stage}"
        );
        assert_eq!(
            c.is_null("cat").doc_ids(),
            static_idx.is_null("cat").doc_ids().into_iter().map(u64::from).collect::<Vec<_>>(),
            "is_null(cat) mismatch at {stage}"
        );
        assert_eq!(
            c.is_missing("cat").doc_ids(),
            static_idx.is_missing("cat").doc_ids().into_iter().map(u64::from).collect::<Vec<_>>(),
            "is_missing(cat) mismatch at {stage}"
        );
        assert_eq!(
            c.is_missing("tags").doc_ids(),
            static_idx.is_missing("tags").doc_ids().into_iter().map(u64::from).collect::<Vec<_>>(),
            "is_missing(tags) mismatch at {stage}"
        );

        // 4. CONTAINS & ILIKE
        assert_eq!(
            c.ilike("title", "jumanji*").doc_ids(),
            static_idx
                .ilike("title", "jumanji*")
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "ilike mismatch at {stage}"
        );
        assert_eq!(
            c.contains("title", "Jungle").doc_ids(),
            static_idx
                .contains("title", "Jungle")
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "contains mismatch at {stage}"
        );

        // 5. ARRAY_CONTAINS & ARRAY_CONTAINS_ALL
        assert_eq!(
            c.array_contains("tags", "adventure").doc_ids(),
            static_idx
                .array_contains("tags", "adventure")
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "array_contains mismatch at {stage}"
        );
        assert_eq!(
            c.array_contains_all("tags", ["adventure", "family"]).doc_ids(),
            static_idx
                .array_contains_all("tags", ["adventure", "family"])
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect::<Vec<_>>(),
            "array_contains_all mismatch at {stage}"
        );
        assert_eq!(
            c.array_contains_all("tags", Vec::<&str>::new()).count(),
            0,
            "empty array_contains_all mismatch at {stage}"
        );

        // 6. Deterministic ORDER BY (NULLS LAST, tie-broken by doc_id ASC) + OFFSET + KEYSET
        for dir in [Order::Asc, Order::Desc] {
            let expected: Vec<u64> = static_idx
                .order_by("rating", dir)
                .doc_ids()
                .into_iter()
                .map(u64::from)
                .collect();
            assert_eq!(
                c.order_by("rating", dir).doc_ids(),
                expected,
                "order_by({dir}) mismatch at {stage}"
            );
            assert_eq!(
                c.order_by("rating", dir).offset(2).limit(3).doc_ids(),
                expected[2..5].to_vec(),
                "offset/limit({dir}) mismatch at {stage}"
            );

            // Keyset pagination walking page size 2 across values, null, and missing!
            let mut walked = Vec::new();
            let mut cursor: Option<Cursor> = None;
            loop {
                let mut q = c.order_by("rating", dir).limit(2);
                if let Some(cur) = cursor.take() {
                    q = q.after(cur);
                }
                let page = q.doc_ids();
                if page.is_empty() {
                    break;
                }
                walked.extend(page);
                cursor = q.next_cursor();
                assert!(cursor.is_some());
            }
            assert_eq!(walked, expected, "keyset walk({dir}) mismatch at {stage}");
        }

        // 7. Pushdown aggregations & GROUP BY
        assert_eq!(c.all().stats("rating"), static_idx.all().stats("rating"), "stats at {stage}");
        assert_eq!(c.all().min("title"), static_idx.all().min("title"), "min at {stage}");
        assert_eq!(c.all().max("title"), static_idx.all().max("title"), "max at {stage}");
        assert_eq!(
            c.all().group_by("cat").count(),
            static_idx.all().group_by("cat").count(),
            "group_by count at {stage}"
        );
        assert_eq!(
            c.all().group_by("cat").top_k(2),
            static_idx.all().group_by("cat").top_k(2),
            "group_by top_k at {stage}"
        );
        assert_eq!(
            c.all().group_by("cat").stats("rating"),
            static_idx.all().group_by("cat").stats("rating"),
            "group_by stats at {stage}"
        );

        // 8. Compound combinators + EXPLAIN
        let plan = c
            .ilike("title", "jumanji*")
            .and_array_contains("tags", "adventure")
            .and_exists("rating")
            .order_by("rating", Order::Desc)
            .offset(0)
            .limit(5)
            .explain();
        assert_eq!(plan.steps.len(), 3);
        assert_eq!(plan.steps[0].strategy, PlanStrategy::IndexPrefixMultiBranch);
        assert!(plan.segments.is_some());
        assert!(plan.to_string().contains("SEGMENTS:"));
    };

    check_all(&conc, "mixed_sst_and_memtable");
    conc.flush().unwrap();
    check_all(&conc, "after_second_flush");
    conc.compact().unwrap();
    check_all(&conc, "after_compact");
}

#[test]
fn arrays_survive_update_delete_flush_and_compact() {
    let idx = ConcurrentIndex::builder()
        .fields(["id", "tags"])
        .build()
        .unwrap();

    let d0 = idx.insert_str(r#"{"id":0,"tags":["rust","lsm","rust"]}"#).unwrap();
    let d1 = idx.insert_str(r#"{"id":1,"tags":["rust","mvcc"]}"#).unwrap();
    let d2 = idx.insert_str(r#"{"id":2,"tags":[]}"#).unwrap();
    idx.flush().unwrap();

    // Duplicates inside one doc's array never duplicate the doc_id.
    assert_eq!(idx.array_contains("tags", "rust").doc_ids(), vec![d0, d1]);
    assert_eq!(idx.exists("tags").doc_ids(), vec![d0, d1, d2]);

    // Update d0's tags and delete d1, then compact.
    let d0_v2 = idx
        .update_str(d0, r#"{"id":0,"tags":["mvcc","simd"]}"#)
        .unwrap();
    assert!(idx.delete(d1));
    idx.flush().unwrap();
    idx.compact().unwrap();

    assert_eq!(idx.array_contains("tags", "rust").count(), 0);
    assert_eq!(idx.array_contains("tags", "mvcc").doc_ids(), vec![d0_v2]);
    assert_eq!(
        idx.array_contains_all("tags", ["mvcc", "simd"]).doc_ids(),
        vec![d0_v2]
    );
    assert_eq!(idx.exists("tags").doc_ids(), vec![d2, d0_v2]);
}

#[test]
fn group_by_and_unindexed_field_fallbacks_work() {
    let idx = ConcurrentIndex::builder().fields(["cat"]).build().unwrap();
    idx.insert_str(r#"{"cat":"a","price":10,"extra":1}"#).unwrap();
    idx.insert_str(r#"{"cat":"a","price":30,"extra":3}"#).unwrap();
    idx.insert_str(r#"{"cat":"b","price":20,"extra":2}"#).unwrap();
    idx.insert_str(r#"{"cat":null,"price":5}"#).unwrap();
    idx.insert_str(r#"{"price":15}"#).unwrap();
    idx.flush().unwrap();
    idx.insert_str(r#"{"cat":"b","price":40,"extra":4}"#).unwrap();

    let stats = idx.all().stats("price");
    assert_eq!(stats.count, 6);
    assert_eq!(stats.sum, Some(120.0));
    assert_eq!(stats.avg, Some(20.0));
    assert_eq!(stats.min, Some(AggValue::Int(5)));
    assert_eq!(stats.max, Some(AggValue::Int(40)));

    let grouped = idx.all().group_by("cat").stats("price");
    assert_eq!(grouped.len(), 4); // "a", "b", Null, Missing
    assert_eq!(grouped[0].key, GroupKey::Value(AggValue::Str("a".into())));
    assert_eq!(grouped[0].sum, Some(40.0));
    assert_eq!(grouped[1].key, GroupKey::Value(AggValue::Str("b".into())));
    assert_eq!(grouped[1].sum, Some(60.0));
    assert_eq!(grouped[2].key, GroupKey::Null);
    assert_eq!(grouped[2].sum, Some(5.0));
    assert_eq!(grouped[3].key, GroupKey::Missing);
    assert_eq!(grouped[3].sum, Some(15.0));

    // Unindexed ORDER BY + keyset pagination.
    let ordered = idx.order_by("extra", Order::Asc).doc_ids();
    assert_eq!(ordered, vec![0, 2, 1, 5, 3, 4]);
}

#[test]
fn strict_rfc8259_and_atomic_batch_rollback() {
    let idx = ConcurrentIndex::builder().build().unwrap(); // 0 indexed fields!
    assert!(matches!(
        idx.insert_str(r#"{"bad": 01}"#),
        Err(Error::InvalidJson(_))
    ));
    assert!(matches!(
        idx.insert_str(r#"{"bad": "\uD800"}"#),
        Err(Error::InvalidJson(_))
    ));
    assert_eq!(idx.doc_count(), 0);

    let typed = ConcurrentIndex::builder()
        .typed_field("n", FieldType::Int)
        .build()
        .unwrap();
    let res = typed.insert_batch_str(&[r#"{"n": 1}"#, r#"{"n": "oops"}"#]);
    assert!(matches!(res, Err(Error::TypeMismatch { .. })));
    // Atomic rollback: zero documents committed!
    assert_eq!(typed.doc_count(), 0);

    let ok = typed
        .insert_batch_str(&[r#"{"n": 10}"#, r#"{"n": 20}"#])
        .unwrap();
    assert_eq!(ok.len(), 2);
    assert_eq!(typed.doc_count(), 2);
}

#[test]
fn with_doc_raw_callback_can_call_flush_and_compact_without_deadlock() {
    let idx = ConcurrentIndex::builder().fields(["k"]).build().unwrap();
    let id0 = idx.insert_str(r#"{"k": 1}"#).unwrap();
    let id1 = idx.insert_str(r#"{"k": 2}"#).unwrap();

    // Callback calls flush(), insert(), and compact() — must never deadlock!
    let saw = idx
        .with_doc_raw(id0, |bytes| {
            let s = std::str::from_utf8(bytes).unwrap().to_owned();
            idx.flush().unwrap();
            let _ = idx.insert_str(r#"{"k": 3}"#).unwrap();
            idx.flush().unwrap();
            idx.compact().unwrap();
            s
        })
        .unwrap();
    assert!(saw.contains("\"k\": 1"));
    assert!(idx.doc_str(id1).unwrap().contains("\"k\": 2"));
    assert_eq!(idx.doc_count(), 3);
}

#[test]
fn atomic_update_raw_never_exposes_duplicates_or_gaps() {
    let idx = Arc::new(
        ConcurrentIndex::builder()
            .fields(["k", "ver"])
            .build()
            .unwrap(),
    );
    let initial_id = idx.insert_str(r#"{"k":"hot","ver":0}"#).unwrap();
    let done = Arc::new(AtomicBool::new(false));
    let checks = Arc::new(AtomicUsize::new(0));

    std::thread::scope(|s| {
        for _ in 0..4 {
            let idx = Arc::clone(&idx);
            let done = Arc::clone(&done);
            let checks = Arc::clone(&checks);
            s.spawn(move || {
                while !done.load(AtomicOrdering::Acquire) {
                    let snap = idx.snapshot();
                    let matches = snap.eq("k", "hot").doc_ids();
                    assert_eq!(
                        matches.len(),
                        1,
                        "atomic update_raw violated MVCC isolation: saw {matches:?}"
                    );
                    checks.fetch_add(1, AtomicOrdering::Relaxed);
                }
            });
        }

        let mut cur_id = initial_id;
        for v in 1..=250 {
            cur_id = idx
                .update_str(cur_id, &format!(r#"{{"k":"hot","ver":{v}}}"#))
                .unwrap();
            if v % 50 == 0 {
                idx.flush().unwrap();
            }
        }
        done.store(true, AtomicOrdering::Release);
    });

    assert!(checks.load(AtomicOrdering::Relaxed) > 0);
    assert_eq!(idx.eq("k", "hot").count(), 1);
    assert_eq!(idx.eq("ver", 250).count(), 1);
}

#[test]
fn with_doc_raw_linearizable_with_snapshot_during_concurrent_delete() {
    // Regression test for Round-2 MVCC micro-case #1:
    // If `with_doc_raw(id)` returns `None` (observed delete), then any
    // subsequent `snapshot().doc_raw(id)` MUST also return `None` (never revert
    // to seeing the doc alive due to observing delete before `visible_seq` moved).
    let idx = Arc::new(ConcurrentIndex::builder().fields(["k"]).build().unwrap());
    let rounds = 200;

    for r in 0..rounds {
        let id = idx.insert_str(&format!(r#"{{"k":{r}}}"#)).unwrap();
        let barrier = Arc::new(Barrier::new(3));
        let idx_del = Arc::clone(&idx);
        let idx_rd1 = Arc::clone(&idx);
        let idx_rd2 = Arc::clone(&idx);
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);

        std::thread::scope(|s| {
            s.spawn(move || {
                b1.wait();
                assert!(idx_del.delete(id));
            });
            s.spawn(move || {
                b2.wait();
                for _ in 0..64 {
                    if idx_rd1.with_doc_raw(id, |b| b.len()).is_none() {
                        // Once `with_doc_raw` sees the delete, `snapshot()` MUST agree!
                        let snap = idx_rd1.snapshot();
                        assert!(
                            snap.doc_raw(id).is_none(),
                            "snapshot saw doc {id} alive after with_doc_raw saw it deleted"
                        );
                        break;
                    }
                }
            });
            barrier.wait();
            for _ in 0..64 {
                if idx_rd2.snapshot().doc_raw(id).is_none() {
                    assert!(
                        idx_rd2.with_doc_raw(id, |b| b.len()).is_none(),
                        "with_doc_raw saw doc {id} alive after snapshot saw it deleted"
                    );
                    break;
                }
            }
        });
    }
}

#[test]
fn losing_concurrent_delete_waits_for_visibility_before_returning_false() {
    // Regression test for Round-2 MVCC micro-case #2:
    // Four threads race on `delete(id)` behind a `Barrier`. Exactly ONE returns
    // `true` and THREE return `false`. Every losing thread that observes `false`
    // immediately inspects `snapshot().doc_raw(id)` and `with_doc_raw(id)` and
    // MUST observe `None` (never stale live doc while winner is mid-commit).
    let idx = Arc::new(ConcurrentIndex::builder().fields(["k"]).build().unwrap());
    let contenders = 4;

    for r in 0..250 {
        let id = idx.insert_str(&format!(r#"{{"k":{r}}}"#)).unwrap();
        let barrier = Arc::new(Barrier::new(contenders));
        let winners = Arc::new(AtomicUsize::new(0));

        std::thread::scope(|s| {
            for _ in 0..contenders {
                let idx = Arc::clone(&idx);
                let b = Arc::clone(&barrier);
                let winners = Arc::clone(&winners);
                s.spawn(move || {
                    b.wait();
                    let won = idx.delete(id);
                    if won {
                        winners.fetch_add(1, AtomicOrdering::Relaxed);
                    } else {
                        // Linearizability invariant: losing delete returning `false`
                        // guarantees the delete is ALREADY visible!
                        assert!(
                            idx.snapshot().doc_raw(id).is_none(),
                            "losing delete saw doc {id} alive in snapshot at round {r}"
                        );
                        assert!(
                            idx.with_doc_raw(id, |raw| raw.len()).is_none(),
                            "losing delete saw doc {id} alive in with_doc_raw at round {r}"
                        );
                    }
                });
            }
        });

        assert_eq!(
            winners.load(AtomicOrdering::Relaxed),
            1,
            "exactly one thread must win delete({id})"
        );
    }
}

#[test]
fn heavy_multi_threaded_writers_readers_flush_compact_stress() {
    let idx = Arc::new(
        ConcurrentIndex::builder()
            .fields(["writer", "seq", "tag", "tags"])
            .flush_threshold_docs(200)
            .build()
            .unwrap(),
    );

    let writers = 4usize;
    let docs_per_writer = 80usize;
    let done = Arc::new(AtomicBool::new(false));
    let reader_queries = Arc::new(AtomicUsize::new(0));

    let inserted_per_writer: Vec<Vec<u64>> = std::thread::scope(|s| {
        // Spawn reader threads continuously exercising all query verbs + keyset + group_by.
        for _ in 0..3 {
            let idx = Arc::clone(&idx);
            let done = Arc::clone(&done);
            let rq = Arc::clone(&reader_queries);
            s.spawn(move || {
                while !done.load(AtomicOrdering::Acquire) {
                    let snap = idx.snapshot();
                    let total = snap.doc_count();
                    let q1 = snap.eq("writer", 0).count();
                    let q2 = snap.ne("writer", 0).count();
                    assert_eq!(q1 + q2, total);

                    let _ = snap.in_values("writer", [0, 1]).count();
                    let _ = snap.ilike("tag", "even*").count();
                    let _ = snap.contains("tag", "tag_").count();
                    let _ = snap.array_contains("tags", "shared").count();
                    let top = snap.order_by("seq", Order::Desc).limit(5);
                    let _ = top.doc_ids();
                    let _ = top.next_cursor();
                    let _ = snap.all().stats("seq");
                    let _ = snap.all().group_by("writer").count();
                    rq.fetch_add(1, AtomicOrdering::Relaxed);
                }
            });
        }

        // Spawn maintenance thread interleaving flush & compact.
        let idx_maint = Arc::clone(&idx);
        let done_maint = Arc::clone(&done);
        let maint_handle = s.spawn(move || {
            while !done_maint.load(AtomicOrdering::Acquire) {
                let _ = idx_maint.flush();
                let _ = idx_maint.compact();
                std::thread::yield_now();
            }
        });

        // Spawn concurrent writer threads.
        let mut w_handles = Vec::with_capacity(writers);
        for w in 0..writers {
            let idx = Arc::clone(&idx);
            w_handles.push(s.spawn(move || {
                let mut live_ids = Vec::with_capacity(docs_per_writer);
                for seq in 0..docs_per_writer {
                    let tag = if seq.is_multiple_of(2) {
                        format!("EVEN_tag_{w}")
                    } else {
                        format!("odd_tag_{w}")
                    };
                    let doc = format!(
                        r#"{{"writer":{w},"seq":{seq},"tag":"{tag}","tags":["shared","w{w}"]}}"#
                    );
                    let id = idx.insert_str(&doc).unwrap();
                    live_ids.push(id);
                }
                // Delete first 10 docs and update next 10 docs per writer.
                for id in live_ids.drain(0..10) {
                    assert!(idx.delete(id));
                }
                for slot in &mut live_ids[0..10] {
                    let updated = format!(
                        r#"{{"writer":{w},"seq":999,"tag":"EVEN_tag_upd","tags":["shared","updated"]}}"#
                    );
                    *slot = idx.update_str(*slot, &updated).unwrap();
                }
                live_ids
            }));
        }

        let results: Vec<Vec<u64>> = w_handles
            .into_iter()
            .map(|h| h.join().unwrap())
            .collect();
        done.store(true, AtomicOrdering::Release);
        maint_handle.join().unwrap();
        results
    });

    idx.flush().unwrap();
    idx.compact().unwrap();

    let mut expected_ids = FlatSet::new();
    for ids in &inserted_per_writer {
        for &id in ids {
            expected_ids.insert(id);
        }
    }

    assert_eq!(idx.doc_count(), expected_ids.len());
    assert_eq!(idx.doc_count(), writers * (docs_per_writer - 10));
    assert_eq!(idx.array_contains("tags", "shared").count(), expected_ids.len());
    assert_eq!(idx.array_contains("tags", "updated").count(), writers * 10);
    assert_eq!(idx.all().max("seq"), Some(AggValue::Int(999)));
    assert!(reader_queries.load(AtomicOrdering::Relaxed) > 0);
}
