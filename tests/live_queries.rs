#[path = "support/model.rs"]
mod model;
use json_index_codex::{Change, Direction::*, Index, Op, Query, Result, SharedIndex};
use model::Model;

use std::sync::Barrier;

const PATHS: [&str; 5] = ["attrs.labels", "attrs.labels.1", "title", "epoch", "slot"];
const A: &str = r#"{"attrs":{"labels":["sun","sun","moon"]},"title":"\u2600\ufe0f SUNrise","epoch":0,"slot":null}"#;
const B: &str = r#"{"attrs":{"labels":["rain","wind","rain"]},"title":"RAinBOW","epoch":1}"#;
const C: &str = r#"{"attrs":{"labels":[]},"title":"️Cold","epoch":2,"slot":4}"#;
const D: &str = r#"{"attrs":{"labels":["sun"]},"attrs":{},"title":"Rain","title":null,"epoch":3}"#;

fn assert_state<'a>(make: impl Fn() -> Query<'a, 'static>, count: usize) -> Result<()> {
    let sunny = make()
        .array_contains_all("attrs.labels", ["sun", "moon", "sun"])?
        .count();
    let rainy = make()
        .ilike("title", "*AiNBo?")?
        .array_contains("attrs.labels", "rain")?
        .count();
    assert!(matches!((sunny,rainy),(n,0)|(0,n) if n==count));
    assert_eq!(make().contains("title", "SUN")?.count(), sunny);
    assert_eq!(make().is_null("slot")?.count(), sunny);
    assert_eq!(make().is_missing("slot")?.count(), rainy);
    assert_eq!(make().not_in("epoch", [0, 0])?.count(), rainy);
    assert_eq!(make().not("epoch", Op::Eq, 1)?.count(), sunny);
    assert_eq!(make().sum("epoch")?, rainy as f64);
    assert_eq!(make().group_by("epoch")?.count().len(), 1);
    let q = make()
        .array_contains("attrs.labels", "sun")?
        .or()
        .is_missing("slot")?
        .or()
        .exists("title")?
        .order_by("epoch", Desc)?;
    let hits = q.collect();
    assert_eq!(hits.len(), count);
    assert!(hits.windows(2).all(|pair| pair[0].id < pair[1].id));
    assert!(hits.iter().all(|h| h.json == if sunny > 0 { A } else { B }));
    Ok(())
}

#[test]
fn replacing_a_whole_generation_never_tears_an_ordered_read_or_a_serialized_snapshot() -> Result<()>
{
    let shared = SharedIndex::new(PATHS, 13)?;
    let ids = (0..60).map(|i| format!("k-{i}")).collect::<Vec<_>>();
    let put = |doc| {
        ids.iter()
            .map(|id| Change::Put(id, doc))
            .collect::<Vec<_>>()
    };
    let a = put(A);
    let mut b = put(B);
    // Transient deletes and a put-then-delete must never be visible.
    b.splice(..0, ids.iter().step_by(2).map(|id| Change::Remove(id)));
    b.extend([Change::Put("extra", C), Change::Remove("extra")]);
    shared.batch(&a)?;
    let barrier = Barrier::new(4);
    std::thread::scope(|s| {
        s.spawn(|| {
            barrier.wait();
            for turn in 0..180 {
                shared.batch(if turn % 2 == 0 { &b } else { &a }).unwrap();
                if turn % 23 == 0 {
                    shared.compact().unwrap();
                }
            }
        });
        for _ in 0..3 {
            s.spawn(|| {
                barrier.wait();
                for turn in 0..80 {
                    let view = shared.read().unwrap();
                    assert_state(|| view.query(), ids.len()).unwrap();
                    if turn % 4 == 0 {
                        let data = view.snapshot().unwrap();
                        drop(view);
                        let local = Index::from_snapshot(data).unwrap();
                        assert_state(|| local.query(), ids.len()).unwrap();
                    }
                }
            });
        }
    });
    let _ = SharedIndex::from_snapshot(shared.snapshot()?)?;
    Ok(())
}

fn matches(q: Query<'_, '_>, want: &[&str]) {
    let hits = q.collect();
    assert_eq!(hits.len(), q.count());
    let mut ids = hits.into_iter().map(|h| h.id).collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, want);
}

fn check<'a>(q: impl Fn() -> Query<'a, 'static>, live: &Model<usize>) -> Result<()> {
    let ids = |states: &[usize]| {
        live.iter()
            .filter(|(_, v)| states.contains(v))
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>()
    };
    matches(q().ilike("title", "*SUN*")?, &ids(&[0]));
    matches(q().contains("title", "☀️ S")?, &ids(&[0]));
    matches(q().contains("title", "inB")?, &ids(&[1]));
    matches(q().contains("title", "Col")?, &ids(&[2]));
    matches(q().is_null("title")?, &ids(&[3]));
    matches(q().array_contains("attrs.labels", "rain")?, &ids(&[1]));
    matches(
        q().array_contains_all("attrs.labels", ["sun", "moon"])?,
        &ids(&[0]),
    );
    matches(q().filter("attrs.labels.1", Op::Eq, "sun")?, &ids(&[0]));
    matches(q().exists("attrs.labels")?, &ids(&[0, 1, 2]));
    matches(q().is_missing("attrs.labels")?, &ids(&[3]));
    matches(
        q().is_in("epoch", [0, 1, 1, 2])?
            .not_in("epoch", [1])?
            .or()
            .is_null("title")?,
        &ids(&[0, 2, 3]),
    );
    matches(
        q().array_contains("attrs.labels", "sun")?
            .or()
            .is_null("slot")?,
        &ids(&[0]),
    );
    let by_id = q().order_by_id().collect();
    assert!(
        by_id
            .iter()
            .map(|h| h.id)
            .eq(live.iter().map(|(id, _)| id.as_str()))
    );
    let gaps = q().order_by("slot", Asc)?.is_missing("slot")?.collect();
    assert!(
        gaps.iter().map(|h| h.id).eq(live
            .iter()
            .filter(|(_, v)| matches!(v, 1 | 3))
            .map(|(id, _)| id.as_str()))
    );
    let expected = live.values().copied().sum::<usize>();
    assert_eq!(q().stats("epoch")?.integer_sum, Some(expected as i128));
    Ok(())
}

#[test]
fn lazy_text_and_array_indexes_follow_swap_removes_replacements_and_compaction() -> Result<()> {
    let mut local = Index::new(PATHS)?;
    let shared = SharedIndex::new(PATHS, 5)?;
    let mut live = Model::new();
    let mut seed = 77u64;
    let docs = [A, B, C, D];
    for step in 0..6400 {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        let id = format!("item-{}", (seed >> 32) % 2021);
        if seed % 9 < 2 {
            let removed = live.remove(&id).is_some();
            assert_eq!(shared.remove(&id)?, removed);
            assert_eq!(local.remove(&id), removed);
        } else {
            let state = ((seed >> 16) % 4) as usize;
            let fresh = live.insert(id.clone(), state).is_none();
            assert_eq!(shared.insert(&id, docs[state])?, fresh);
            assert_eq!(local.insert(&id, docs[state])?, fresh);
        }
        if step % 127 == 0 {
            check(|| local.query(), &live)?;
            let view = shared.read()?;
            check(|| view.query(), &live)?;
            if step % 635 == 0 {
                let restored = Index::from_snapshot(view.snapshot()?)?;
                check(|| restored.query(), &live)?;
            }
        }
        if step % 1129 == 0 {
            local.compact()?;
            shared.compact()?;
        }
    }
    check(|| local.query(), &live)?;
    let snapshot = Index::from_snapshot(shared.snapshot()?)?;
    check(|| snapshot.query(), &live)?;
    Ok(())
}

#[test]
fn shared_prefix_signatures_never_exclude_decoded_matches_after_edits() -> Result<()> {
    let mut index = Index::new(["s"])?;
    let prefix = "very long shared prefix / ".repeat(5);
    let doc = |i: usize| {
        let suffix = match i % 5 {
            0 => "Éclair",
            1 => "🚀 Rocket",
            2 => "café",
            3 => "İstanbul",
            _ => "αΒΓ",
        };
        format!(r#"{{"s":"{prefix}{i:04}\u0000{suffix}"}}"#)
    };
    for i in 0..2048 {
        index.insert(&i.to_string(), &doc(i))?;
    }
    let check = |db: &Index| -> Result<()> {
        for needle in [
            "",
            "fix",
            "prefix / very",
            "Écl",
            "écl",
            "🚀 R",
            "café",
            "İst",
            "αΒΓ",
            "\0İs",
            "017",
            "\0",
        ] {
            let expected = db
                .query()
                .collect()
                .iter()
                .filter(|h| h.json.replace(r#"\u0000"#, "\0").contains(needle))
                .count();
            let q = db.query().contains("s", needle)?;
            assert_eq!(q.count(), expected, "needle {needle:?}");
            assert_eq!(q.collect().len(), expected);
        }
        let expected = db
            .query()
            .collect()
            .iter()
            .filter(|h| h.json.contains("Rocket"))
            .count();
        assert_eq!(db.query().ilike("s", "*[!c]ROCKe?")?.count(), expected);
        let expected = db
            .query()
            .collect()
            .iter()
            .filter(|h| h.json.contains("İstanbul"))
            .count();
        assert_eq!(db.query().ilike("s", "*i\u{307}STANBUL")?.count(), expected);
        Ok(())
    };
    check(&index)?;
    for i in (0..1100).step_by(2) {
        index.remove(&i.to_string());
    }
    for i in 990..1700 {
        index.insert(&i.to_string(), &doc(i + 2))?;
    }
    check(&index)?;
    index.compact()?;
    check(&index)?;
    check(&Index::from_snapshot(index.snapshot()?)?)
}

#[test]
fn parallel_late_duplicates_and_sharded_repartitioning_keep_only_the_final_row() -> Result<()> {
    let pad = "z".repeat(730);
    let mut docs = (0..5600)
        .map(|i| {
            format!(r#"{{"id":{i},"attrs":{{"labels":["old","old"]}},"epoch":1,"pad":"{pad}"}}"#)
        })
        .collect::<Vec<_>>();
    docs.push(r#"{"id":3121,"attrs":{"labels":["new"]},"epoch":2,"title":"Único"}"#.into());
    let json = format!("[{}]", docs.join(","));
    let local = Index::from_json(PATHS, "id", json.clone(), 8)?;
    let shared = SharedIndex::from_json_sharded(PATHS, "id", json.clone(), 8, 17)?;
    let restored = Index::from_snapshot_with_workers(shared.snapshot()?, 8)?;
    for db in [&local, &restored] {
        assert_eq!(
            db.query().array_contains("attrs.labels", "old")?.count(),
            5599
        );
        assert_eq!(
            db.query().array_contains("attrs.labels", "new")?.collect()[0].id,
            "3121"
        );
        assert_eq!(
            db.query()
                .is_missing("title")?
                .order_by("title", Asc)?
                .collect()
                .len(),
            5599
        );
        assert_eq!(db.query().order_by_id().count(), 5600);
        let all = db.query().order_by_id().collect();
        assert_eq!(all.len(), 5600);
        assert!(all.windows(2).all(|p| p[0].id < p[1].id));
        assert_eq!(db.query().ilike("title", "*ÚNI*")?.count(), 1);
    }
    let broken = json.replacen(r#""labels":["old","old"]"#, r#""labels":["old","old",]"#, 1);
    assert!(SharedIndex::from_json(PATHS, "id", broken, 8).is_err());
    let broken = json.replacen(r#""labels":["new"]"#, r#""labels":["new",]"#, 1);
    assert!(Index::from_json(PATHS, "id", broken, 8).is_err());
    Ok(())
}

#[test]
fn isolated_views_keep_old_rows_while_writers_advance_and_refresh_after_overflow() -> Result<()> {
    let db = SharedIndex::new(["epoch", "tags", "name"], 1)?;
    db.create_index("epoch_name", ["epoch", "name"])?;
    let old = r#"{"epoch":0,"name":"old","tags":["old","old"]}"#;
    let new = r#"{"epoch":1,"name":"new","tags":["new"]}"#;
    db.insert("anchor", old)?;
    db.isolate_reads();
    let first = db.read()?;
    std::thread::scope(|s| {
        s.spawn(|| {
            for _ in 0..2100 {
                db.batch(&[Change::Put("extra", new), Change::Remove("extra")])
                    .unwrap();
            }
            db.insert("anchor", new).unwrap();
        })
        .join()
        .unwrap()
    });
    assert_eq!(db.get("anchor")?.as_deref(), Some(new));
    assert_eq!(first.get("anchor").unwrap().json, old);
    assert_eq!(first.query().array_contains("tags", "old")?.count(), 1);
    let restored = Index::from_snapshot(first.snapshot()?)?;
    assert_eq!(restored.get("anchor").unwrap().json, old);
    drop(first);
    let view = db.read()?;
    assert_eq!(view.get("anchor").unwrap().json, new);
    assert_eq!(view.len(), 1);
    assert_eq!(view.query().array_contains("tags", "old")?.count(), 0);
    drop(view);
    db.drop_index("epoch_name")?;
    assert!(Index::from_snapshot(db.snapshot()?)?.indexes().is_empty());
    db.batch(&[Change::Remove("anchor"), Change::Put("next", old)])?;
    assert_eq!(db.read()?.get("next").unwrap().json, old);
    db.compact()?;
    assert_eq!(db.read()?.get("next").unwrap().json, old);
    Ok(())
}

#[test]
fn two_writers_publish_complete_search_and_projection_generations() -> Result<()> {
    use json_index_codex::{MatchMode, ProjectedValue as V};
    let db = SharedIndex::new(["region", "latency", "body", "tags"], 8)?;
    db.create_index("by_region", ["region", "latency"])?;
    let ids = (0..91).map(|i| format!("id{i:03}")).collect::<Vec<_>>();
    const LEFT: &str =
        r#"{"region":1,"latency":50,"body":"old trace","tags":["live"],"raw":{"name":"first"}}"#;
    const RIGHT: &str =
        r#"{"body":"new trace","raw":{"name":"second"},"latency":70,"region":2,"tags":["next"]}"#;
    let make = |doc| {
        ids.iter()
            .map(|id| Change::Put(id, doc))
            .collect::<Vec<_>>()
    };
    let a = make(LEFT);
    let mut b = make(RIGHT);
    b.splice(..0, ids.iter().step_by(2).map(|id| Change::Remove(id)));
    db.batch(&a)?;
    db.isolate_reads();
    let barrier = Barrier::new(5);
    std::thread::scope(|s| -> Result<()> {
        for worker in 0..2 {
            let (db, a, b, go) = (&db, &a, &b, &barrier);
            s.spawn(move || {
                go.wait();
                for i in 0..50 {
                    db.batch(if (i + worker) % 2 == 0 { a } else { b }).unwrap();
                    assert!(
                        db.batch(&[Change::Remove("id000"), Change::Put("x", "[1,]")])
                            .is_err()
                    );
                }
            });
        }
        for _ in 0..3 {
            let (db, go) = (&db, &barrier);
            s.spawn(move || {
                go.wait();
                for _ in 0..60 {
                    let view = db.read().unwrap();
                    assert_eq!(view.len(), 91);
                    let left = view.get("id000").unwrap().json == LEFT;
                    let (region, ms, body, tag, label) = if left {
                        (1, 50, "old trace", "live", "first")
                    } else {
                        (2, 70, "new trace", "next", "second")
                    };
                    let q = || view.query();
                    assert_eq!(q().stats("latency").unwrap().integer_sum, Some(91 * ms));
                    assert_eq!(q().array_contains("tags", tag).unwrap().count(), 91);
                    assert_eq!(q().match_phrase("body", body).unwrap().count(), 91);
                    assert_eq!(q().ranked("body", body, MatchMode::All).unwrap().len(), 91);
                    let page = q()
                        .filter("region", Op::Eq, region)
                        .unwrap()
                        .order_by("latency", Desc)
                        .unwrap()
                        .offset(44)
                        .limit(7)
                        .project(["raw.name", "latency"])
                        .unwrap();
                    assert_eq!(page.len(), 7);
                    for (at, row) in page.iter().enumerate() {
                        assert_eq!(row.id, format!("id{:03}", 44 + at));
                        assert_eq!(row.values, [V::Text(label.into()), V::Int(ms as i64)]);
                    }
                }
            });
        }
        Ok(())
    })
}
