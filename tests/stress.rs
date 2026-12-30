#[path = "support/model.rs"]
mod model;
use json_index_codex::{Change::*, Direction, Index, Op, SharedIndex};
use model::Model;

use std::sync::Barrier;
use std::thread;

fn next(seed: &mut u64) -> usize {
    *seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
    (*seed >> 32) as usize
}

#[test]
fn random_edits_agree_with_a_full_scan_across_page_splits_and_merges() {
    let mut seed = 123456;
    let mut index = Index::new(["x", "group"]).unwrap();
    let mut model = Model::new();
    for step in 0..25000 {
        let key = next(&mut seed) % 6000;
        let id = key.to_string();
        let val = (next(&mut seed) % 300) as i32;
        let group = ["AA", "AB", "BC"][key % 3];
        if next(&mut seed) % 100 < if step < 15000 { 20 } else { 80 } {
            assert_eq!(index.remove(&id), model.remove(&id).is_some());
        } else {
            let doc = if val % 7 == 0 {
                format!(r#"{{"group":"{group}"}}"#)
            } else {
                format!(r#"{{"group":"{group}","x":{val}}}"#)
            };
            assert_eq!(
                index.insert(&id, &doc).unwrap(),
                model.insert(id, (val, group, doc)).is_none()
            );
        }
        if step % 500 == 0 {
            assert_eq!(index.len(), model.iter().len());
            for (id, (_, _, doc)) in model.iter() {
                assert_eq!(index.get(id).unwrap().json, doc);
            }
            let cutoff = (next(&mut seed) % 300) as i32;
            let expected = model
                .iter()
                .filter(|(_, (x, g, _))| x % 7 != 0 && *x >= cutoff && g.starts_with('A'))
                .map(|(id, _)| id.as_str())
                .collect::<Vec<_>>();
            let q = index
                .query()
                .filter("group", Op::Prefix, "A")
                .unwrap()
                .filter("x", Op::Ge, cutoff)
                .unwrap();
            assert_eq!(q.count(), expected.len());
            let mut ids = q.collect().iter().map(|h| h.id).collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(ids, expected);
            let mut expected = model
                .values()
                .filter(|(x, _, _)| x % 7 != 0 && *x < cutoff)
                .map(|(x, _, _)| *x)
                .collect::<Vec<_>>();
            expected.sort_unstable_by(|a, b| b.cmp(a));
            let q = index
                .query()
                .filter("x", Op::Lt, cutoff)
                .unwrap()
                .order_by("x", Direction::Desc)
                .unwrap();
            assert_eq!(q.count(), expected.len());
            assert_eq!(
                q.collect()
                    .iter()
                    .map(|h| model[h.id].0)
                    .collect::<Vec<_>>(),
                expected
            );
        }
        if step % 6000 == 0 {
            index.compact().unwrap();
        }
    }
}

#[test]
fn same_key_contention_cannot_publish_stale_secondary_values() {
    let index = SharedIndex::new(["*"], 16).unwrap();
    let start = Barrier::new(8);
    thread::scope(|s| {
        for worker in 0..8 {
            let index = &index;
            let start = &start;
            s.spawn(move || {
                start.wait();
                for i in 0..2000 {
                    let id = (i % 64).to_string();
                    if (worker + i) % 5 == 0 {
                        index.remove(&id).unwrap();
                    } else {
                        index.insert(&id, &worker.to_string()).unwrap();
                    }
                    let key = format!("{worker}:{i}");
                    index.insert(&key, &worker.to_string()).unwrap();
                }
            });
        }
    });
    let r = index.read().unwrap();
    assert!((16000..=16064).contains(&r.len()));
    let mut total = 0;
    for worker in 0..8 {
        let q = r.query().filter("*", Op::Eq, worker).unwrap();
        assert!(q.count() >= 2000);
        total += q.count();
        q.for_each(|h| {
            assert_eq!(h.json, worker.to_string());
            assert_eq!(r.get(h.id), Some(h));
        });
    }
    assert_eq!(total, r.len());
}

#[test]
fn readers_never_observe_part_of_a_multi_key_batch() {
    let index = SharedIndex::new(["*"], 8).unwrap();
    let keys: Vec<_> = (0..32).map(|i| i.to_string()).collect();
    let set = |val| {
        index
            .batch(&keys.iter().map(|id| Put(id, val)).collect::<Vec<_>>())
            .unwrap()
    };
    set("0");
    let start = Barrier::new(5);
    thread::scope(|s| {
        s.spawn(|| {
            start.wait();
            for n in 0..500 {
                set(if n % 2 == 0 { "1" } else { "0" });
            }
        });
        for _ in 0..4 {
            s.spawn(|| {
                start.wait();
                for _ in 0..1000 {
                    let r = index.read().unwrap();
                    let n = r.query().filter("*", Op::Eq, 1).unwrap().count();
                    assert!(n == 0 || n == 32);
                    assert_eq!(r.get("0").unwrap().json, r.get("31").unwrap().json);
                }
            });
        }
    });
}

#[test]
fn bulk_sorting_matches_incremental_insertion_on_large_tied_columns() {
    let mut seed = 90;
    let mut input = Vec::new();
    let mut local = Index::new(["tag", "n"]).unwrap();
    for id in 0..5000 {
        let n = next(&mut seed) % 2000;
        let doc = format!(r#"{{"id":{id},"tag":"a,b[{n}]","n":{n}}}"#);
        local.insert(&id.to_string(), &doc).unwrap();
        input.push(doc);
    }
    let array = format!("[{}]", input.join(","));
    for workers in [1, 4] {
        let bulk = Index::from_json(["tag", "n"], "id", array.clone(), workers).unwrap();
        for field in ["n", "tag"] {
            let ordered = |i: &Index| {
                i.query()
                    .order_by(field, Direction::Desc)
                    .unwrap()
                    .collect()
                    .iter()
                    .map(|h| h.id.to_owned())
                    .collect::<Vec<_>>()
            };
            assert_eq!(ordered(&bulk), ordered(&local));
        }
        let shared = SharedIndex::from(bulk);
        assert_eq!(shared.read().unwrap().len(), 5000);
    }
}

#[test]
fn shared_prefixes_and_missing_ranks_match_a_scan_before_and_after_edits() {
    // All names collide on the first hint. Include a group with the same
    // extended hint and put its end on either side of a page boundary.
    let mut json = String::from("[");
    let mut expected = Vec::new();
    for i in 0..18_000 {
        let n = (i * 17) % 90;
        let title = format!("long common prefix {n:02}");
        let date = if i % 17 != 0 {
            format!(r#","date":{i}"#)
        } else {
            String::new()
        };
        if i != 0 {
            json.push(',');
        }
        json.push_str(&format!(r#"{{"id":{i},"title":"{title}"{date}}}"#));
        if n < 10 && i % 17 != 0 && i >= 8000 {
            expected.push(i);
        }
    }
    json.push(']');
    let mut index = Index::from_json(["date", "title"], "id", json, 8).unwrap();
    for step in 0..4 {
        let query = index
            .query()
            .filter("date", Op::Ge, 8000)
            .unwrap()
            .filter("title", Op::Prefix, "long common prefix 0")
            .unwrap();
        assert_eq!(query.count(), expected.len());
        let mut found = query
            .collect()
            .into_iter()
            .map(|h| h.id.parse::<i32>().unwrap())
            .collect::<Vec<_>>();
        found.sort_unstable();
        assert_eq!(found, expected);
        let reverse = index
            .query()
            .filter("title", Op::Prefix, "long common prefix 0")
            .unwrap()
            .filter("date", Op::Ge, 8000)
            .unwrap()
            .order_by("title", Direction::Desc)
            .unwrap()
            .limit(11);
        assert_eq!(reverse.count(), 11);
        let hits = reverse.collect();
        assert_eq!(hits.len(), 11);
        assert!(hits.iter().all(|h| h.json.contains("prefix 09")));
        match step {
            0 => index = Index::from_snapshot(index.snapshot().unwrap()).unwrap(),
            1 => {
                let removed = expected.remove(0);
                assert!(index.remove(&removed.to_string()));
                index
                    .insert("extra", r#"{"title":"long common prefix 02"}"#)
                    .unwrap();
            }
            2 => index.compact().unwrap(),
            _ => {}
        }
    }
}

#[test]
fn intervals_cross_pages_without_cutting_off_ties_at_either_edge() {
    let source = (0..2050)
        .map(|i| format!(r#"{{"i":{i},"v":{}}}"#, i / 7))
        .collect::<Vec<_>>()
        .join(",");
    let mut index = Index::from_json(["v"], "i", format!("[{source}]"), 4).unwrap();
    for count in [2050, 2049] {
        for target in -1..=295 {
            let found = index.query().filter("v", Op::Eq, target).unwrap();
            let expected = (0..count).filter(|i| i / 7 == target).count();
            assert_eq!(found.count(), expected);
            assert_eq!(found.collect().len(), expected);
        }
        index.remove("2049");
    }
}

#[test]
fn restored_parallel_columns_match_serial_results_and_reject_corruption() {
    let source = (0..7000)
        .map(|i| {
            let name = if i % 3 == 0 {
                r#""a\u0000é""#
            } else {
                r#""plain""#
            };
            format!(
                r#"{{"id":{i},"a":{},"b":{name},"cold":"unindexed padding for a large arena"}}"#,
                i % 101
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    let local =
        Index::from_json(["a", "b", "absent", "id"], "id", format!("[{source}]"), 4).unwrap();
    let data = local.snapshot().unwrap();
    let serial = Index::from_snapshot(data.clone()).unwrap();
    let result = |index: &Index| {
        index
            .query()
            .filter("a", Op::Ge, 21)
            .unwrap()
            .filter("b", Op::Eq, "a\0é")
            .unwrap()
            .order_by("id", Direction::Asc)
            .unwrap()
            .collect()
            .into_iter()
            .map(|hit| hit.id.to_owned())
            .collect::<Vec<_>>()
    };
    let expected = result(&local);
    assert_eq!(result(&serial), expected);
    for workers in [2, 3, 8] {
        let mut restored = Index::from_snapshot_with_workers(data.clone(), workers).unwrap();
        assert_eq!(result(&restored), expected);
        assert_eq!(restored.snapshot().unwrap(), data);
        assert!(restored.remove(&expected[0]));
        assert_eq!(result(&restored), expected[1..]);
        let mut bad = data.clone();
        bad[199_999] ^= 1;
        assert!(Index::from_snapshot_with_workers(bad, workers).is_err());
    }
    assert!(Index::from_snapshot_with_workers(data, 0).is_err());
}

#[test]
fn shared_bulk_pages_survive_edits_splits_merges_and_a_second_restore() {
    let n = 8193;
    let mut expected = Model::new();
    let mut input = Vec::new();
    for i in 0..n {
        let id = format!("row-{i}");
        let v = format!("long-common-prefix-{:04}", i * 37 % 1500);
        let doc = format!(r#"{{"id":"row\u002d{i}","v":"{v}"}}"#);
        input.push(doc);
        expected.insert(id, v);
    }
    let input = format!("[{}]", input.join(","));
    let mut index = Index::from_json(["v"], "id", input.clone(), 6).unwrap();
    // With and without an ID column, decoded keys must survive the parser.
    let both = Index::from_json(["v", "id"], "id", input, 1).unwrap();
    for (id, value) in expected.iter() {
        assert_eq!(index.get(id), both.get(id));
        assert_eq!(
            both.query()
                .filter("id", Op::Eq, id.as_str())
                .unwrap()
                .collect()[0]
                .id,
            id
        );
        assert!(index.get(id).unwrap().json.contains(value));
    }
    for i in (0..n).step_by(7) {
        let id = format!("row-{i}");
        assert!(!index.insert(&id, r#"{"v":"same"}"#).unwrap());
        expected.insert(id, "same".into());
    }
    for i in (0..n).filter(|i| i % 3 != 0) {
        let id = format!("row-{i}");
        assert!(index.remove(&id));
        expected.remove(&id);
    }
    for i in 0..2500 {
        let id = format!("new-{i}");
        assert!(index.insert(&id, r#"{"v":"same"}"#).unwrap());
        expected.insert(id, "same".into());
    }
    for idx in [
        &index,
        &Index::from_snapshot_with_workers(index.snapshot().unwrap(), 5).unwrap(),
    ] {
        assert_eq!(idx.len(), expected.iter().len());
        let ordered = idx
            .query()
            .order_by("v", json_index_codex::Direction::Asc)
            .unwrap()
            .collect();
        let mut values: Vec<_> = expected.values().collect();
        values.sort_unstable();
        assert_eq!(
            ordered.iter().map(|h| &expected[h.id]).collect::<Vec<_>>(),
            values
        );
        for prefix in [
            "same",
            "long-common-prefix-14",
            "long-common-prefix-000",
            "",
        ] {
            let mut ids = idx
                .query()
                .filter("v", Op::Prefix, prefix)
                .unwrap()
                .collect()
                .into_iter()
                .map(|h| h.id)
                .collect::<Vec<_>>();
            ids.sort_unstable();
            assert_eq!(
                ids,
                expected
                    .iter()
                    .filter(|(_, v)| v.starts_with(prefix))
                    .map(|(k, _)| k.as_str())
                    .collect::<Vec<_>>()
            );
        }
    }
}

#[test]
fn text_directory_preserves_nul_prefixes_utf8_order_and_mixed_types() {
    let labels = [
        "", "\0", "\0suffix", "A", "A\0", "Ab", "AA", "a", "中文", "é", "è", "🙂",
    ];
    let mut rows = Vec::new();
    let mut text = Vec::new();
    for i in 0..5000 {
        let v = match i % 7 {
            0 => "null".to_owned(),
            1 => "false".to_owned(),
            2 => i.to_string(),
            _ => {
                let s = labels[i % labels.len()];
                text.push((i.to_string(), s));
                format!(r#""{}""#, s.replace('\0', r"\u0000"))
            }
        };
        rows.push(format!(r#"{{"id":{i},"v":{v},"w":{}}}"#, i % 5));
    }
    let input = format!("[{}]", rows.join(","));
    let mut index = Index::from_json(["v", "w"], "id", input, 5).unwrap();
    for state in 0..4 {
        match state {
            1 => index = Index::from_snapshot(index.snapshot().unwrap()).unwrap(),
            2 => {
                assert!(index.insert("other", r#"{"v":123}"#).unwrap());
            }
            3 => index.compact().unwrap(),
            _ => {}
        }
        for needle in labels
            .into_iter()
            .chain(["B", "中", "🙂xyz", "\u{7f}", "\u{10ffff}"])
        {
            for op in [Op::Prefix, Op::Eq, Op::Lt, Op::Ge] {
                let matches = |v: &str| match op {
                    Op::Prefix => v.starts_with(needle),
                    Op::Eq => v == needle,
                    Op::Lt => v < needle,
                    Op::Ge => v >= needle,
                    _ => unreachable!(),
                };
                let expected = text.iter().filter(|(_, v)| matches(v)).count();
                let query = index.query().filter("v", op, needle).unwrap();
                assert_eq!(query.count(), expected);
                assert_eq!(query.collect().len(), expected);
                let mut hits = text
                    .iter()
                    .filter(|(id, v)| matches(v) && id.parse::<usize>().unwrap() % 5 < 3)
                    .map(|(id, _)| id.as_str())
                    .collect::<Vec<_>>();
                hits.sort_unstable();
                let both = index
                    .query()
                    .filter("v", op, needle)
                    .unwrap()
                    .filter("w", Op::Lt, 3)
                    .unwrap();
                assert_eq!(both.count(), hits.len());
                let mut actual = both.collect().into_iter().map(|h| h.id).collect::<Vec<_>>();
                actual.sort_unstable();
                assert_eq!(actual, hits);
                assert!(both.limit(0).collect().is_empty());
            }
        }
    }
}

#[test]
fn file_loader_checks_every_chunk_and_reports_bad_inputs() {
    use std::{
        fs,
        io::{ErrorKind, Write},
        time::SystemTime,
    };
    let filename = format!(
        "json-index-codex-{}-{}.jic",
        std::process::id(),
        SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    );
    let path = std::env::temp_dir().join(filename);
    let doc = format!(r#"{{"score":133,"message":"{}"}}"#, "☀".repeat(1_600_000));
    let mut index = Index::new(["score", "message"]).unwrap();
    index.insert("a", &doc).unwrap();
    let mut file = fs::File::create_new(&path).unwrap();
    file.write_all(&index.snapshot().unwrap()).unwrap();
    for workers in [1, 2, 8, 256] {
        let restored = Index::open_snapshot(&path, workers).unwrap();
        assert_eq!(restored.get("a").unwrap().json, doc);
        assert_eq!(
            restored
                .query()
                .filter("score", Op::Eq, 133)
                .unwrap()
                .count(),
            1
        );
    }
    assert_eq!(
        Index::open_snapshot(&path, 0).err().unwrap().kind(),
        ErrorKind::InvalidInput
    );
    // A bit flip within a valid UTF-8 byte sequence passes the structure
    // checks. Every loader must still reject it before exposing any row.
    use std::io::{Seek, SeekFrom};
    for pos in [32, doc.len() / 2, doc.len() - 8] {
        let original = doc.as_bytes()[pos];
        file.seek(SeekFrom::Start(pos as u64)).unwrap();
        file.write_all(&[original ^ 1]).unwrap();
        for workers in [1, 2, 8] {
            assert_eq!(
                Index::open_snapshot(&path, workers).err().unwrap().kind(),
                ErrorKind::InvalidData
            );
        }
        file.seek(SeekFrom::Start(pos as u64)).unwrap();
        file.write_all(&[original]).unwrap();
    }
    file.set_len(2_200_000).unwrap();
    let damaged = Index::open_snapshot(&path, 8);
    drop(file);
    fs::remove_file(&path).unwrap();
    assert_eq!(damaged.err().unwrap().kind(), ErrorKind::InvalidData);
    assert_eq!(
        Index::open_snapshot(&path, 8).err().unwrap().kind(),
        ErrorKind::NotFound
    );
}

#[test]
fn duplicates_and_uneven_chunk_sizes_keep_only_the_latest_keys() {
    let mut docs = Vec::new();
    for i in 0..3000 {
        let padding = if i == 64 || i == 2999 {
            "é".repeat(80_000)
        } else {
            String::new()
        };
        docs.push(format!(
            r#"{{"id":{},"x":{},"note":"{}"}}"#,
            i % 17,
            i,
            padding
        ));
    }
    let input = format!("[{}]", docs.join(","));
    for workers in [1, 3, 8] {
        let mut index = Index::from_json(["x", "note"], "id", input.clone(), workers).unwrap();
        assert_eq!(index.len(), 17);
        for (i, doc) in docs.iter().enumerate().skip(2983) {
            let id = (i % 17).to_string();
            assert_eq!(index.get(&id).unwrap().json, doc.as_str());
            assert_eq!(
                index
                    .query()
                    .filter("x", Op::Eq, i as i64)
                    .unwrap()
                    .collect()[0]
                    .id,
                id
            );
        }
        index.compact().unwrap();
        assert_eq!(
            index
                .query()
                .filter("note", Op::Prefix, "é")
                .unwrap()
                .count(),
            1
        );
        for i in 0..17 {
            assert!(index.remove(&i.to_string()));
        }
        assert!(index.is_empty());
    }
}

#[test]
fn sparse_columns_keep_correct_intersections_on_both_sides_of_an_edit() {
    let input = (0..8000)
        .map(|i| {
            let a = if i % 3 == 0 {
                format!(r#","a":{i}"#)
            } else {
                String::new()
            };
            let b = if i % 4 == 0 {
                format!(r#","b":{i}"#)
            } else {
                String::new()
            };
            format!(r#"{{"id":{i}{a}{b}}}"#)
        })
        .collect::<Vec<_>>()
        .join(",");
    let mut index = Index::from_json(["a", "b", "absent"], "id", format!("[{input}]"), 4).unwrap();
    for i in 0..4 {
        match i {
            1 => index = Index::from_snapshot(index.snapshot().unwrap()).unwrap(),
            2 => {
                assert!(index.remove("1200"));
            }
            3 => index.compact().unwrap(),
            _ => {}
        }
        let query = index
            .query()
            .filter("a", Op::Ge, 600)
            .unwrap()
            .filter("b", Op::Lt, 2400)
            .unwrap();
        let hits = query
            .order_by("b", json_index_codex::Direction::Desc)
            .unwrap()
            .collect();
        let expected = (600..2400)
            .step_by(12)
            .rev()
            .filter(|&v| i < 2 || v != 1200)
            .map(|v| v.to_string())
            .collect::<Vec<_>>();
        assert_eq!(hits.iter().map(|h| h.id).collect::<Vec<_>>(), expected);
        assert_eq!(
            index
                .query()
                .filter("absent", Op::Prefix, "")
                .unwrap()
                .count(),
            0
        );
    }
}

#[test]
fn size_limited_workers_check_duplicate_ids_and_retry_invalid_nested_cuts() {
    let payload = "é".repeat(780_000);
    let doc = format!(r#"{{"id":1,"data":[{{"k":"{payload}"}},{{"k":"{payload}"}}]}}"#);
    let input =
        format!(r#"[{doc},{{"id":2,"data":[{{"k":"b"}}]}},{{"id":1,"data":[{{"k":"a"}}]}}]"#);
    for workers in [1, 2, 16] {
        let index = Index::from_json(["data.0.k"], "id", input.clone(), workers).unwrap();
        assert_eq!(index.len(), 2);
        assert_eq!(
            index
                .query()
                .filter("data.0.k", Op::Eq, "a")
                .unwrap()
                .collect()[0]
                .id,
            "1"
        );
        assert_eq!(
            index
                .query()
                .filter("data.0.k", Op::Prefix, "é")
                .unwrap()
                .count(),
            0
        );
    }
    let invalid = input.replace(r#""k":"b""#, r#""k":falseX"#);
    let serial = Index::from_json(["data.0.k"], "id", invalid.clone(), 1)
        .err()
        .unwrap();
    assert_eq!(
        Index::from_json(["data.0.k"], "id", invalid, 16)
            .err()
            .unwrap(),
        serial
    );
}
