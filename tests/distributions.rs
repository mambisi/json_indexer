#[path = "support/model.rs"]
mod model;
use json_index_codex::{Change, Direction, Index, Op, SharedIndex};
use model::Model;

#[test]
fn text_ranges_match_a_scan_across_a_popular_prefix_and_outliers() {
    let common = "αβγ.long-product-region/catalog/";
    let mut model = Model::new();
    let mut records = Vec::new();
    for i in 0..4_800 {
        let name = match i % 23 {
            0 => "αβγ.long-product-region/cata".to_owned(),
            1 => "αβγ.long-product-region/catb".to_owned(),
            2 => String::new(),
            3 => "Ω".to_owned(),
            4 => format!("{common}\0{i}"),
            _ => format!("{common}{:05}⚡", i * 937 % 4567),
        };
        let json = name.replace('\0', r"\u0000").replace('⚡', r"\u26a1");
        records.push(format!(r#"{{"id":{i},"v":"{json}"}}"#));
        model.insert(i.to_string(), name);
    }
    let mut db = Index::from_json(["v"], "id", format!("[{}]", records.join(",")), 1).unwrap();
    let check = |db: &Index, model: &Model<String>| {
        let mut keys = vec![
            "",
            "a",
            "αβ",
            "αβγ.long-product-region/cat",
            "αβγ.long-product-region/cata",
            "αβγ.long-product-region/catalog/\0",
            "αβγ.long-product-region/catalog/001",
            "Ω",
            "𐍈",
        ];
        keys.extend(common.char_indices().map(|(i, _)| &common[..i]));
        keys.push(common);
        keys.extend(model.values().step_by(331).map(String::as_str));
        for key in keys {
            for op in [Op::Prefix, Op::Eq, Op::Lt, Op::Le, Op::Gt, Op::Ge] {
                let want = model
                    .iter()
                    .filter(|(_, name)| {
                        let s = name.as_str();
                        match op {
                            Op::Prefix => s.starts_with(key),
                            Op::Eq => s == key,
                            Op::Lt => s < key,
                            Op::Le => s <= key,
                            Op::Gt => s > key,
                            Op::Ge => s >= key,
                            _ => unreachable!(),
                        }
                    })
                    .count();
                assert_eq!(
                    db.query().filter("v", op, key).unwrap().count(),
                    want,
                    "{op:?} {key:?}"
                );
            }
        }
        let mut expected = model.iter().collect::<Vec<_>>();
        expected.sort_by_key(|(_, name)| *name);
        let got = db.query().order_by("v", Direction::Asc).unwrap().collect();
        assert_eq!(got.len(), expected.len());
        assert!(got.iter().zip(expected).all(|(h, (id, _))| h.id == id));
    };
    check(&db, &model);
    for (i, key) in [
        "",
        "αβγ.long",
        "αβγ.long-product-region/catalog/",
        "𐍈",
        "foo",
    ]
    .iter()
    .enumerate()
    {
        let id = (i * 521).to_string();
        db.insert(&id, &format!(r#"{{"v":"{key}"}}"#)).unwrap();
        model.insert(id, (*key).to_owned());
    }
    for i in (0..4800).step_by(31) {
        let key = i.to_string();
        assert!(db.remove(&key));
        model.remove(&key);
    }
    check(&db, &model);
    let restored = Index::from_snapshot(db.snapshot().unwrap()).unwrap();
    check(&restored, &model);
    db.compact().unwrap();
    check(&db, &model);
}

#[test]
fn ties_and_missing_fields_use_the_same_id_order_for_every_plan_and_limit() {
    let mut local = Index::new(["x", "group"]).unwrap();
    let shared = SharedIndex::new(["x", "group"], 7).unwrap();
    let mut model = Model::new();
    for i in (0..1800).rev() {
        let id = i.to_string();
        let (json, rank) = match i % 13 {
            0 => (r#"{"group":1}"#, 0),
            1 => (r#"{"group":1,"x":null}"#, 1),
            2..=4 => (r#"{"group":1,"x":0}"#, 2),
            5 => (r#"{"group":1,"x":2.0}"#, 3),
            _ => (r#"{"group":1,"x":2}"#, 3),
        };
        local.insert(&id, json).unwrap();
        shared.insert(&id, json).unwrap();
        model.insert(id, rank);
    }
    for phase in 0..4 {
        match phase {
            1 => {
                local.compact().unwrap();
                shared.compact().unwrap();
            }
            2 => {
                let changes = [
                    Change::Remove("1"),
                    Change::Remove("13"),
                    Change::Put("2", r#"{"group":1}"#),
                    Change::Put("0", r#"{"group":1,"x":2}"#),
                ];
                local.batch(&changes).unwrap();
                shared.batch(&changes).unwrap();
                model.remove("1");
                model.remove("13");
                model.insert("2".into(), 0);
                model.insert("0".into(), 3);
            }
            3 => {
                local = Index::from_snapshot(local.snapshot().unwrap()).unwrap();
                shared.compact().unwrap();
            }
            _ => {}
        }
        let guard = shared.read().unwrap();
        for dir in [Direction::Asc, Direction::Desc] {
            for filter in [None, Some("group"), Some("x")] {
                let mut expected = model
                    .iter()
                    .filter(|(_, r)| filter != Some("x") || **r >= 2)
                    .collect::<Vec<_>>();
                expected.sort_by_key(|(_, r)| if dir == Direction::Asc { **r } else { -**r });
                for k in [0, 1, 7, 130, 139, 513, 1777, 1800, usize::MAX] {
                    let want = expected
                        .iter()
                        .take(k)
                        .map(|(id, _)| id.as_str())
                        .collect::<Vec<_>>();
                    for mut query in [local.query(), guard.query()] {
                        if let Some(field) = filter {
                            query = query.filter(field, Op::Ge, 0).unwrap();
                        }
                        let q = query.order_by("x", dir).unwrap().limit(k);
                        let mut streamed = Vec::new();
                        q.for_each(|h| streamed.push(h.id));
                        assert_eq!(streamed, want);
                        assert_eq!(q.count(), want.len());
                        assert_eq!(q.collect().iter().map(|h| h.id).collect::<Vec<_>>(), want);
                    }
                }
            }
        }
    }
}

#[test]
fn all_missing_becomes_partially_populated_and_empty_again() {
    let mut db = Index::new(["n"]).unwrap();
    for id in ["b", "d", "a", "c"] {
        db.insert(id, "{}").unwrap();
    }
    let first = |db: &Index, dir| {
        db.query()
            .order_by("n", dir)
            .unwrap()
            .limit(2)
            .collect()
            .iter()
            .map(|h| h.id)
            .collect::<String>()
    };
    assert_eq!(first(&db, Direction::Desc), "ab");
    db.insert("b", r#"{"n":1}"#).unwrap();
    assert_eq!(first(&db, Direction::Asc), "ac");
    assert_eq!(first(&db, Direction::Desc), "ba");
    db.remove("a");
    assert_eq!(first(&db, Direction::Asc), "cd");
    db.insert("b", "{}").unwrap();
    assert_eq!(first(&db, Direction::Desc), "bc");
}

#[test]
fn overlapping_alternatives_respect_and_precedence_and_a_single_global_limit() {
    let mut local = Index::new(["x", "tag"]).unwrap();
    let shared = SharedIndex::new(["x", "tag"], 9).unwrap();
    let mut expected = Vec::new();
    for x in 0..330 {
        let id = x.to_string();
        let tag = if x % 3 == 0 { "Blue" } else { "Red" };
        let doc = format!(r#"{{"x":{x},"tag":"{tag}"}}"#);
        local.insert(&id, &doc).unwrap();
        shared.insert(&id, &doc).unwrap();
        if (x >= 121 && tag == "Blue") || (x < 165 && x > 13) || x == 252 {
            expected.push(x);
        }
    }
    local.compact().unwrap();
    expected.reverse();
    let view = shared.read().unwrap();
    for k in [0, 1, 13, 64, 165, usize::MAX] {
        for q in [local.query(), view.query()] {
            let q = q
                .or_filter("x", Op::Ge, 121)
                .unwrap()
                .filter("tag", Op::Like, "B?u*")
                .unwrap()
                .or_filter("x", Op::Lt, 165)
                .unwrap()
                .filter("x", Op::Gt, 13)
                .unwrap()
                .or_filter("x", Op::Eq, 252)
                .unwrap()
                .order_by("x", Direction::Desc)
                .unwrap()
                .limit(k);
            let want = &expected[..expected.len().min(k)];
            assert_eq!(q.count(), want.len());
            assert_eq!(
                q.collect()
                    .iter()
                    .map(|h| h.id.parse::<i32>().unwrap())
                    .collect::<Vec<_>>(),
                want
            );
        }
    }
    for q in [local.query(), view.query()] {
        let q = q
            .filter("tag", Op::Eq, "Red")
            .unwrap()
            .or_filter("x", Op::Ge, 0)
            .unwrap();
        let mut ids = Vec::new();
        q.for_each(|h| ids.push(h.id));
        ids.sort_unstable();
        assert!(ids.windows(2).all(|pair| pair[0] != pair[1]));
        assert_eq!(ids.len(), 330);
        assert_eq!(q.count(), 330);
    }
    assert!(local.query().or_filter("missing", Op::Eq, 0).is_err());
}

#[test]
fn duplicates_found_after_a_parallel_sort_keep_only_the_final_record() {
    use std::fmt::Write;
    let padding = "a".repeat(680);
    for repeat_at in [33, 256, 5300, 5999] {
        let mut data = String::new();
        data.push('[');
        for i in 0..6000 {
            let id = if i == repeat_at { 0 } else { i };
            if i > 0 {
                data.push(',');
            }
            write!(data, r#"{{"id":{id},"x":{i},"s":"{padding}"}}"#).unwrap();
        }
        data.push(']');
        let one = Index::from_json(["x", "s"], "id", data.clone(), 1).unwrap();
        let many = Index::from_json(["x", "s"], "id", data, 8).unwrap();
        assert_eq!(many.len(), 5999);
        assert_eq!(many.snapshot().unwrap(), one.snapshot().unwrap());
        assert_eq!(many.query().filter("x", Op::Eq, 0).unwrap().count(), 0);
        assert_eq!(
            many.query()
                .filter("x", Op::Eq, repeat_at)
                .unwrap()
                .collect()[0]
                .id,
            "0"
        );
    }
}

#[test]
fn the_last_present_rank_and_missing_sentinel_stay_distinct_at_each_width() {
    use std::fmt::Write;
    for n in [65_535, 65_536] {
        let mut data = String::from("[");
        for i in 0..n {
            write!(data, r#"{{"id":{i},"v":{i},"flag":{}}},"#, i == n - 1).unwrap();
        }
        data.push_str(r#"{"id":"missing","flag":true}]"#);
        let db = Index::from_json(["v", "flag"], "id", data, 4).unwrap();
        let top = (n - 1).to_string();
        for index in [&db, &Index::from_snapshot(db.snapshot().unwrap()).unwrap()] {
            let hits = index
                .query()
                .filter("flag", Op::Eq, true)
                .unwrap()
                .filter("v", Op::Ge, 0)
                .unwrap()
                .collect();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].id, top);
            assert_eq!(index.query().filter("v", Op::Gt, n - 1).unwrap().count(), 0);
            assert_eq!(
                index.query().filter("v", Op::Le, n - 1).unwrap().count(),
                n as usize
            );
        }
    }
}

#[test]
fn numeric_buckets_include_outliers_and_preserve_json_type_boundaries() {
    use std::fmt::Write;
    let mut input = String::from(r#"[{"i":"n","v":null},{"i":"b","v":false},{"i":"s","v":"123"}"#);
    let mut xs = vec![i64::MIN, -9_007_199_254_740_993, 0, i64::MAX];
    xs.extend((0..11000i64).map(|i| (i % 8000 - 4000) * 30001));
    for (i, x) in xs.iter().enumerate() {
        write!(input, r#",{{"i":{i},"v":{x}}}"#).unwrap();
    }
    input.push(']');
    let db = Index::from_json(["v"], "i", input, 1).unwrap();
    for x in xs.iter().step_by(103).chain(xs[..4].iter()) {
        for v in [x.saturating_sub(1), *x, x.saturating_add(1)] {
            let lt = xs.iter().filter(|&&a| a < v).count();
            let eq = xs.iter().filter(|&&a| a == v).count();
            for (op, count) in [
                (Op::Lt, lt),
                (Op::Le, lt + eq),
                (Op::Eq, eq),
                (Op::Gt, xs.len() - lt - eq),
                (Op::Ge, xs.len() - lt),
            ] {
                assert_eq!(db.query().filter("v", op, v).unwrap().count(), count);
            }
        }
    }
    assert_eq!(db.query().filter("v", Op::Eq, false).unwrap().count(), 1);
    assert_eq!(db.query().filter("v", Op::Eq, "123").unwrap().count(), 1);
}

#[test]
fn snapshot_row_numbers_and_text_spans_widen_independently() -> json_index_codex::Result<()> {
    use std::fmt::Write;
    let mut input = String::from("[");
    for i in 0..=u16::MAX {
        if i != 0 {
            input.push(',');
        }
        write!(input, r#"{{"id":{i},"n":{i}}}"#).unwrap();
    }
    input.push(']');
    let mut index = Index::from_json(["n", "text", "tail"], "id", input, 4)?;
    let wide = "雪".repeat(22_000);
    let doc = format!(r#"{{"n":65535,"text":"{wide}","tail":"last"}}"#);
    index.insert("65535", &doc)?;
    for last in [65535, 65536] {
        if last == 65536 {
            index.insert("65536", r#"{"n":65536}"#)?;
        }
        let snapshot = index.snapshot()?;
        let restored = Index::from_snapshot_with_workers(snapshot, 4)?;
        assert_eq!(restored.len(), last as usize + 1);
        assert_eq!(
            restored.query().filter("n", Op::Eq, last)?.collect()[0].id,
            last.to_string()
        );
        assert_eq!(
            restored
                .query()
                .filter("text", Op::Eq, wide.as_str())?
                .count(),
            1
        );
        assert_eq!(
            restored.query().filter("tail", Op::Eq, "last")?.collect()[0].json,
            doc
        );
        assert_eq!(
            restored.query().stats("n")?.integer_sum,
            Some(last as i128 * (last as i128 + 1) / 2)
        );
    }
    Ok(())
}
