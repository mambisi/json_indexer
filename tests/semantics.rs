use json_index_codex::{Change::*, Direction::*, Error, Index, Op::*, SharedIndex, Value};

#[test]
fn replacing_a_student_and_removing_a_numeric_record_leave_no_ghosts() {
    let mut i = Index::new(["state", "name", "gpa", "age"]).unwrap();
    assert!(
        i.insert(
            "student:18",
            r#"{"name":"Alex","gpa":3.7,"age":15,"state":"NY"}"#
        )
        .unwrap()
    );
    assert!(
        !i.insert(
            "student:18",
            r#"{"name":"Jackson","gpa":3.8,"age":17,"state":"CA"}"#
        )
        .unwrap()
    );
    assert_eq!(i.len(), 1);
    assert_eq!(i.query().filter("name", Eq, "Alex").unwrap().count(), 0);
    assert_eq!(i.query().filter("gpa", Eq, 3.7).unwrap().count(), 0);
    assert_eq!(i.query().filter("age", Eq, 15).unwrap().count(), 0);
    assert_eq!(i.query().filter("state", Eq, "NY").unwrap().count(), 0);
    assert_eq!(i.query().filter("gpa", Gt, 3.5).unwrap().count(), 1);
    i.insert("other", r#"{"name":"Des","gpa":4,"age":17}"#)
        .unwrap();
    assert!(i.remove("student:18"));
    assert!(!i.remove("student:18"));
    assert_eq!(
        i.query().filter("age", Eq, 17).unwrap().collect()[0].id,
        "other"
    );
    assert_eq!(i.query().filter("gpa", Eq, 3.8).unwrap().count(), 0);
    assert_eq!(i.query().filter("gpa", Gt, 3.5).unwrap().count(), 1);
}

#[test]
fn numbers_do_not_round_large_integer_keys_through_a_float() {
    let mut i = Index::new(["*"]).unwrap();
    for x in [
        "-9223372036854775808",
        "-1.5",
        "-0",
        "0.0",
        "1",
        "1.00",
        "1e0",
        "9007199254740992",
        "9007199254740993",
        "18446744073709551615",
        "1.8446744073709552e19",
        "1e100",
        "true",
        "null",
        r#""0""#,
    ] {
        i.insert(x, x).unwrap();
    }
    assert_eq!(i.query().filter("*", Eq, 1).unwrap().count(), 3);
    assert_eq!(i.query().filter("*", Eq, -0.0).unwrap().count(), 2);
    assert_eq!(i.query().filter("*", Lt, -1).unwrap().count(), 2);
    assert_eq!(i.query().filter("*", Le, i64::MIN).unwrap().count(), 1);
    assert_eq!(
        i.query()
            .filter("*", Eq, 9007199254740992.0)
            .unwrap()
            .count(),
        1
    );
    assert_eq!(
        i.query()
            .filter("*", Gt, 9007199254740992.0)
            .unwrap()
            .count(),
        4
    );
    assert_eq!(i.query().filter("*", Eq, u64::MAX).unwrap().count(), 1);
    assert_eq!(i.query().filter("*", Ge, u64::MAX).unwrap().count(), 3);
    assert_eq!(i.query().filter("*", Eq, true).unwrap().count(), 1);
    assert_eq!(i.query().filter("*", Eq, Value::Null).unwrap().count(), 1);
    assert!(i.query().filter("*", Eq, f64::NAN).is_err());
    assert!(i.query().filter("*", Lt, f64::INFINITY).is_err());
    assert!(i.insert("bad", "18446744073709551616").is_err());
    assert!(i.insert("bad", "1e500").is_err());
}

#[test]
fn chunk_boundaries_nested_arrays_unicode_and_last_wins_agree() {
    let input = r#" [
        {"id":"a","object":{"list":[{"x":0}]}},
        {"id":5,"object":{"list":[{"x":1}]},"obj\u0065ct":{}},
        {"id":"a","object":{"list":[{"x":42}]}},
        {"id":"\u0062","object":{"list":[{"x":"x\ud83d\ude03y\n\t\u0000\"\\\/"}]}},
        {"id":"c","object":{"list":[{"\u0078":null}]},"skipped":[1,2,"],},{\"a"]},
        {"id":-0,"object":{"list":[{"x":false}]}},
        {"id":18446744073709551615,"object":{"list":[]}}
    ] "#
    .to_owned();
    for workers in [1, 2, 4, 8] {
        let path = "object.list.0.x";
        let mut i = Index::from_json([path, "id", "object"], "id", input.clone(), workers).unwrap();
        for _ in 0..2 {
            assert_eq!(i.len(), 6);
            assert!(i.get("a").unwrap().json.contains("42"));
            assert!(i.get("0").is_some());
            assert!(i.get("18446744073709551615").is_some());
            assert_eq!(i.query().filter(path, Ge, 0).unwrap().count(), 1);
            assert_eq!(i.query().filter(path, Eq, Value::Null).unwrap().count(), 1);
            assert_eq!(
                i.query()
                    .filter(path, Eq, "x😃y\n\t\0\"\\/")
                    .unwrap()
                    .collect()[0]
                    .id,
                "b"
            );
            assert_eq!(i.query().filter("id", Eq, "b").unwrap().count(), 1);
            assert_eq!(i.query().filter(path, Eq, false).unwrap().count(), 1);
            i.compact().unwrap();
        }
    }
}

#[test]
fn duplicate_ids_across_chunks_match_ordered_upserts() {
    let input = r#"[{"i":1,"x":"a"},{"i":2,"x":"b"},{"i":"1","x":"c"},{"i":3,"x":"d"},{"i":"1","x":"e"},{"i":2,"x":"f"}]"#;
    for n in [1, 2, 3, 7] {
        let mut index = Index::from_json(["x"], "i", input.into(), n).unwrap();
        assert_eq!(index.len(), 3);
        for (id, x) in [("1", "e"), ("2", "f"), ("3", "d")] {
            assert_eq!(
                index.query().filter("x", Eq, x).unwrap().collect()[0].id,
                id
            );
            assert!(index.get(id).unwrap().json.contains(x));
        }
        index.remove("2");
        index.insert("3", r#"{"x":"Z"}"#).unwrap();
        assert_eq!(index.query().filter("x", Eq, "d").unwrap().count(), 0);
        index.compact().unwrap();
        assert_eq!(index.get("3").unwrap().json, r#"{"x":"Z"}"#);
    }
}

#[test]
fn glob_patterns_match_unicode_and_preserve_literal_prefixes() {
    let mut i = Index::new(["*"]).unwrap();
    for s in [
        "Kwame", "Kwadwo", "Kwabena", "j", "jZ", "j🍒", "j[", "é🐢", "éa", "k", "",
    ] {
        i.insert(s, &format!(r#""{s}""#)).unwrap();
    }
    for (pattern, expected) in [
        ("K* ", 0),
        ("Kwa*", 3),
        ("kw*", 0),
        ("Kw?m?", 1),
        ("K*[a-z]o", 1),
        ("*[!a-z]", 4),
        ("j?", 3),
        ("j[[]", 1),
        ("**🍒", 1),
        ("é?", 2),
        ("é*", 2),
        ("*", 11),
        ("", 1),
        ("j", 1),
        ("*w*a*", 3),
    ] {
        let q = i.query().filter("*", Like, pattern).unwrap();
        assert_eq!(q.count(), expected, "{pattern}");
        assert_eq!(q.collect().len(), expected, "{pattern}");
    }
    assert!(i.query().filter("*", Like, "[a").is_err());
    assert!(i.query().filter("*", Like, 4).is_err());
}

#[test]
fn invalid_json_in_any_branch_rejects_the_whole_write() {
    let mut i = Index::new(["x"]).unwrap();
    i.insert("live", r#"{"x":7}"#).unwrap();
    for bad in [
        "",
        "[",
        "]",
        "{",
        "{,}",
        "[1,]",
        "1.",
        "-.2",
        "00",
        "1e+",
        "-",
        "null true",
        "\"unterminated",
        "\"a\nb\"",
        r#""\uD800""#,
        r#""\uDD00""#,
        r#""\uD800\uFFFF""#,
        r#""\u0""#,
        r#""\x""#,
        r#"{"x":1,"other":[trux]}"#,
        r#"{"x":1,"other":"\uDC01"}"#,
    ] {
        assert!(
            matches!(i.insert("live", bad), Err(Error::Json { .. })),
            "{bad:?}"
        );
        assert_eq!(i.query().filter("x", Eq, 7).unwrap().count(), 1);
    }
    assert!(
        i.insert("deep", &format!("{}0{}", "[".repeat(129), "]".repeat(129)))
            .is_err()
    );
    for bad in [
        "",
        "{}",
        "[",
        "]",
        "[,]",
        r#"[{"id":1},]"#,
        r#"[{"id":true}]"#,
        r#"[{"id":1},{"x":0}]"#,
        r#"[{"id":"a"} {"id":"b"}]"#,
        r#"[{"id": "a\"}]"#,
    ] {
        for n in [1, 4] {
            assert!(
                Index::from_json(["x"], "id", bad.into(), n).is_err(),
                "{bad}"
            );
        }
    }
    assert!(Index::new(["a..b"]).is_err());
    assert!(Index::new(["a", "a"]).is_err());
    assert!(i.query().filter("fake", Eq, 1).is_err());
    assert!(Index::from_json(["x"], "id", "[]".into(), 0).is_err());
    assert!(
        Index::from_json(["x"], "id", " [ \n ] ".into(), 4)
            .unwrap()
            .is_empty()
    );
}

#[test]
fn batches_validate_first_and_apply_in_caller_order() {
    let initial = [Put("a", "1"), Put("b", "2")];
    let invalid = [Remove("a"), Put("b", "0"), Put("bad", "x")];
    let valid = [Put("a", "3"), Remove("a"), Remove("b"), Put("a", "7")];
    let mut i = Index::new(["*"]).unwrap();
    i.batch(&initial).unwrap();
    assert!(i.batch(&invalid).is_err());
    assert_eq!(i.query().filter("*", Gt, 0).unwrap().count(), 2);
    i.batch(&valid).unwrap();
    assert_eq!(i.len(), 1);
    assert_eq!(i.get("a").unwrap().json, "7");
    let shared = SharedIndex::new(["*"], 8).unwrap();
    shared.batch(&initial).unwrap();
    assert!(shared.batch(&invalid).is_err());
    assert_eq!(
        shared
            .read()
            .unwrap()
            .query()
            .filter("*", Gt, 0)
            .unwrap()
            .count(),
        2
    );
    shared.batch(&valid).unwrap();
    assert_eq!(shared.get("a").unwrap().as_deref(), Some("7"));
    assert_eq!(shared.read().unwrap().len(), 1);
}

#[test]
fn compound_filters_and_mixed_sort_keys_apply_before_the_limit() {
    let mut index = Index::new(["state", "gpa", "name"]).unwrap();
    let shared = SharedIndex::new(["state", "gpa", "name"], 5).unwrap();
    for (id, state, gpa) in [
        ("A", "CA", 3.1),
        ("B", "NY", 3.6),
        ("C", "CA", 3.8),
        ("D", "CA", 3.8),
        ("E", "CA", 2.5),
        ("F", "CA", 4.0),
        ("G", "CA", 3.2),
    ] {
        let d = format!(r#"{{"state":"{state}","gpa":{gpa},"name":"{id}"}}"#);
        index.insert(id, &d).unwrap();
        shared.insert(id, &d).unwrap();
    }
    let guard = shared.read().unwrap();
    for q in [index.query(), guard.query()] {
        let q = q
            .filter("state", Eq, "CA")
            .unwrap()
            .filter("gpa", Ge, 3)
            .unwrap()
            .filter("name", Like, "[A-G]")
            .unwrap()
            .order_by("gpa", Desc)
            .unwrap()
            .order_by("name", Asc)
            .unwrap()
            .limit(3);
        assert_eq!(q.count(), 3);
        assert_eq!(
            q.collect().iter().map(|h| h.id).collect::<Vec<_>>(),
            ["F", "C", "D"]
        );
    }
    assert_eq!(
        index
            .query()
            .order_by("name", Desc)
            .unwrap()
            .limit(1)
            .collect()[0]
            .id,
        "G"
    );
    assert_eq!(
        index
            .query()
            .filter("gpa", Gt, 3.8)
            .unwrap()
            .order_by("gpa", Asc)
            .unwrap()
            .collect()[0]
            .id,
        "F"
    );
    assert!(index.query().limit(0).collect().is_empty());
}

#[test]
fn short_sort_keys_do_not_change_equality_prefix_or_numeric_order() {
    let source = r#"[{"i":1,"v":"d"},{"i":2,"v":"d\u0000"},{"i":3,"v":"duck"},
        {"i":4,"v":"duckling"},{"i":5,"v":"duck\u0000"},{"i":6,"v":"ducl"},
        {"i":7,"v":-0.0},{"i":8,"v":0},{"i":9,"v":1.00000000001},
        {"i":10,"v":1},{"i":11,"v":9007199254740993},{"i":12,"v":9007199254740992.0},
        {"i":13,"v":18446744073709551615},{"i":14,"v":1.8446744073709552e19},
        {"i":15,"v":null},{"i":16}]"#;
    let index = Index::from_json(["v"], "i", source.to_owned(), 4).unwrap();
    for (op, key, n) in [
        (Eq, "d", 1),
        (Prefix, "d", 6),
        (Prefix, "d\0", 1),
        (Prefix, "duck", 3),
        (Prefix, "duckl", 1),
        (Lt, "duck", 2),
        (Gt, "duck", 3),
    ] {
        let q = index.query().filter("v", op, key).unwrap();
        assert_eq!(q.count(), n);
        assert_eq!(q.collect().len(), n);
    }
    for (op, key, n) in [
        (Eq, 0, 2),
        (Gt, 1, 5),
        (Eq, 9007199254740993_u64, 1),
        (Le, u64::MAX, 7),
    ] {
        assert_eq!(index.query().filter("v", op, key).unwrap().count(), n);
    }
    let ordered = index.query().order_by("v", Asc).unwrap().collect();
    assert_eq!(ordered[0].id, "16");
    assert_eq!(ordered[1].id, "15");
    assert_eq!(ordered[4].id, "10");
    assert_eq!(ordered[5].id, "9");
    assert_eq!(ordered[6].id, "12");
    assert_eq!(ordered[7].id, "11");
}

#[test]
fn speculative_boundaries_inside_nested_values_fall_back_to_valid_documents() {
    let source = r#"[{"i":1,"d":[{}, {}, {}, {}, {}, {}, {}, {}],"x":7},{"i":2,"d":"},{},{},{},{},{},{},{","x":8}]"#;
    for workers in [1, 2, 4, 8] {
        let index = Index::from_json(["x"], "i", source.to_owned(), workers).unwrap();
        assert_eq!(index.len(), 2);
        assert_eq!(index.query().filter("x", Ge, 7).unwrap().count(), 2);
    }
}

#[test]
fn batched_writes_keep_per_key_order_across_many_shards() {
    let shared = SharedIndex::new(["*"], 32).unwrap();
    let ids = (0..128).map(|i| i.to_string()).collect::<Vec<_>>();
    let mut changes = Vec::new();
    for key in &ids {
        changes.push(Put(key, "1"));
    }
    for key in ids.iter().rev() {
        changes.extend([Put(key, "2"), Remove(key), Put(key, "3")]);
    }
    for key in ids.iter().step_by(2) {
        changes.push(Remove(key));
    }
    shared.batch(&changes).unwrap();
    let r = shared.read().unwrap();
    assert_eq!(r.len(), 64);
    assert_eq!(r.query().filter("*", Eq, 3).unwrap().count(), 64);
    for (i, key) in ids.iter().enumerate() {
        assert_eq!(r.get(key).is_some(), i % 2 == 1);
    }
}

#[test]
fn compiled_array_indices_preserve_numeric_member_names_in_wide_schemas() {
    let mut paths = (0..23)
        .rev()
        .map(|n| format!("data.{n}"))
        .collect::<Vec<_>>();
    paths.extend(["data.01", "data.+1", "data.0.k", "*", "more"].map(String::from));
    let input = r#"[{"i":1,"data":[{"k":true},42,43,44,45,46,47,48,49,50,51,52]},
                  {"i":2,"data":{"0":{"k":true},"1":41,"+1":42,"01":43,"12":53}},
                  {"i":3,"data":[1,2],"data":{"01":true}}]"#;
    let index = Index::from_json(&paths, "i", input.into(), 3).unwrap();
    for index in [
        &index,
        &Index::from_snapshot(index.snapshot().unwrap()).unwrap(),
    ] {
        for (path, value, id) in [
            ("data.1", 42, "1"),
            ("data.1", 41, "2"),
            ("data.11", 52, "1"),
            ("data.12", 53, "2"),
            ("data.+1", 42, "2"),
            ("data.01", 43, "2"),
        ] {
            let hits = index.query().filter(path, Eq, value).unwrap().collect();
            assert_eq!(hits.len(), 1);
            assert_eq!(hits[0].id, id);
        }
        assert_eq!(
            index.query().filter("data.0.k", Eq, true).unwrap().count(),
            2
        );
        assert_eq!(
            index.query().filter("data.01", Eq, true).unwrap().collect()[0].id,
            "3"
        );
        assert_eq!(index.query().filter("data.1", Eq, 2).unwrap().count(), 0);
        assert!(index.query().filter("data", Eq, 0).is_err());
        assert!(index.query().filter("data.001", Eq, 0).is_err());
        assert_eq!(index.query().filter("*", Eq, 0).unwrap().count(), 0);
    }
}
