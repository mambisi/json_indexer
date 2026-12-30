use json_index_codex::{
    Access, Change, Direction::*, Error, Index, Op, Query, Result, SharedIndex, SortStrategy, Value,
};

const PATHS: [&str; 8] = [
    "x", "tags", "tags.0", "text", "a.b", "city", "cost", "other",
];
const DATA: &str = r#"[
 {"id":"a","x":null,"tags":[1,1.0,null,"A","A","B",{"bad":1},["C"]],"city":"Paris","cost":1,"text":"\u00c9CLAIR \ud83c\udf55\u0000x"},
 {"id":"b","x":1,"tags":["A","C"],"city":"Paris","cost":3,"text":"abcdef"},
 {"id":"c","x":1.0,"tags":[],"city":null,"cost":2.5,"text":"ABcDeF"},
 {"id":"d","x":false,"a":{"b":null},"tags":null,"cost":"4","text":"XY"},
 {"id":"e","x":"1","tags":["B","\u0041","A"],"a":{"b":42},"city":"Oslo","text":"İstanbul"},
 {"id":"f","x":{},"tags":{},"city":"Oslo","cost":-2,"text":""},
 {"id":"g","x":[],"tags":"A","city":{},"cost":true},
 {"id":"h","city":"Oslo","cost":null}
]"#;

fn ids(q: Query<'_, '_>) -> String {
    let count = q.count();
    let hits = q.collect();
    assert_eq!(hits.len(), count);
    let mut ids = hits.into_iter().map(|h| h.id).collect::<Vec<_>>();
    ids.sort_unstable();
    ids.concat()
}

// Every assertion below runs against both public entry points.
fn verify<'a>(query: impl Fn() -> Query<'a, 'static>) -> Result<()> {
    assert_eq!(ids(query().exists("x")?), "abcdefg");
    assert_eq!(ids(query().is_missing("x")?), "h");
    assert_eq!(ids(query().is_null("x")?), "a");
    assert_eq!(ids(query().is_null("a.b")?), "d");
    assert_eq!(ids(query().exists("a.b")?), "de");
    assert_eq!(ids(query().exists("other")?), "");
    assert_eq!(ids(query().is_missing("other")?), "abcdefgh");
    assert_eq!(ids(query().ne("x", 1)?), "adefg");
    assert_eq!(ids(query().ne("x", Value::Null)?), "bcdefg");
    assert_eq!(ids(query().not("x", Op::Eq, 1)?), "adefgh");
    assert_eq!(ids(query().not("x", Op::Ne, 1)?), "bch");
    assert_eq!(ids(query().not("x", Op::Lt, 2)?), "adefgh");
    assert_eq!(ids(query().not("x", Op::IsMissing, 0)?), "abcdefg");
    assert_eq!(ids(query().not("text", Op::Like, "a?c*")?), "acdefgh");
    assert_eq!(ids(query().is_in("x", [1, 1, 1])?), "bc");
    let keys = [
        Value::Int(1),
        Value::UInt(1),
        Value::Float(1.0),
        Value::Text("1"),
        Value::Null,
    ];
    assert_eq!(ids(query().is_in("x", keys)?), "abce");
    assert_eq!(ids(query().not_in("x", keys)?), "dfg");
    assert_eq!(ids(query().not_in("x", keys)?.negate()?), "abceh");
    assert_eq!(ids(query().is_in("x", keys)?.negate()?), "dfgh");
    assert_eq!(ids(query().not_in("x", [] as [i32; 0])?), "abcdefg");
    assert_eq!(ids(query().is_in("x", [] as [i32; 0])?), "");
    assert_eq!(
        ids(query().exists("x")?.ne("x", 1)?.or().is_missing("x")?),
        "adefgh"
    );
    assert_eq!(
        ids(query()
            .is_in("x", keys)?
            .or()
            .array_contains("tags", "B")?
            .or()
            .is_null("city")?),
        "abce"
    );
    assert_eq!(ids(query().array_contains("tags", "A")?), "abe");
    assert_eq!(ids(query().array_contains("tags", Value::Null)?), "a");
    assert_eq!(ids(query().array_contains("tags", 1u64)?), "a");
    assert_eq!(ids(query().array_contains("tags", "C")?), "b");
    assert_eq!(ids(query().array_contains("tags", "A")?.negate()?), "cdfgh");
    assert_eq!(
        ids(query().array_contains_all("tags", ["A", "B", "A"])?),
        "ae"
    );
    assert_eq!(
        ids(query().array_contains_all("tags", ["A", "B"])?.negate()?),
        "bcdfgh"
    );
    assert_eq!(
        ids(query().array_contains_all("tags", [] as [i32; 0])?),
        "abce"
    );
    assert_eq!(
        ids(query().array_contains_all("tags", ["missing", "B"])?),
        ""
    );
    assert_eq!(
        ids(query()
            .array_contains("tags", "A")?
            .filter("tags.0", Op::Eq, "B")?),
        "e"
    );
    assert_eq!(ids(query().contains("text", "bcd")?), "b");
    assert_eq!(ids(query().contains("text", "AIR 🍕\0x")?), "a");
    assert_eq!(ids(query().contains("text", "Y")?), "d");
    assert_eq!(ids(query().contains("text", "")?), "abcdef");
    assert_eq!(ids(query().ilike("text", "*BCDE?")?), "bc");
    assert_eq!(ids(query().ilike("text", "*Éc[a-z]air*🍕??")?), "a");
    assert_eq!(ids(query().ilike("text", "*İSTANBUL")?), "e");
    assert_eq!(ids(query().ilike("text", "?y")?), "d");
    assert_eq!(ids(query().ilike("text", "*")?), "abcdef");
    assert_eq!(ids(query().ilike("text", "*abc*")?.negate()?), "adefgh");
    assert_eq!(
        ids(query()
            .contains("text", "bcd")?
            .or()
            .contains("text", "AIR")?
            .order_by("cost", Desc)?
            .limit(1)),
        "b"
    );
    assert_eq!(
        ids(query()
            .not_in("x", [1])?
            .order_by("x", Asc)?
            .offset(1)
            .limit(4)),
        "adeg"
    );
    assert_eq!(
        ids(query()
            .is_in("x", keys)?
            .order_by("x", Desc)?
            .offset(1)
            .limit(2)),
        "bc"
    );
    assert_eq!(
        ids(query().is_missing("x")?.order_by("x", Asc)?.limit(1)),
        "h"
    );
    assert_eq!(
        query().ne("x", 42)?.explain().steps[0].access,
        Access::Complement
    );
    assert_eq!(
        query().is_in("x", keys)?.explain().steps[0].access,
        Access::Union
    );
    assert_eq!(
        query().array_contains("tags", "X")?.explain().steps[0].access,
        Access::ArrayPosting
    );
    assert_eq!(
        query().ilike("text", "*abc?")?.explain().steps[0].access,
        Access::TextSignature
    );
    assert_eq!(
        query().ilike("text", "?x")?.explain().steps[0].access,
        Access::TextScan
    );
    assert_eq!(
        query()
            .filter("cost", Op::Ge, 0)?
            .order_by("text", Desc)?
            .limit(1)
            .explain()
            .sort,
        SortStrategy::TopK
    );
    assert!(matches!(query().exists("z"), Err(Error::UnknownField(_))));
    assert!(query().negate().is_err());
    assert!(query().ilike("text", "*[").is_err());
    assert!(query().is_in("cost", [f64::NAN]).is_err());
    assert!(query().array_contains("tags", f64::INFINITY).is_err());
    Ok(())
}

#[test]
fn scalar_and_multivalue_predicates_agree_after_sharding_and_round_trips() -> Result<()> {
    let index = Index::from_json(PATHS, "id", DATA.into(), 1)?;
    verify(|| index.query())?;
    let shared = SharedIndex::from_json_sharded(PATHS, "id", DATA.into(), 3, 7)?;
    let view = shared.read()?;
    verify(|| view.query())?;
    let data = view.snapshot()?;
    drop(view);
    let mut copy = Index::from_snapshot_with_workers(data.clone(), 3)?;
    verify(|| copy.query())?;
    copy.compact()?;
    verify(|| copy.query())?;
    let shared = SharedIndex::from_snapshot_sharded(data, 4, 3)?;
    let view = shared.read()?;
    verify(|| view.query())?;
    Ok(())
}

#[test]
fn numeric_and_group_reductions_use_only_matching_rows_and_respect_the_page() -> Result<()> {
    let shared = SharedIndex::from_json(PATHS, "id", DATA.into(), 5)?;
    let view = shared.read()?;
    let q = view.query().array_contains("tags", "A")?;
    assert_eq!(q.min("cost")?, Some(Value::Int(1)));
    assert_eq!(q.max("cost")?, Some(Value::Int(3)));
    assert_eq!(q.min("city")?, Some(Value::Text("Oslo")));
    assert_eq!(q.sum("cost")?, 4.);
    assert_eq!(q.stats("cost")?.integer_sum, Some(4));
    assert_eq!(q.avg("cost")?, Some(2.));
    assert_eq!(view.query().min("cost")?, Some(Value::Bool(true)));
    assert_eq!(view.query().max("cost")?, Some(Value::Text("4")));
    assert_eq!(view.query().avg("other")?, None);
    assert_eq!(view.query().sum("other")?, 0.);
    assert_eq!(
        view.query()
            .order_by("cost", Desc)?
            .offset(1)
            .limit(2)
            .sum("cost")?,
        5.5
    );
    let groups = view.query().group_by("city")?;
    let sums = groups.sum("cost")?;
    assert_eq!(groups.avg("cost")?, sums);
    assert_eq!(sums.len(), 4);
    assert_eq!(sums[0].key, None);
    assert_eq!(sums[0].avg, None);
    assert_eq!(sums[1].key, Some(Value::Null));
    assert_eq!(sums[1].avg, Some(2.5));
    assert_eq!(sums[2].key, Some(Value::Text("Oslo")));
    assert_eq!(
        (sums[2].count, sums[2].numeric_count, sums[2].sum),
        (3, 1, Some(-2.))
    );
    assert_eq!(
        groups.top_k(2).iter().map(|g| g.key).collect::<Vec<_>>(),
        [Some(Value::Text("Oslo")), Some(Value::Text("Paris"))]
    );
    assert!(groups.top_k(0).is_empty());
    assert_eq!(
        view.query().exists("tags")?.group_by("x")?.top_k(1)[0].count,
        2
    );
    assert!(groups.sum("unindexed").is_err());
    let mut numbers = Index::new(["*"])?;
    for (i, s) in ["18446744073709551615", "18446744073709551615", "-1"]
        .iter()
        .enumerate()
    {
        numbers.insert(&i.to_string(), s)?;
    }
    assert_eq!(
        numbers.query().stats("*")?.integer_sum,
        Some(2 * i128::from(u64::MAX) - 1)
    );
    numbers.insert("0", "1e30")?;
    numbers.insert("1", "1")?;
    numbers.insert("2", "-1e30")?;
    assert_eq!(numbers.query().sum("*")?, 1.);
    numbers.insert("0", "1e308")?;
    numbers.insert("1", "1e308")?;
    assert_eq!(numbers.query().sum("*"), Err(Error::NumericOverflow));
    Ok(())
}

#[test]
fn invalid_indexed_and_unindexed_arrays_are_rejected_before_publication() -> Result<()> {
    let mut local = Index::new(PATHS)?;
    let shared = SharedIndex::new(PATHS, 3)?;
    for bad in [
        r#"[1,]"#,
        r#"[01]"#,
        r#"[1e+]"#,
        r#"["\ud800"]"#,
        r#"[{}{}]"#,
        r#"[false,,true]"#,
        r#"[null] 0"#,
        "[\"a\u{001f}\"]",
        r#"[{"x":0,}]"#,
        r#"[1.]"#,
    ] {
        for field in ["tags", "ignored"] {
            let doc = format!(r#"{{"id":1,"{field}":{bad}}}"#);
            let data = format!("[{doc}]");
            assert!(Index::from_json(PATHS, "id", data.clone(), 8).is_err());
            assert!(SharedIndex::from_json(PATHS, "id", data, 4).is_err());
            assert!(local.insert("x", &doc).is_err());
            assert!(
                shared
                    .batch(&[Change::Put("x", "{}"), Change::Put("y", &doc)])
                    .is_err()
            );
            assert!(shared.is_empty()? && local.is_empty());
        }
    }
    Ok(())
}

#[test]
fn negative_intersections_and_text_filters_mask_the_final_partial_word() -> Result<()> {
    let mut index = Index::new(["a", "name"])?;
    for n in 0..2051 {
        let tag = if n % 3 == 0 { "y" } else { "z" };
        let name = if n % 7 == 0 { "CaFé" } else { "tea" };
        index.insert(
            &n.to_string(),
            &format!(r#"{{"a":["x","{tag}","x"],"name":"{name}"}}"#),
        )?;
    }
    let missing = index
        .query()
        .array_contains_all("a", ["y", "x"])?
        .negate()?;
    assert_eq!(missing.count(), 2051 - 684);
    assert_eq!(missing.collect().len(), missing.count());
    let either = missing.or().ilike("name", "*café*")?.negate()?;
    assert_eq!(either.count(), 2051 - 98);
    assert_eq!(either.collect().len(), either.count());
    let both = index
        .query()
        .ilike("name", "*café*")?
        .negate()?
        .array_contains_all("a", ["x", "y"])?;
    assert_eq!(both.count(), 684 - 98);
    let neg = index.query().contains("name", "CaF")?.negate()?;
    assert_eq!(neg.count(), 2051 - 293);
    assert_eq!(neg.collect().len(), neg.count());
    assert_eq!(neg.explain().steps[0].access, Access::Complement);
    Ok(())
}

#[test]
fn sparse_numeric_summaries_follow_changes_to_type_and_extrema() -> Result<()> {
    let mut db = Index::new(["x"])?;
    for i in 0..200 {
        db.insert(&i.to_string(), r#"{"x":false}"#)?;
    }
    db.insert("big", r#"{"x":18446744073709551615}"#)?;
    db.insert("low", r#"{"x":-9223372036854775808}"#)?;
    db.insert("middle", r#"{"x":-1}"#)?;
    let summary = db.query().stats("x")?;
    assert_eq!(summary.integer_sum, Some(9223372036854775806));
    assert_eq!(summary.min, Some(Value::Int(i64::MIN)));
    assert_eq!(summary.max, Some(Value::UInt(u64::MAX)));
    assert_eq!(summary, db.query().exists("x")?.stats("x")?);
    let shared = SharedIndex::from_index(db, 3)?;
    shared.isolate_reads();
    assert_eq!(shared.read()?.query().stats("x")?.count, 3);
    shared.batch(&[
        Change::Put("big", r#"{"x":1.25}"#),
        Change::Put("low", r#"{"x":null}"#),
        Change::Remove("100"),
    ])?;
    let read = shared.read()?;
    let summary = read.query().stats("x")?;
    assert_eq!(summary.integer_sum, None);
    assert_eq!(summary.sum, 0.25);
    assert_eq!(summary.avg, Some(0.125));
    assert_eq!(summary, read.query().exists("x")?.stats("x")?);
    Ok(())
}
