use json_index_codex::{
    Access, Direction::*, Index, Op, ProjectedValue as V, Query, Result, SharedIndex, SortStrategy,
    Store,
};
use std::fmt::Write;

fn data() -> String {
    let mut out = String::from("[");
    for i in 0..311 {
        if i != 0 {
            out.push(',');
        }
        let latency = match i % 15 {
            0 => String::new(),
            1 => r#","ms":null"#.into(),
            2 => r#","ms":"other""#.into(),
            3 => r#","ms":[]"#.into(),
            _ => format!(r#","ms":{}"#, i % 19),
        };
        write!(out,r#"{{"id":"{i:04}","r":{},"cost":{}{},"tag":["雪", "b", {{"nested":true}}],"meta":{{"k":"\u212aite","v":"\u2603"}}}}"#,i%4,i%9,latency).unwrap();
    }
    out.push(']');
    out
}
const FIELDS: [&str; 6] = ["r", "ms", "cost", "tag", "meta", "meta.k"];

fn exercise<'a>(normal: &Index, q: impl Fn() -> Query<'a, 'static>, multi: bool) -> Result<()> {
    for dir in [Asc, Desc] {
        let find = |q: Query<'a, 'static>| {
            q.filter("ms", Op::Ge, 4)?
                .filter("r", Op::Eq, 1)?
                .filter("ms", Op::Lt, 17)?
                .order_by("ms", dir)
        };
        let reference = normal
            .query()
            .filter("r", Op::Eq, 1)?
            .filter("ms", Op::Ge, 4)?
            .filter("ms", Op::Lt, 17)?
            .order_by("ms", dir)?
            .collect();
        let ordered = find(q())?;
        let plan = ordered.explain();
        assert_eq!(
            plan.sort,
            if multi {
                SortStrategy::Merge
            } else {
                SortStrategy::Index
            }
        );
        for step in plan.steps {
            assert_eq!(step.access, Access::Composite);
            assert_eq!(step.index_name.as_deref(), Some("by_latency"));
            assert_eq!(step.equality_prefix, 1);
            assert_eq!(step.range_field.as_deref(), Some("ms"));
            assert!(!step.residual);
        }
        assert_eq!(ordered.count(), reference.len());
        assert_eq!(ordered.collect(), reference);
        let mut pages = Vec::new();
        let mut after = None;
        for _ in 0..400 {
            let mut query = find(q())?.limit(3);
            if let Some(cursor) = &after {
                query = query.after(cursor)?;
            }
            let page = query.collect();
            if page.is_empty() {
                break;
            }
            after = Some(query.cursor(page.last().unwrap())?);
            pages.extend(page);
        }
        assert_eq!(pages, reference);
        let query = q().order_by("r", dir)?.order_by("ms", dir)?;
        let expected = normal
            .query()
            .order_by("r", dir)?
            .order_by("ms", dir)?
            .collect();
        assert_eq!(query.collect(), expected);
        for at in [0, 4, 50, 154, 290] {
            let cursor = query.cursor(&expected[at])?;
            assert_eq!(
                q().order_by("r", dir)?
                    .order_by("ms", dir)?
                    .after(&cursor)?
                    .limit(13)
                    .collect(),
                expected[at + 1..at + 14]
            );
        }
    }
    let prefix = q().filter("r", Op::Eq, 1)?;
    assert_eq!(prefix.explain().steps[0].access, Access::Composite);
    assert_eq!(
        prefix.count(),
        normal.query().filter("r", Op::Eq, 1)?.count()
    );
    let filter = |q: Query<'a, 'static>| {
        q.filter("r", Op::Eq, 1)?
            .filter("ms", Op::Gt, 10)?
            .filter("cost", Op::Ge, 5)
    };
    assert!(filter(q())?.explain().steps[0].residual);
    assert_eq!(
        filter(q())?.count(),
        normal
            .query()
            .filter("r", Op::Eq, 1)?
            .filter("ms", Op::Gt, 10)?
            .filter("cost", Op::Ge, 5)?
            .count()
    );
    let proj = q()
        .order_by_id()
        .limit(2)
        .select(["r", "ms", "tag", "meta", "meta.k"])?;
    assert!(proj.explain().covering);
    let rows = proj.collect()?;
    assert_eq!(rows[0].values[1], V::Missing);
    assert_eq!(rows[1].values[1], V::Null);
    assert_eq!(
        rows[0].values[2],
        V::Array(r#"["雪", "b", {"nested":true}]"#)
    );
    assert_eq!(
        rows[0].values[3],
        V::Object(r#"{"k":"\u212aite","v":"\u2603"}"#)
    );
    assert_eq!(rows[0].values[4], V::Text("Kite".into()));
    let projection =
        q().order_by_id()
            .limit(2)
            .select(["meta.k", "meta.v", "tag.2.nested", "bad", "id"])?;
    assert_eq!(
        projection.explain().extracted,
        ["meta.v", "tag.2.nested", "bad", "id"]
    );
    let mut n = 0;
    projection.for_each(|id, values| {
        assert_eq!(
            values,
            [
                V::Text("Kite".into()),
                V::Text("☃".into()),
                V::Bool(true),
                V::Missing,
                V::Text(id.into())
            ]
        );
        n += 1;
    })?;
    assert_eq!(n, 2);
    Ok(())
}

#[test]
fn compound_bounds_and_projection_agree_with_scalar_reference_across_views() -> Result<()> {
    let mut normal = Index::from_json(FIELDS, "id", data(), 2)?;
    let mut idx = Index::from_json(FIELDS, "id", data(), 2)?;
    idx.create_index("by_latency", ["r", "ms"])?;
    idx.create_index("by_cost", ["cost", "r", "ms"])?;
    assert!(idx.create_index("by_cost", ["r", "ms"]).is_err());
    assert!(idx.create_index("bad", ["r", "r"]).is_err());
    assert!(idx.create_index("bad", ["r", "whatever"]).is_err());
    exercise(&normal, || idx.query(), false)?;
    for item in [&mut idx, &mut normal] {
        assert!(item.remove("0097"));
        item.insert("0065", r#"{"r":1,"ms":8,"cost":1}"#)?;
        item.insert("new", r#"{"r":1,"ms":15}"#)?;
    }
    idx.compact()?;
    let bytes = idx.snapshot()?;
    let restored = Index::from_snapshot(bytes.clone())?;
    exercise(&normal, || restored.query(), false)?;
    let shared = SharedIndex::from_snapshot_sharded(bytes, 3, 7)?;
    assert_eq!(idx.indexes(), shared.indexes()?);
    let view = shared.read()?;
    exercise(&normal, || view.query(), true)?;
    drop(view);
    assert!(shared.drop_index("by_latency")?);
    shared.create_index("by_latency", ["r", "ms"])?;
    shared.remove("0081")?;
    normal.remove("0081");
    shared.insert("new", r#"{"r":1,"ms":11}"#)?;
    normal.insert("new", r#"{"r":1,"ms":11}"#)?;
    let local = Index::from_snapshot(shared.snapshot()?)?;
    exercise(&normal, || local.query(), false)?;
    Ok(())
}

#[test]
fn store_isolates_names_and_validates_projections() -> Result<()> {
    let mut store = Store::new();
    store
        .create("one", ["r"])?
        .insert("a", r#"{"r":1,"x":"\u0041","f":{"nested":true}}"#)?;
    store.create("two", ["r"])?;
    assert!(store.create("one", ["r"]).is_err());
    assert_eq!(store.names().count(), 2);
    assert!(store.get("unknown").is_err());
    let one = store.get("one")?;
    assert!(one.query().select(["x..y"]).is_err());
    assert!(one.query().select(["x", "x"]).is_err());
    assert_eq!(
        one.query().project(["x", "f"])?[0].values,
        [V::Text("A".into()), V::Object(r#"{"nested":true}"#)]
    );
    assert_eq!(store.remove("one").unwrap().len(), 1);
    assert!(store.get("two")?.is_empty());
    let mut live = Store::new();
    live.create_shared("logs", ["r"], 4)?.insert("a", "{}")?;
    assert_eq!(live.get("logs")?.len()?, 1);
    Ok(())
}

#[test]
fn rank_windows_preserve_ties_gaps_and_empty_shards() -> Result<()> {
    let mut index = Index::from_json(FIELDS, "id", data(), 1)?;
    for i in (0..100).step_by(7) {
        index.remove(&format!("{i:04}"));
    }
    index.create_index("region_ms", ["r", "ms"])?;
    let shared = SharedIndex::from_snapshot_sharded(index.snapshot()?, 4, 19)?;
    let view = shared.read()?;
    for dir in [Asc, Desc] {
        for kind in 0..5 {
            fn make<'a>(
                q: Query<'a, 'static>,
                kind: u8,
                dir: json_index_codex::Direction,
            ) -> Result<Query<'a, 'static>> {
                match kind {
                    0 => q.order_by("ms", dir),
                    1 => q.filter("ms", Op::Ge, 5)?.order_by("ms", dir),
                    2 => q.order_by("r", dir)?.order_by("ms", dir),
                    3 => q.filter("r", Op::Eq, 0)?.order_by("ms", dir),
                    _ => Ok(q.order_by_id()),
                }
            }
            let all = make(index.query(), kind, dir)?.collect();
            for offset in [0, 31, 32, 33, 45, 79, 100, 167, 213, 266, 299, usize::MAX] {
                let want = all.iter().skip(offset).take(7).copied().collect::<Vec<_>>();
                assert_eq!(
                    make(index.query(), kind, dir)?
                        .offset(offset)
                        .limit(7)
                        .collect(),
                    want
                );
                assert_eq!(
                    make(view.query(), kind, dir)?
                        .offset(offset)
                        .limit(7)
                        .collect(),
                    want
                );
            }
        }
    }
    Ok(())
}
