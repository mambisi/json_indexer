use json_index_codex::{
    Cursor,
    Direction::{self, *},
    Index, Op, Query, Result, SharedIndex, SortStrategy,
};
use std::cmp::Reverse;

const FIELDS: [&str; 4] = ["sort", "group", "name", "tags"];
const N: usize = 3359;

fn key(i: usize) -> Option<Option<usize>> {
    match i % 7 {
        0..=2 => None,
        3 => Some(None),
        _ => Some(Some(i % 13)),
    }
}
fn id(i: usize) -> String {
    format!("row-{i}")
}
fn doc(i: usize) -> String {
    let start = match key(i) {
        None => String::new(),
        Some(None) => r#""sort":null,"#.into(),
        Some(Some(n)) => format!(r#""sort":{n},"#),
    };
    format!(
        r#"{{{start}"group":{},"tags":[{}],"name":"same long prefix repeated through every single record / {i:04}"}}"#,
        i % 5,
        i % 31
    )
}

fn page<'a>(
    make: impl Fn() -> Query<'a, 'static>,
    expected: &[String],
    sort: SortStrategy,
) -> Result<()> {
    let q = make();
    assert_eq!(q.explain().sort, sort);
    let all = q.collect();
    assert_eq!(all.len(), expected.len());
    for (hit, want) in all.iter().zip(expected) {
        assert_eq!(hit.id, want);
    }
    let mut cursor: Option<Cursor> = None;
    let mut read = 0;
    for _ in 0..=expected.len() / 37 + 1 {
        let mut q = make();
        if let Some(c) = &cursor {
            q = q.after(c)?;
            assert!(q.explain().keyset);
        }
        let q = q.limit(37);
        let got = q.collect();
        assert_eq!(q.count(), got.len());
        if got.is_empty() {
            break;
        }
        cursor = Some(q.cursor(got.last().unwrap())?);
        for h in got {
            assert_eq!(h.id, expected[read]);
            read += 1;
        }
    }
    assert_eq!(read, expected.len());
    for n in [
        0,
        1,
        16,
        512,
        755,
        995,
        expected.len().saturating_sub(2),
        usize::MAX,
    ] {
        let q = make().offset(n).limit(19);
        let hits = q.collect();
        assert_eq!(hits.len(), q.count());
        assert_eq!(hits.len(), expected.len().saturating_sub(n).min(19));
        for (h, want) in hits.iter().zip(expected.iter().skip(n)) {
            assert_eq!(h.id, want);
        }
    }
    Ok(())
}

fn verify<'a>(base: impl Fn() -> Query<'a, 'static>, strategy: SortStrategy) -> Result<()> {
    for dir in [Asc, Desc] {
        let mut numbers = (0..N).collect::<Vec<_>>();
        let by_id = |i: &usize| id(*i);
        numbers.sort_by_key(by_id);
        match dir {
            Asc => numbers.sort_by_key(|&i| key(i)),
            Desc => numbers.sort_by_key(|&i| Reverse(key(i))),
        }
        let expected = numbers.iter().map(by_id).collect::<Vec<_>>();
        page(
            || base().order_by("sort", dir).unwrap(),
            &expected,
            strategy,
        )?;
        let expected = numbers
            .iter()
            .filter(|&&i| matches!(key(i), Some(Some(1 | 3 | 5 | 12))))
            .map(by_id)
            .collect::<Vec<_>>();
        page(
            || {
                base()
                    .is_in("sort", [12, 1, 1, 3, 5])
                    .unwrap()
                    .order_by("sort", dir)
                    .unwrap()
            },
            &expected,
            strategy,
        )?;
        let expected = numbers
            .iter()
            .filter(|&&i| !matches!(key(i), Some(Some(1 | 3 | 5 | 12))))
            .map(by_id)
            .collect::<Vec<_>>();
        page(
            || {
                base()
                    .is_in("sort", [12, 1, 1, 3, 5])
                    .unwrap()
                    .negate()
                    .unwrap()
                    .order_by("sort", dir)
                    .unwrap()
            },
            &expected,
            strategy,
        )?;
        let expected = numbers
            .iter()
            .filter(|&&i| key(i).is_none())
            .map(by_id)
            .collect::<Vec<_>>();
        page(
            || {
                base()
                    .is_missing("sort")
                    .unwrap()
                    .order_by("sort", dir)
                    .unwrap()
            },
            &expected,
            strategy,
        )?;
        let expected = numbers
            .iter()
            .filter(|&&i| i % 31 == 1 || i % 5 == 2)
            .map(by_id)
            .collect::<Vec<_>>();
        page(
            || {
                base()
                    .array_contains("tags", 1)
                    .unwrap()
                    .or()
                    .is_in("group", [2])
                    .unwrap()
                    .order_by("sort", dir)
                    .unwrap()
            },
            &expected,
            SortStrategy::Sort,
        )?;
    }
    let mut numbers = (0..N)
        .filter(|i| i % 31 == 4 || i % 5 == 3)
        .collect::<Vec<_>>();
    numbers.sort_by_key(|&i| (Reverse(key(i)), i % 5, id(i)));
    let expected = numbers.into_iter().map(id).collect::<Vec<_>>();
    page(
        || {
            base()
                .array_contains("tags", 4)
                .unwrap()
                .or_filter("group", Op::Eq, 3)
                .unwrap()
                .order_by("sort", Desc)
                .unwrap()
                .order_by("group", Asc)
                .unwrap()
        },
        &expected,
        SortStrategy::Sort,
    )?;
    let mut expected = (0..N).map(id).collect::<Vec<_>>();
    expected.sort();
    page(|| base().order_by_id(), &expected, strategy)?;
    Ok(())
}

#[test]
fn every_page_matches_a_reference_sort_including_long_ties_and_sparse_columns() -> Result<()> {
    let mut index = Index::new(FIELDS)?;
    for i in (0..N).rev() {
        index.insert(&id(i), &doc(i))?;
    }
    verify(|| index.query(), SortStrategy::Index)?;
    let compact = Index::from_snapshot(index.snapshot()?)?;
    let shared = SharedIndex::from_index(compact, 9)?;
    let view = shared.read()?;
    verify(|| view.query(), SortStrategy::Merge)?;
    Ok(())
}

#[test]
fn a_deleted_anchor_is_a_position_even_when_a_shard_moves_or_a_tied_value_changes() -> Result<()> {
    let shared = SharedIndex::new(FIELDS, 5)?;
    for i in 0..100 {
        shared.insert(&format!("{i:02}"), r#"{"sort":7}"#)?;
    }
    let cursor = {
        let view = shared.read()?;
        let q = view.query().order_by("sort", Desc)?.limit(59);
        let hits = q.collect();
        q.cursor(hits.last().unwrap())?
    };
    assert_eq!(cursor.id(), "58");
    shared.remove("58")?;
    shared.insert("59", r#"{"sort":8}"#)?;
    shared.insert("13", r#"{"sort":5}"#)?;
    shared.insert("58z", r#"{"sort":7}"#)?;
    let local = Index::from_snapshot(shared.snapshot()?)?;
    let make = |dir: Direction| local.query().order_by("sort", dir).unwrap();
    let q = make(Desc).after(&cursor)?;
    let hits = q.collect();
    assert_eq!(hits.first().unwrap().id, "58z");
    assert_eq!(hits.last().unwrap().id, "13");
    assert_eq!(q.offset(1).limit(1).collect()[0].id, "60");
    assert!(make(Asc).after(&cursor).is_err());
    assert!(make(Desc).after(&cursor)?.order_by("tags", Asc).is_err());
    assert!(local.query().cursor_for("60").is_err());
    assert!(make(Desc).cursor_for("58").is_err());
    Ok(())
}

#[test]
fn a_thousand_shared_prefix_keys_form_a_deduplicated_composable_union() -> Result<()> {
    let mut index = Index::new(FIELDS)?;
    for i in (0..N).rev() {
        index.insert(&id(i), &doc(i))?;
    }
    index.compact()?;
    let mut keys = (0..1000)
        .rev()
        .map(|i| {
            format!(
                "same long prefix repeated through every single record / {:04}",
                i * 3
            )
        })
        .collect::<Vec<_>>();
    keys.extend_from_within(0..200);
    let q = index.query().is_in("name", &keys)?;
    assert_eq!(q.count(), 1000);
    assert_eq!(q.collect().len(), 1000);
    assert_eq!(index.query().not_in("name", &keys)?.count(), N - 1000);
    let ordered = q
        .filter("group", Op::Eq, 4)?
        .or()
        .is_in("name", &keys[..3])?
        .order_by("name", Asc)?
        .offset(190)
        .limit(10);
    let mut expect = (0..1000)
        .map(|i| i * 3)
        .filter(|&i| i % 5 == 4 || i >= 2991)
        .skip(190)
        .take(10)
        .map(id);
    for hit in ordered.collect() {
        assert_eq!(hit.id, expect.next().unwrap());
    }
    assert!(expect.next().is_none());
    Ok(())
}
