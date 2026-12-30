use MatchMode::*;
use json_index_codex::{Access, Change, Index, MatchMode, Op, Query, Result, SharedIndex};

const INPUT: &str = r#"[
 {"id":"a","body":"Quick BROWN fox fox","n":1},
 {"id":"b","body":"quick, brown dog","n":1},
 {"id":"c","body":"fox quick red brown","n":2},
 {"id":"d","body":"foxtrot foo"},
 {"id":"e","body":"\u212Aite snow 雪, café"},
 {"id":"f","body":null},{"id":"g"},{"id":"h","body":""}
]"#;

fn check<'a>(q: impl Fn() -> Query<'a, 'static>) -> Result<()> {
    let ids = |q: Query<'a, 'static>| {
        q.order_by_id()
            .collect()
            .into_iter()
            .map(|h| h.id)
            .collect::<Vec<_>>()
    };
    let all = q().match_all("body", "quick FOX fox")?;
    assert_eq!(all.explain().steps[0].access, Access::Inverted);
    assert_eq!(ids(all), ["a", "c"]);
    assert_eq!(
        ids(q().match_any("body", "dog fox FOX unknown")?),
        ["a", "b", "c"]
    );
    assert_eq!(ids(q().match_phrase("body", "quick-brown")?), ["a", "b"]);
    assert_eq!(ids(q().match_phrase("body", "fox FOX")?), ["a"]);
    assert_eq!(ids(q().match_phrase("body", "KITE snow 雪 CAFÉ")?), ["e"]);
    assert_eq!(ids(q().match_phrase("body", "fox quick")?), ["c"]);
    assert_eq!(
        ids(q().match_all("body", "fox")?.filter("n", Op::Ge, 2)?),
        ["c"]
    );
    assert_eq!(
        ids(q()
            .match_all("body", "fox")?
            .or()
            .match_phrase("body", "quick brown")?),
        ["a", "b", "c"]
    );
    assert_eq!(
        ids(q().match_all("body", "quick fox")?.negate()?),
        ["b", "d", "e", "f", "g", "h"]
    );
    assert_eq!(
        q().match_phrase("body", "quick brown")?.negate()?.count(),
        6
    );
    assert_eq!(q().match_phrase("body", "unknown")?.negate()?.count(), 8);
    assert!(q().match_any("body", "   !").is_err());
    let ranked = q().ranked("body", "fox", All)?;
    assert_eq!(
        ranked.iter().map(|r| r.hit.id).collect::<Vec<_>>(),
        ["a", "c"]
    );
    assert!(ranked[0].score > ranked[1].score);
    // Six string fields (including an empty string), seventeen words, two
    // documents with fox. The first document contains fox twice.
    let idf = (1.0_f64 + (6.0 - 2.0 + 0.5) / (2.0 + 0.5)).ln();
    let expected = idf * 2.0 * 2.2 / (2.0 + 1.2 * (0.25 + 0.75 * 4.0 / (17.0 / 6.0)));
    assert!((ranked[0].score - expected).abs() < 1e-12);
    assert_eq!(
        q().offset(1).limit(1).ranked("body", "fox", Any)?,
        ranked[1..]
    );
    assert_eq!(
        q().filter("n", Op::Eq, 2)?.ranked("body", "fox", All)?,
        ranked[1..]
    );
    assert_eq!(q().ranked("body", "fox fox", Phrase)?.len(), 1);
    Ok(())
}

#[test]
fn ranking_and_phrases_use_one_corpus_with_or_without_shards() -> Result<()> {
    let mut index = Index::from_json(["body", "n"], "id", INPUT.into(), 1)?;
    check(|| index.query())?;
    index.prepare_full_text("body")?;
    let shared = SharedIndex::from_snapshot_sharded(index.snapshot()?, 2, 5)?;
    shared.isolate_reads();
    let view = shared.read()?;
    check(|| view.query())?;
    let changes = [
        Change::Put("a", r#"{"body":"Calm dog"}"#),
        Change::Remove("b"),
        Change::Remove("f"),
        Change::Put("d", r#"{"body":"brown fox"}"#),
        Change::Put("new", r#"{"body":"FOX fox"}"#),
    ];
    index.batch(&changes)?;
    shared.batch(&changes)?;
    check(|| view.query())?;
    drop(view);
    let next = shared.read()?;
    for text in [
        "fox",
        "dog",
        "brown fox",
        "fox fox",
        "quick",
        "kite",
        "fox quick",
    ] {
        for mode in [All, Any, Phrase] {
            let hits = next.query().ranked("body", text, mode)?;
            assert_eq!(hits, index.query().ranked("body", text, mode)?);
        }
    }
    assert_eq!(
        next.query().match_phrase("body", "fox fox")?.collect()[0].id,
        "new"
    );
    assert_eq!(next.query().match_any("body", "dog")?.collect()[0].id, "a");
    drop(next);
    shared.compact()?;
    let final_index = Index::from_snapshot(shared.snapshot()?)?;
    assert_eq!(
        final_index.query().ranked("body", "brown fox", Any)?,
        index.query().ranked("body", "brown fox", Any)?
    );
    Ok(())
}

#[test]
fn repeated_word_edits_and_relocation_do_not_leak_positions() -> Result<()> {
    let mut idx = Index::new(["text"])?;
    idx.prepare_full_text("text")?;
    for i in 0..400 {
        let id = (i * 173 % 37).to_string();
        if i % 7 == 0 {
            idx.remove(&id);
        } else {
            let doc = if i % 3 == 0 {
                r#"{"text":"dog dog dog"}"#
            } else if i % 3 == 1 {
                r#"{"text":"猫"}"#
            } else {
                "{}"
            };
            idx.insert(&id, doc)?;
        }
        let want = idx
            .query()
            .collect()
            .iter()
            .filter(|h| h.json.contains("dog"))
            .count();
        assert_eq!(idx.query().match_phrase("text", "dog dog")?.count(), want);
        assert_eq!(idx.query().ranked("text", "dog", Any)?.len(), want);
    }
    Ok(())
}

#[test]
fn the_rarest_phrase_term_can_repeat_or_start_a_document() -> Result<()> {
    let data = r#"[
        {"id":"a","body":"x x x x x"},
        {"id":"b","body":"y x x y x x y x"},
        {"id":"c","body":"x x x x x"},
        {"id":"d","body":"y x x x x"}
    ]"#;
    let index = Index::from_json(["body"], "id", data.into(), 1)?;
    let shared = SharedIndex::from(index);
    shared.prepare_full_text("body")?;
    let read = shared.read()?;
    assert!(read.indexes().is_empty());
    let seq = read.query().match_phrase("body", "x y x")?;
    assert_eq!(seq.count(), 1);
    assert_eq!(seq.collect()[0].id, "b");
    assert_eq!(read.query().match_phrase("body", "x x y")?.count(), 1);
    assert_eq!(read.query().match_phrase("body", "x x x y")?.count(), 0);
    assert_eq!(read.query().match_phrase("body", "x x x")?.count(), 3);
    Ok(())
}

#[test]
fn single_token_counts_use_live_document_frequencies() -> Result<()> {
    let mut db = Index::from_json(["body"], "id", INPUT.into(), 1)?;
    assert_eq!(db.query().match_all("body", "fox fox")?.count(), 2);
    assert_eq!(db.query().match_any("body", "fox")?.negate()?.count(), 6);
    let plan = db.query().match_phrase("body", "brown dog")?.explain();
    assert_eq!(plan.steps[0].candidates, 1);
    db.insert("b", r#"{"body":"fox fox fox"}"#)?;
    db.remove("c");
    assert_eq!(db.query().match_phrase("body", "FOX")?.count(), 2);
    assert_eq!(db.query().match_all("body", "FOX")?.negate()?.count(), 5);
    assert_eq!(
        db.query()
            .match_any("body", "FOX")?
            .offset(1)
            .limit(2)
            .count(),
        1
    );
    Ok(())
}
