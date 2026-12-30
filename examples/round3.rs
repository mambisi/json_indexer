//! Round 3 query benchmark on generated data, independent of movies.json.
//! Report the first-use cost separately from any repeated measurement.
use json_index_codex::{Access, Direction::Desc, Index, MatchMode, Op, Result};
use std::fmt::Write;
use std::hint::black_box;
use std::time::Instant;

fn time<T>(label: &str, loops: usize, mut query: impl FnMut() -> T) {
    black_box(query());
    let start = Instant::now();
    for _ in 0..loops {
        black_box(query());
    }
    println!(
        "{label}_us={:.4}",
        start.elapsed().as_secs_f64() * 1e6 / loops as f64
    );
}

fn main() -> Result<()> {
    let mut data = String::from("[");
    const N: usize = 20_000;
    let mut sum = 0;
    let mut hits = Vec::new();
    let mut phrases = 0;
    for i in 0..N {
        if i != 0 {
            data.push(',');
        }
        let region = (i * 17) % 47;
        let ms = (i * 113) % 1009;
        let body = if i.is_multiple_of(51) {
            phrases += 1;
            "error rate alert at 東京"
        } else if i.is_multiple_of(7) {
            "error handling routine"
        } else {
            "event stream normal"
        };
        let id = format!("{i:05}");
        if region == 12 && (200..800).contains(&ms) {
            hits.push((ms, id.clone()));
        }
        sum += ms;
        write!(data,r#"{{"id":"{id}","region":{region},"ms":{ms},"body":"{body}","node":{{"label":"server-{i}","zone":"zone-{}"}},"tags":["api","web-{}"]}}"#,i%37,i%9).unwrap();
    }
    data.push(']');
    hits.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
    let mut index = Index::from_json(["region", "ms", "body", "tags"], "id", data, 8)?;
    let start = Instant::now();
    index.create_index("region_ms", ["region", "ms"])?;
    println!(
        "create_composite_ms={:.4}",
        start.elapsed().as_secs_f64() * 1e3
    );
    let select = || {
        index
            .query()
            .filter("region", Op::Eq, black_box(12))
            .unwrap()
            .filter("ms", Op::Ge, black_box(200))
            .unwrap()
            .filter("ms", Op::Lt, black_box(800))
            .unwrap()
            .order_by("ms", Desc)
            .unwrap()
            .limit(10)
    };
    let plan = select().explain();
    assert_eq!(plan.steps[0].access, Access::Composite);
    assert_eq!(plan.steps[0].candidates, hits.len());
    assert!(
        select()
            .collect()
            .iter()
            .map(|h| h.id)
            .eq(hits.iter().take(10).map(|p| p.1.as_str()))
    );
    time("compound_order", 3000, || select().collect());
    time("covering_projection", 2000, || {
        select().project(["region", "ms", "body", "tags"]).unwrap()
    });
    time("mixed_projection", 1500, || {
        select().project(["ms", "node.label", "node.zone"]).unwrap()
    });
    let summary = || index.query().stats(black_box("ms")).unwrap();
    let start = Instant::now();
    assert_eq!(summary().integer_sum, Some(sum as i128));
    println!("stats_cold_us={:.4}", start.elapsed().as_secs_f64() * 1e6);
    time("stats_warm", 10000, summary);
    let ordered = || index.query().order_by("ms", Desc).unwrap();
    let all = ordered().collect();
    let page = || ordered().offset(black_box(18_000)).limit(10).collect();
    assert_eq!(page(), all[18000..18010]);
    time("offset_18k", 2000, page);
    let search = || {
        index
            .query()
            .match_phrase("body", black_box("error rate"))
            .unwrap()
            .count()
    };
    let start = Instant::now();
    assert_eq!(search(), phrases);
    println!("phrase_cold_ms={:.4}", start.elapsed().as_secs_f64() * 1e3);
    time("phrase_warm", 100, search);
    time("bm25_top10", 80, || {
        index
            .query()
            .limit(10)
            .ranked("body", black_box("error rate"), MatchMode::All)
            .unwrap()
    });
    Ok(())
}
