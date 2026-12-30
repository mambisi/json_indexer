// Run this in a temporary copy of indexer 0.2.8 with tools/compare.py.
use indexer::{BatchTransaction, Index, IndexJson, IndexOrd, Indexer, JsonPathOrder, Op};
use serde_json::Value;
use std::hint::black_box;
use std::time::Instant;

fn main() {
    let input = std::fs::read_to_string(std::env::args().nth(1).unwrap()).unwrap();
    let start = Instant::now();
    let rows: Vec<Value> = serde_json::from_str(&input).unwrap();
    drop(input);
    let parsed = start.elapsed();
    let mut index = Index::new(Indexer::Json(IndexJson {
        path_orders: vec![
            JsonPathOrder::new("release_date", IndexOrd::DESC),
            JsonPathOrder::new("title", IndexOrd::ASC),
        ],
    }));
    index.batch(|batch| {
        for row in &rows {
            batch.insert(row["id"].as_str().unwrap(), row.clone());
        }
        batch.commit();
    });
    drop(rows);
    println!(
        "original rows={} parse_ms={:.3} build_ms={:.3}",
        index.size(),
        parsed.as_secs_f64() * 1000.,
        start.elapsed().as_secs_f64() * 1000.
    );
    macro_rules! time {
        ($name:literal,$iters:expr,$path:literal,$op:ident,$arg:expr) => {{
            let query = || index.find_where($path, Op::$op, black_box($arg)).count();
            let hits = query();
            if std::env::var_os("VERIFY_IDS").is_some() {
                let found = index.find_where($path, Op::$op, $arg);
                let ids = found
                    .get()
                    .iter()
                    .map(|(id, _)| id.as_str())
                    .collect::<Vec<_>>();
                println!("ids {} {}", $name, ids.join(","));
            }
            let start = Instant::now();
            for _ in 0..$iters {
                black_box(query());
            }
            println!(
                "{} hits={} count_ns={:.1}",
                $name,
                hits,
                start.elapsed().as_nanos() as f64 / $iters as f64
            );
        }};
    }
    time!("equality", 10000, "title", EQ, "Shazam!");
    time!("prefix", 1000, "title", LIKE, "Jumanji*");
    time!("range", 10, "release_date", GT, 1_450_000_000);
}
