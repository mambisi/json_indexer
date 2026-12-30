//! Mixed-reader benchmark. All writers replace existing IDs inside the
//! readers' key range. A read holds one consistent view for one query.
use json_index_codex::{Direction, Op, Result, SharedIndex};
use std::fmt::Write;
use std::hint::black_box;
use std::sync::{
    Barrier,
    atomic::{AtomicBool, Ordering},
};
use std::time::{Duration, Instant};

fn main() -> Result<()> {
    let shards = std::env::args()
        .nth(1)
        .map(|s| s.parse().unwrap())
        .unwrap_or(8);
    let mut json = String::from("[");
    let mut docs = Vec::new();
    for i in 0..20_000 {
        let doc = format!(
            r#"{{"id":"{i}","region":"r{}","ms":{},"tags":["api","bucket{}"],"label":"server on shard {}"}}"#,
            i % 24,
            i % 1000,
            i % 9,
            i % 241
        );
        let changed = doc
            .replace("\"api\"", "\"www\"")
            .replace(
                &format!("\"ms\":{}", i % 1000),
                &format!("\"ms\":{}", (999 - i % 1000)),
            )
            .replace("\"ms\":", &format!("\"state\":{},\"ms\":", i % 7));
        if i > 0 {
            json.push(',');
        }
        write!(json, "{doc}").unwrap();
        docs.push((i.to_string(), [doc, changed]));
    }
    json.push(']');
    let shared =
        SharedIndex::from_json_sharded(["region", "ms", "tags", "label"], "id", json, 8, shards)?;
    for heavy in [false, true] {
        let start = Barrier::new(7);
        let stop = AtomicBool::new(false);
        std::thread::scope(|s| {
            let mut jobs = Vec::new();
            for worker in 0..6 {
                let (docs, db, start, stop) = (&docs, &shared, &start, &stop);
                jobs.push(s.spawn(move || {
                    let mut n = 0usize;
                    start.wait();
                    while !stop.load(Ordering::Relaxed) {
                        let slot = (worker * 193 + n * 7151) % docs.len();
                        if worker < 2 {
                            let (id, values) = &docs[slot];
                            assert!(!db.insert(id, &values[(n / docs.len()) % 2]).unwrap());
                        } else {
                            let view = db.read().unwrap();
                            let q = view.query();
                            match n % 4 {
                                0 => {
                                    black_box(q.filter("ms", Op::Ge, slot % 1000).unwrap().count());
                                }
                                1 => {
                                    black_box(
                                        q.order_by("ms", Direction::Desc)
                                            .unwrap()
                                            .limit(12)
                                            .collect(),
                                    );
                                }
                                2 if heavy => {
                                    black_box(
                                        q.filter("ms", Op::Gt, slot % 1000)
                                            .unwrap()
                                            .group_by("region")
                                            .unwrap()
                                            .sum("ms")
                                            .unwrap(),
                                    );
                                }
                                2 => {
                                    black_box(q.array_contains("tags", "api").unwrap().count());
                                }
                                _ => {
                                    black_box(
                                        q.filter("region", Op::Eq, "r6")
                                            .unwrap()
                                            .limit(10)
                                            .collect(),
                                    );
                                }
                            }
                        }
                        n += 1;
                    }
                    n
                }));
            }
            start.wait();
            let t = Instant::now();
            std::thread::sleep(Duration::from_secs(1));
            stop.store(true, Ordering::Relaxed);
            let counts = jobs
                .into_iter()
                .map(|j| j.join().unwrap())
                .collect::<Vec<_>>();
            let elapsed = t.elapsed().as_secs_f64();
            println!(
                "shards={shards} heavy={heavy} write/s={:.0} read/s={:.0} per_thread={counts:?}",
                counts[..2].iter().sum::<usize>() as f64 / elapsed,
                counts[2..].iter().sum::<usize>() as f64 / elapsed
            );
        });
    }
    assert_eq!(shared.len()?, docs.len());
    Ok(())
}
