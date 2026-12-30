use json_index_codex::{Direction, Index, Op};
use std::hint::black_box;
use std::time::Instant;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args().skip(1);
    let path = args
        .next()
        .ok_or("Pass the movies.json path and optionally a worker count")?;
    let workers = args.next().unwrap_or_else(|| "1".into()).parse()?;
    let input = std::fs::read_to_string(path)?;
    let len = input.len();
    let start = Instant::now();
    let index = Index::from_json(["release_date", "title"], "id", input, workers)?;
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "codex workers={workers} rows={} build_ms={:.3} MB/s={:.1}",
        index.len(),
        elapsed * 1000.,
        len as f64 / elapsed / 1e6
    );

    macro_rules! time {
        ($name:literal,$iters:expr,$path:literal,$op:ident,$arg:expr) => {{
            let query = || {
                index
                    .query()
                    .filter($path, Op::$op, black_box($arg))
                    .unwrap()
            };
            let hits = query().count();
            if std::env::var_os("VERIFY_IDS").is_some() {
                let ids = query().collect().iter().map(|h| h.id).collect::<Vec<_>>();
                println!("ids {} {}", $name, ids.join(","));
            }
            let start = Instant::now();
            for _ in 0..$iters {
                black_box(query().count());
            }
            let count_ns = start.elapsed().as_nanos() as f64 / $iters as f64;
            let iters = if hits > 100 { 1000 } else { 20000 };
            assert_eq!(hits, query().collect().len());
            let start = Instant::now();
            for _ in 0..iters {
                black_box(query().collect());
            }
            println!(
                "{} hits={} count_ns={:.1} collect_borrowed_ns={:.1}",
                $name,
                hits,
                count_ns,
                start.elapsed().as_nanos() as f64 / iters as f64
            );
        }};
    }
    time!("equality", 100_000, "title", Eq, "Shazam!");
    time!("prefix", 100_000, "title", Like, "Jumanji*");
    time!("range", 100_000, "release_date", Gt, 1_450_000_000);
    let matches = index
        .query()
        .filter("title", Op::Like, "Jumanji*")?
        .order_by("release_date", Direction::Desc)?
        .limit(10)
        .collect();
    println!(
        "Jumanji IDs by newest first {:?}",
        matches.iter().map(|hit| hit.id).collect::<Vec<_>>()
    );
    Ok(())
}
