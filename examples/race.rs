//! Run each mode in a fresh process so the 10x input and snapshot cannot
//! inflate the peak resident measurement of the 1x build and queries.
use json_index_codex::{Change, Direction, Index, Op, SharedIndex};
use std::hint::black_box;
use std::time::Instant;
use std::{env, fs, thread};

const PATHS: [&str; 2] = ["release_date", "title"];
const ROWS: usize = 19_653;

fn timed<T>(label: &str, iters: usize, mut run: impl FnMut() -> T) {
    black_box(run());
    let start = Instant::now();
    for _ in 0..iters {
        black_box(run());
    }
    println!(
        "{label}={:.6}",
        start.elapsed().as_secs_f64() * 1e6 / iters as f64
    );
}

fn queries(index: &Index, verify: bool) {
    let like = || {
        index
            .query()
            .filter("title", Op::Like, black_box("Jumanji*"))
            .unwrap()
            .collect()
    };
    let eq = || {
        index
            .query()
            .filter("title", Op::Eq, black_box("Jumanji"))
            .unwrap()
            .collect()
    };
    let dates = || {
        index
            .query()
            .filter("release_date", Op::Gt, black_box(1_500_000_000))
            .unwrap()
    };
    let gt = || dates().count();
    let and = || {
        index
            .query()
            .filter("release_date", Op::Gt, black_box(1_500_000_000))
            .unwrap()
            .filter("title", Op::Like, black_box("J*"))
            .unwrap()
            .collect()
    };
    let top = || {
        index
            .query()
            .order_by("release_date", Direction::Desc)
            .unwrap()
            .limit(black_box(10))
            .collect()
    };
    let mut ids = like().iter().map(|h| h.id).collect::<Vec<_>>();
    ids.sort_unstable();
    assert_eq!(ids, ["353486", "512200", "8844"]);
    assert_eq!(eq()[0].id, "8844");
    assert_eq!(eq().len(), 1);
    assert_eq!(gt(), 2770);
    assert_eq!(and().len(), 50);
    assert_eq!(
        top().iter().map(|h| h.id).collect::<Vec<_>>(),
        [
            "216527", "447365", "297708", "83533", "436969", "335977", "507086", "453395",
            "424775", "385687"
        ]
    );
    if verify {
        // Emit the same results in a separate, untimed process. Movie IDs
        // in this fixture are digit strings, safe to quote as JSON.
        use std::io::{BufWriter, Write};
        let mut out = BufWriter::new(std::io::stdout().lock());
        write!(out, "[").unwrap();
        for (i, hits) in [
            index.query().collect(),
            like(),
            eq(),
            dates().collect(),
            and(),
            top(),
        ]
        .into_iter()
        .enumerate()
        {
            if i != 0 {
                write!(out, ",").unwrap();
            }
            write!(out, "[").unwrap();
            for (j, hit) in hits.iter().enumerate() {
                if j != 0 {
                    write!(out, ",").unwrap();
                }
                assert!(hit.id.bytes().all(|c| c.is_ascii_digit()));
                write!(out, r#"["{}",{}]"#, hit.id, hit.json).unwrap();
            }
            write!(out, "]").unwrap();
        }
        writeln!(out, "]").unwrap();
        out.flush().unwrap();
        return;
    }
    timed("like_jumanji_us", 100_000, like);
    timed("eq_title_us", 100_000, eq);
    timed("gt_count_us", 200_000, gt);
    timed("compound_and_us", 10_000, and);
    timed("order_limit_us", 100_000, top);
}

fn tenfold(input: &str) -> String {
    let records = input
        .trim()
        .strip_prefix('[')
        .unwrap()
        .strip_suffix(']')
        .unwrap();
    let mut json = String::with_capacity(input.len() * 11);
    json.push('[');
    json.push_str(records);
    for copy in 1..10 {
        json.push(',');
        // The sample uses compact "id":"..." fields. Prefix later copies so
        // all 196,530 documents survive primary-key deduplication.
        json.push_str(&records.replace(r#""id":""#, &format!(r#""id":"{copy}:"#)));
    }
    json.push(']');
    json
}

// Four equally weighted query shapes. The operands and limits vary within
// the loop. Three of the four queries materialize borrowed documents.
const TITLES: [&str; 8] = [
    "Jumanji", "Alien", "Frozen", "Avatar", "Titanic", "Up", "Heat", "Cars",
];
const PATTERNS: [&str; 8] = [
    "Jumanji*", "Alien*", "Frozen*", "Avatar*", "Titanic*", "Up*", "Heat*", "Cars*",
];

fn read_query(query: json_index_codex::Query<'_, '_>, kind: usize, n: usize) {
    let bound = 1_000_000_000 + (n % 600_000_000) as i64;
    match kind {
        0 => {
            black_box(
                query
                    .filter("release_date", Op::Gt, black_box(bound))
                    .unwrap()
                    .count(),
            );
        }
        1 => {
            black_box(
                query
                    .filter("title", Op::Eq, black_box(TITLES[n % TITLES.len()]))
                    .unwrap()
                    .collect(),
            );
        }
        2 => {
            black_box(
                query
                    .filter("title", Op::Like, black_box(PATTERNS[n % PATTERNS.len()]))
                    .unwrap()
                    .limit(10)
                    .collect(),
            );
        }
        3 => {
            black_box(
                query
                    .order_by("release_date", Direction::Desc)
                    .unwrap()
                    .limit(black_box(7 + n % 7))
                    .collect(),
            );
        }
        _ => unreachable!(),
    }
}

fn concurrent(index: &Index, workers: usize) {
    let docs = index.query().collect();
    assert_eq!(docs.len(), ROWS);
    let per_worker = 500_000;
    let start = Instant::now();
    thread::scope(|s| {
        for t in 0..workers {
            s.spawn(move || {
                for step in 0..per_worker {
                    let n = (step / 4) * 8191 + t * 137;
                    read_query(index.query(), (step + t) % 4, n);
                }
            });
        }
    });
    println!(
        "concurrent_read_qps={:.0}",
        (per_worker * workers) as f64 / start.elapsed().as_secs_f64()
    );

    let shared = SharedIndex::new(PATHS, workers).unwrap();
    for hit in &docs {
        shared.insert(hit.id, hit.json).unwrap();
    }
    let rounds = 3_000;
    let start = Instant::now();
    thread::scope(|s| {
        for t in 0..workers {
            let docs = &docs;
            let shared = &shared;
            s.spawn(move || {
                let key = format!("writer-{t}");
                for step in 0..rounds {
                    let pos = (step * 1877 + t * 23) % ROWS;
                    let a = docs[pos];
                    let b = docs[(pos + 1) % ROWS];
                    assert!(shared.insert(&key, a.json).unwrap());
                    let n = step * 8191 + t * 137;
                    read_query(shared.read().unwrap().query(), 0, n);
                    for j in 0..6 {
                        black_box(
                            shared
                                .get(docs[(pos + j * 173) % ROWS].id)
                                .unwrap()
                                .unwrap(),
                        );
                    }
                    assert!(!shared.insert(&key, b.json).unwrap());
                    read_query(shared.read().unwrap().query(), 1, n);
                    shared
                        .batch(&[Change::Put(a.id, b.json), Change::Put(b.id, a.json)])
                        .unwrap();
                    read_query(shared.read().unwrap().query(), 2, n);
                    for j in 6..12 {
                        black_box(
                            shared
                                .get(docs[(pos + j * 173) % ROWS].id)
                                .unwrap()
                                .unwrap(),
                        );
                    }
                    assert!(shared.remove(&key).unwrap());
                    read_query(shared.read().unwrap().query(), 3, n);
                }
            });
        }
    });
    println!(
        "concurrent_rw_ops={:.0}",
        (rounds * workers * 20) as f64 / start.elapsed().as_secs_f64()
    );
    let view = shared.read().unwrap();
    assert_eq!(view.len(), ROWS);
    for doc in &docs {
        assert!(view.get(doc.id).is_some());
    }
    assert_eq!(
        view.query()
            .filter("title", Op::Prefix, "")
            .unwrap()
            .count(),
        ROWS
    );
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args: Vec<_> = env::args().collect();
    let workers = args[2].parse::<usize>()?;
    let mode = args[3].as_str();
    if mode == "open" || mode == "verify-open" {
        let start = Instant::now();
        let index = Index::open_snapshot(&args[1], workers)?;
        if mode == "verify-open" {
            queries(&index, true);
            return Ok(());
        }
        println!("open_1x_ms={:.6}", start.elapsed().as_secs_f64() * 1000.);
        let size = fs::metadata(&args[1])?.len();
        println!("index_size_mb={:.6}", size as f64 / 1048576.);
        assert_eq!(index.len(), ROWS);
        queries(&index, false);
        return Ok(());
    }
    let mut input = fs::read_to_string(&args[1])?;
    if mode == "10x" {
        input = tenfold(&input);
    }
    let start = Instant::now();
    let index = Index::from_json(PATHS, "id", input, workers)?;
    let elapsed = start.elapsed().as_secs_f64() * 1000.;
    match mode {
        "10x" => {
            assert_eq!(index.len(), 10 * ROWS);
            assert_eq!(
                index.query().filter("title", Op::Like, "Jumanji*")?.count(),
                30
            );
            println!("build_10x_ms={elapsed:.6}");
        }
        "1x" => {
            assert_eq!(index.len(), ROWS);
            println!("build_1x_ms={elapsed:.6}");
            queries(&index, false);
        }
        "verify" => queries(&index, true),
        "save" => fs::write(&args[4], index.snapshot()?)?,
        "concurrent" => concurrent(&index, workers),
        _ => return Err("Expected 1x, 10x, save, open, concurrent, verify or verify-open".into()),
    }
    Ok(())
}
