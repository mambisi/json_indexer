//! Release benchmark suite for `json_indexer_v2`.
//!
//! Measures all 13 core leaderboard metrics plus Round-2 query verbs (`NE`, `IN`,
//! `NOT IN`, `ILIKE`, `CONTAINS`, `EXISTS`/`IS_MISSING`/`IS_NULL`, sparse
//! `ORDER BY`, keyset pagination `after(Cursor)`, multi-valued `ARRAY_CONTAINS` /
//! `ARRAY_CONTAINS_ALL`, and pushdown aggregations / `GROUP BY`) using pure
//! public APIs (`#![forbid(unsafe_code)]`, zero runtime dependencies; `serde_json`
//! is a dev-dependency used only as a parse-only baseline and ground-truth verifier).
//!
//! Run with:
//! ```bash
//! cargo run --release --example bench
//! /usr/bin/time -l ./target/release/examples/bench --1x-rss
//! ```

use std::hint::black_box;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Barrier};
use std::time::{Duration, Instant};

use json_indexer_v2::{ConcurrentIndex, Index, Op, Order};

const MOVIES_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/sample/movies.json");

/// Builds a valid JSON array `String` containing `copies` repetitions of the
/// objects inside `array_json` (`[ {...}, {...} ]`).
fn replicate_json_array(array_json: &str, copies: usize) -> String {
    let start = array_json
        .find('[')
        .expect("movies.json must start with '['")
        + 1;
    let end = array_json
        .rfind(']')
        .expect("movies.json must end with ']'");
    let inner = array_json[start..end].trim();

    let mut out = String::with_capacity(inner.len() * copies + copies + 2);
    out.push('[');
    for i in 0..copies {
        if i > 0 {
            out.push(',');
        }
        out.push_str(inner);
    }
    out.push(']');
    out
}

/// Measures median and average latency in microseconds over `iters` single calls.
fn bench_us<R>(warmup: usize, iters: usize, mut f: impl FnMut() -> R) -> (f64, f64, R) {
    for _ in 0..warmup {
        black_box(f());
    }
    let mut samples = Vec::with_capacity(iters);
    let mut last = None;
    for _ in 0..iters {
        let t0 = Instant::now();
        let res = black_box(f());
        samples.push(t0.elapsed());
        last = Some(res);
    }
    samples.sort_unstable();
    let median_us = samples[samples.len() / 2].as_secs_f64() * 1e6;
    let avg_us = samples.iter().map(Duration::as_secs_f64).sum::<f64>() / iters as f64 * 1e6;
    (median_us, avg_us, last.unwrap())
}

/// Measures sub-microsecond query latency by timing batches of `batch`
/// `black_box` calls per sample (eliminating 24 MHz / 41.67 ns clock-tick
/// quantization on Apple Silicon) across `samples` samples after warmup.
fn bench_query_us<R>(
    warmup: usize,
    samples: usize,
    batch: usize,
    mut f: impl FnMut() -> R,
) -> (f64, f64, R) {
    for _ in 0..warmup {
        black_box(f());
    }
    let mut times = Vec::with_capacity(samples);
    let mut last = None;
    for _ in 0..samples {
        let t0 = Instant::now();
        for _ in 0..batch {
            last = Some(black_box(f()));
        }
        times.push(t0.elapsed());
    }
    times.sort_unstable();
    let denom = batch as f64;
    let median_us = times[times.len() / 2].as_secs_f64() * 1e6 / denom;
    let avg_us =
        times.iter().map(Duration::as_secs_f64).sum::<f64>() / (samples as f64 * denom) * 1e6;
    (median_us, avg_us, last.unwrap())
}

fn mib(bytes: usize) -> f64 {
    bytes as f64 / (1024.0 * 1024.0)
}

/// Minimal 1x-only run for exact process peak RSS measurement of 1x build &
/// query without 10x data, `serde_json` DOM, or duplicate in-memory copies.
fn run_1x_rss_mode() {
    let raw_movies = std::fs::read_to_string(MOVIES_PATH).expect("failed to read movies.json");
    let t0 = Instant::now();
    let index = Index::builder()
        .fields(["id", "title", "release_date"])
        .from_json_owned(raw_movies)
        .expect("1x split build");
    let build_ms = t0.elapsed().as_secs_f64() * 1e3;

    let jumanji = index.like("title", "Jumanji*").str_docs();
    assert_eq!(jumanji.len(), 3);
    let exact = index.eq("title", "Jumanji").str_docs();
    assert_eq!(exact.len(), 1);
    let gt_count = index.gt("release_date", 1500000000).count();
    assert_eq!(gt_count, 2770);
    let compound = index
        .gt("release_date", 1500000000)
        .and("title", Op::Like, "J*")
        .str_docs();
    assert_eq!(compound.len(), 50);
    let top10 = index
        .order_by("release_date", Order::Desc)
        .limit(10)
        .str_docs();
    assert_eq!(top10.len(), 10);

    println!(
        "1x-rss-mode ok: docs={} build={build_ms:.2}ms split_mem={:.2}MiB",
        index.doc_count(),
        mib(index.memory_bytes())
    );
}

struct SuiteSummary {
    build_ms: f64,
    build_st_ms: Option<f64>,
    sstable_bytes: usize,
    open_ms: f64,
    like_jumanji_str_us: f64,
    eq_title_str_us: f64,
    gt_count_us: f64,
    gt_str_docs_us: f64,
    compound_and_str_us: f64,
    order_limit_str_us: f64,
    like_jumanji_vis_us: f64,
    eq_title_vis_us: f64,
    gt_count_id_us: f64,
    compound_and_vis_us: f64,
    order_limit_vis_us: f64,
}

fn run_suite(
    label: &str,
    json_str: &str,
    expected_jumanji: usize,
    measure_single_threaded: bool,
    temp_file: &PathBuf,
) -> (Index, SuiteSummary) {
    println!("=========================================================================");
    println!("{label} ({:.2} MiB raw JSON)", mib(json_str.len()));
    println!("=========================================================================");

    let t_serde = Instant::now();
    let parsed: Vec<serde_json::Value> =
        serde_json::from_str(json_str).expect("valid JSON array");
    let serde_elapsed = t_serde.elapsed();
    let doc_count_baseline = parsed.len();
    drop(parsed);

    let builder = Index::builder().fields(["id", "title", "release_date"]);
    let build_runs = if json_str.len() < 20 * 1024 * 1024 {
        5
    } else {
        3
    };
    let mut build_times = Vec::with_capacity(build_runs);
    let mut last_timings = None;
    let mut index = None;
    for _ in 0..build_runs {
        let owned_json = json_str.to_owned();
        let t0 = Instant::now();
        let (idx, timings) = builder
            .from_json_owned_profiled(black_box(owned_json))
            .expect("index build should succeed");
        build_times.push(t0.elapsed());
        last_timings = Some(timings);
        index = Some(idx);
    }
    build_times.sort_unstable();
    let build_median = build_times[build_times.len() / 2];
    let timings = last_timings.unwrap();
    let index = index.unwrap();

    assert_eq!(index.doc_count() as usize, doc_count_baseline);
    let json_mib = mib(json_str.len());

    println!("Documents          : {}", index.doc_count());
    println!(
        "serde_json parse   : {:>8.2} ms  ({:>7.1} MiB/s)  [parse-only baseline, no index]",
        serde_elapsed.as_secs_f64() * 1e3,
        json_mib / serde_elapsed.as_secs_f64()
    );
    println!(
        "v2 build (MT)      : {:>8.2} ms  ({:>7.1} MiB/s)  [{:.2}x faster than serde parse-only]",
        build_median.as_secs_f64() * 1e3,
        json_mib / build_median.as_secs_f64(),
        serde_elapsed.as_secs_f64() / build_median.as_secs_f64()
    );
    println!(
        "  stages (last)    : scan={:.2} ms | extract={:.2} ms | sort={:.2} ms | write={:.2} ms | validate={:.3} ms",
        timings.scan.as_secs_f64() * 1e3,
        timings.extract.as_secs_f64() * 1e3,
        timings.sort.as_secs_f64() * 1e3,
        timings.write.as_secs_f64() * 1e3,
        timings.validate.as_secs_f64() * 1e3,
    );

    let build_st_ms = if measure_single_threaded {
        let st_builder = Index::builder()
            .threads(1)
            .fields(["id", "title", "release_date"]);
        let mut st_times = Vec::with_capacity(3);
        let mut st_timings = None;
        for _ in 0..3 {
            let owned_json = json_str.to_owned();
            let t0 = Instant::now();
            let (st_idx, tm) = st_builder
                .from_json_owned_profiled(black_box(owned_json))
                .expect("1-thread build should succeed");
            st_times.push(t0.elapsed());
            assert_eq!(st_idx.doc_count(), index.doc_count());
            st_timings = Some(tm);
        }
        st_times.sort_unstable();
        let st_med = st_times[1];
        let stm = st_timings.unwrap();
        println!(
            "v2 build (1-thread): {:>8.2} ms  ({:>7.1} MiB/s)  [{:.2}x vs serde parse-only]",
            st_med.as_secs_f64() * 1e3,
            json_mib / st_med.as_secs_f64(),
            serde_elapsed.as_secs_f64() / st_med.as_secs_f64()
        );
        println!(
            "  stages (1T)      : fused_extract={:.2} ms | sort={:.2} ms | write={:.2} ms | validate={:.3} ms",
            stm.extract.as_secs_f64() * 1e3,
            stm.sort.as_secs_f64() * 1e3,
            stm.write.as_secs_f64() * 1e3,
            stm.validate.as_secs_f64() * 1e3,
        );
        Some(st_med.as_secs_f64() * 1e3)
    } else {
        None
    };

    index.save(temp_file).expect("save SSTable");
    let sstable_bytes = std::fs::metadata(temp_file).expect("stat SSTable").len() as usize;
    let sstable_mib = mib(sstable_bytes);
    let size_ratio = sstable_bytes as f64 / json_str.len() as f64;
    println!(
        "SSTable size       : {sstable_mib:>8.2} MiB ({sstable_bytes} bytes, {size_ratio:.2}x raw JSON)"
    );
    let (open_med_us, open_avg_us, opened) = bench_us(1, 5, || {
        Index::open(temp_file).expect("open SSTable")
    });
    assert_eq!(opened.doc_count(), index.doc_count());
    println!(
        "Index::open        : {:>8.2} ms  (median {:.2} ms, avg {:.2} ms — full checksum + UTF-8)",
        open_med_us / 1e3,
        open_med_us / 1e3,
        open_avg_us / 1e3
    );

    let title_id = opened.field_id("title").unwrap();
    let release_id = opened.field_id("release_date").unwrap();

    println!("-------------------------------------------------------------------------");
    println!(
        "{:<48} {:>10} {:>10} {:>8}",
        "Query", "Median µs", "Avg µs", "Matches"
    );
    println!("-------------------------------------------------------------------------");

    let samples = 201;
    let batch = 100;
    let warmup = 50;

    let (like_med, like_avg, docs) = bench_query_us(warmup, samples, batch, || {
        opened.like("title", "Jumanji*").str_docs()
    });
    assert_eq!(docs.len(), expected_jumanji);
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"like("title", "Jumanji*").str_docs()"#,
        like_med,
        like_avg,
        docs.len()
    );

    let (like_fast_med, like_fast_avg, hits) = bench_query_us(warmup, samples, batch, || {
        let mut n = 0usize;
        opened
            .find_by(title_id, Op::Like, "Jumanji*")
            .for_each_str(|doc| {
                black_box(doc);
                n += 1;
            });
        n
    });
    assert_eq!(hits, expected_jumanji);
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"find_by(title, Like, "Jumanji*").for_each_str()"#,
        like_fast_med,
        like_fast_avg,
        hits
    );

    let (eq_med, eq_avg, docs) = bench_query_us(warmup, samples, batch, || {
        opened.eq("title", "Jumanji").str_docs()
    });
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"eq("title", "Jumanji").str_docs()"#,
        eq_med,
        eq_avg,
        docs.len()
    );

    let (eq_fast_med, eq_fast_avg, eq_hits) = bench_query_us(warmup, samples, batch, || {
        let mut n = 0usize;
        opened
            .find_by(title_id, Op::Eq, "Jumanji")
            .for_each_str(|doc| {
                black_box(doc);
                n += 1;
            });
        n
    });
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"find_by(title, Eq, "Jumanji").for_each_str()"#,
        eq_fast_med,
        eq_fast_avg,
        eq_hits
    );

    let (gt_med, gt_avg, count) = bench_query_us(warmup, samples, batch, || {
        opened.gt("release_date", 1500000000).count()
    });
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"gt("release_date", 1500000000).count()"#,
        gt_med,
        gt_avg,
        count
    );

    let (gt_id_med, gt_id_avg, count_by) = bench_query_us(warmup, samples, batch, || {
        opened.find_by(release_id, Op::Gt, 1500000000).count()
    });
    assert_eq!(count_by, count);
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"find_by(release_date, Gt, 1500000000).count()"#,
        gt_id_med,
        gt_id_avg,
        count_by
    );

    let (gt_str_med, gt_str_avg, gt_docs) = bench_query_us(warmup, samples, 20, || {
        opened.gt("release_date", 1500000000).str_docs()
    });
    assert_eq!(gt_docs.len(), count);
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"gt("release_date", 1500000000).str_docs()"#,
        gt_str_med,
        gt_str_avg,
        gt_docs.len()
    );

    let (and_med, and_avg, and_docs) = bench_query_us(warmup, samples, batch, || {
        opened
            .gt("release_date", 1500000000)
            .and("title", Op::Like, "J*")
            .str_docs()
    });
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"gt(rel, 1.5e9).and(title, Like, "J*").str_docs()"#,
        and_med,
        and_avg,
        and_docs.len()
    );

    let (and_fast_med, and_fast_avg, and_hits) = bench_query_us(warmup, samples, batch, || {
        let mut n = 0usize;
        opened
            .find_by(release_id, Op::Gt, 1500000000)
            .and_by(title_id, Op::Like, "J*")
            .for_each_str(|doc| {
                black_box(doc);
                n += 1;
            });
        n
    });
    assert_eq!(and_hits, and_docs.len());
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"find_by(rel,Gt).and_by(title,Like).for_each_str"#,
        and_fast_med,
        and_fast_avg,
        and_hits
    );

    let (ord_med, ord_avg, docs) = bench_query_us(warmup, samples, batch, || {
        opened
            .order_by("release_date", Order::Desc)
            .limit(10)
            .str_docs()
    });
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"order_by("release_date", Desc).limit(10).str"#,
        ord_med,
        ord_avg,
        docs.len()
    );

    let (ord_fast_med, ord_fast_avg, hits) = bench_query_us(warmup, samples, batch, || {
        let mut n = 0usize;
        opened
            .order_by_id(release_id, Order::Desc)
            .limit(10)
            .for_each_str(|doc| {
                black_box(doc);
                n += 1;
            });
        n
    });
    println!(
        "{:<48} {:>10.3} {:>10.3} {:>8}",
        r#"order_by_id(rel, Desc).limit(10).for_each_str()"#,
        ord_fast_med,
        ord_fast_avg,
        hits
    );

    if expected_jumanji == 3 {
        println!("-------------------------------------------------------------------------");
        println!(r#"Ground truth check — like("title", "Jumanji*").order_by("release_date", Desc):"#);
        for doc in opened
            .like("title", "Jumanji*")
            .order_by("release_date", Order::Desc)
            .str_docs()
        {
            let v: serde_json::Value = serde_json::from_str(doc).unwrap();
            println!(
                "  id={:<6} release_date={:<10} title={}",
                v["id"].as_str().unwrap_or(""),
                v["release_date"],
                v["title"]
            );
        }
    }
    println!();

    let summary = SuiteSummary {
        build_ms: build_median.as_secs_f64() * 1e3,
        build_st_ms,
        sstable_bytes,
        open_ms: open_med_us / 1e3,
        like_jumanji_str_us: like_med,
        eq_title_str_us: eq_med,
        gt_count_us: gt_med,
        gt_str_docs_us: gt_str_med,
        compound_and_str_us: and_med,
        order_limit_str_us: ord_med,
        like_jumanji_vis_us: like_fast_med,
        eq_title_vis_us: eq_fast_med,
        gt_count_id_us: gt_id_med,
        compound_and_vis_us: and_fast_med,
        order_limit_vis_us: ord_fast_med,
    };
    (opened, summary)
}

/// Benchmarks all 7 Round-2 new query verbs on `movies.json` + a synthetic
/// 10,000-doc sparse multi-valued array dataset.
fn bench_round2_verbs(movies: &Index) {
    println!("=========================================================================");
    println!("Round-2 New Query Verbs (movies.json 1x + 10k sparse/array dataset)");
    println!("=========================================================================");

    let (ne_us, _, ne_cnt) = bench_query_us(20, 101, 50, || {
        movies.ne("release_date", 818985600).count()
    });
    let in_keys: Vec<i64> = (0..100).map(|i| 800_000_000 + i * 7_500_000).collect();
    let (in_us, _, in_cnt) = bench_query_us(20, 101, 20, || {
        movies.in_values("release_date", in_keys.iter().copied()).count()
    });
    let (ilike_us, _, ilike_hits) = bench_query_us(20, 101, 50, || {
        movies.ilike("title", "jumanji*").str_docs().len()
    });
    let (contains_us, _, contains_hits) = bench_query_us(10, 51, 5, || {
        movies.contains("title", "Jungle").str_docs().len()
    });
    let deep_cursor = movies
        .order_by("release_date", Order::Desc)
        .offset(10_000)
        .limit(1)
        .next_cursor()
        .expect("deep cursor");
    let (keyset_us, _, ks_hits) = bench_query_us(20, 101, 50, || {
        movies
            .order_by("release_date", Order::Desc)
            .after(deep_cursor.clone())
            .limit(10)
            .str_docs()
            .len()
    });
    let (stats_us, _, stats) = bench_query_us(10, 51, 10, || {
        movies.all().stats("release_date")
    });
    let (gb_us, _, top5) = bench_query_us(5, 25, 2, || {
        movies.all().group_by("release_date").top_k(5)
    });

    println!("  ne(release_date, 818985600).count()            : {ne_us:>8.3} µs ({ne_cnt} matches)");
    println!("  in_values(release_date, 100 keys).count()      : {in_us:>8.3} µs ({in_cnt} matches)");
    println!("  ilike(title, \"jumanji*\").str_docs()            : {ilike_us:>8.3} µs ({ilike_hits} matches)");
    println!("  contains(title, \"Jungle\").str_docs()           : {contains_us:>8.3} µs ({contains_hits} matches)");
    println!("  keyset after(rank 10,000).limit(10).str_docs() : {keyset_us:>8.3} µs ({ks_hits} matches)");
    println!("  all().stats(\"release_date\")                    : {stats_us:>8.3} µs (count={})", stats.count);
    println!("  all().group_by(\"release_date\").top_k(5)        : {gb_us:>8.3} µs (top={})", top5.len());

    // Synthetic 10,000-doc sparse (80% missing/null) + multi-valued array dataset.
    let mut synth = String::with_capacity(1_200_000);
    synth.push('[');
    let tags = ["rust", "db", "simd", "mvcc", "sstable", "json", "index", "query"];
    for i in 0..10_000usize {
        if i > 0 {
            synth.push(',');
        }
        let rank_field = if i.is_multiple_of(5) {
            format!(r#","rank":{}"#, (i * 37) % 10_000)
        } else if i.is_multiple_of(10) {
            r#","rank":null"#.to_string()
        } else {
            String::new()
        };
        let t0 = tags[i % tags.len()];
        let t1 = tags[(i * 3 + 1) % tags.len()];
        let t2 = tags[(i * 5 + 2) % tags.len()];
        synth.push_str(&format!(
            r#"{{"id":"{i}","tags":["{t0}","{t1}","{t2}"]{rank_field}}}"#
        ));
    }
    synth.push(']');
    let s_idx = Index::builder()
        .fields(["id", "tags", "rank"])
        .from_json_owned(synth)
        .expect("synthetic sparse/array build");

    let (sp_ord_us, _, sp_n) = bench_query_us(20, 101, 50, || {
        s_idx.order_by("rank", Order::Desc).limit(10).str_docs().len()
    });
    let (arr_one_us, _, arr_one_n) = bench_query_us(20, 101, 50, || {
        s_idx.array_contains("tags", "rust").count()
    });
    let (arr_all_us, _, arr_all_n) = bench_query_us(20, 101, 50, || {
        s_idx.array_contains_all("tags", ["rust", "mvcc"]).count()
    });
    let (miss_us, _, miss_n) = bench_query_us(20, 101, 20, || {
        s_idx.is_missing("rank").count()
    });

    println!("  sparse 10k order_by(rank, Desc).limit(10)      : {sp_ord_us:>8.3} µs ({sp_n} matches)");
    println!("  array_contains(tags, \"rust\").count()           : {arr_one_us:>8.3} µs ({arr_one_n} matches)");
    println!("  array_contains_all(tags, [rust, mvcc]).count() : {arr_all_us:>8.3} µs ({arr_all_n} matches)");
    println!("  is_missing(rank).count() [80% sparse]          : {miss_us:>8.3} µs ({miss_n} matches)");
    println!();
}

/// Benchmarks Round-3 features: composite multi-column pushdown, covering-index
/// projections vs raw-JSON extraction, Okapi BM25 full-text search, and 3-wave
/// 90% delete-compact churn recovery on `ConcurrentIndex`.
fn bench_round3_features(movies: &Index, raw_movies: &str) {
    println!("=========================================================================");
    println!("Round-3 Features (Composite Pushdown, Covering Select, BM25 FTS, Churn)");
    println!("=========================================================================");

    // 1. Composite multi-column EQ + range + ORDER BY pushdown (10k synthetic telemetry rows).
    let mut comp_json = String::with_capacity(900_000);
    comp_json.push('[');
    let regions = ["us", "eu", "ap", "sa"];
    for i in 0..10_000usize {
        if i > 0 {
            comp_json.push(',');
        }
        let r = regions[i & 3];
        let lat = ((i * 73) % 200) as i64;
        comp_json.push_str(&format!(r#"{{"id":"{i}","region":"{r}","latency":{lat}}}"#));
    }
    comp_json.push(']');
    let comp_idx = Index::builder()
        .fields(["id", "region", "latency"])
        .composite_index("region_latency", ["region", "latency"])
        .from_json_owned(comp_json)
        .expect("composite build");
    let (comp_push_us, _, comp_hits) = bench_query_us(20, 101, 50, || {
        comp_idx
            .eq("region", "us")
            .and("latency", Op::Lt, 50)
            .order_by("latency", Order::Asc)
            .limit(10)
            .str_docs()
            .len()
    });

    // 2. Covering-index projection vs selective raw-JSON extraction on movies.json.
    let (cover_us, _, cover_n) = bench_query_us(10, 51, 10, || {
        movies
            .gt("release_date", 1_500_000_000)
            .limit(50)
            .select(&["title", "release_date"])
            .unwrap()
            .len()
    });
    let (extract_us, _, extract_n) = bench_query_us(10, 51, 10, || {
        movies
            .gt("release_date", 1_500_000_000)
            .limit(50)
            .select(&["overview"])
            .unwrap()
            .len()
    });

    // 3. Full-text search + Okapi BM25 on movies.json `overview`.
    let ft_idx = Index::builder()
        .fields(["id", "title"])
        .fulltext_field("overview")
        .from_json(raw_movies)
        .expect("fulltext movies build");
    let (ft_all_us, _, ft_all_n) = bench_query_us(10, 51, 10, || {
        ft_idx.match_all("overview", "jungle adventure").unwrap().count()
    });
    let (ft_phrase_us, _, ft_phrase_n) = bench_query_us(10, 51, 10, || {
        ft_idx.match_phrase("overview", "high school").unwrap().count()
    });
    let (ft_bm25_us, _, ft_bm25_n) = bench_query_us(10, 51, 10, || {
        ft_idx.search_bm25("overview", "jungle adventure", 10).unwrap().len()
    });

    // 4. 3-wave 90% delete-compact churn test on ConcurrentIndex.
    let churn = ConcurrentIndex::builder()
        .fields(["id", "region", "latency"])
        .build()
        .expect("churn index");
    let mut live_ids: Vec<u64> = Vec::with_capacity(4_000);
    let mut last_compact_ms = 0.0;
    for wave in 0..3usize {
        for i in 0..2_000usize {
            let doc = format!(
                r#"{{"id":"w{wave}_{i}","region":"{}","latency":{}}}"#,
                regions[i & 3],
                (i * 19) % 500
            );
            live_ids.push(churn.insert_str(&doc).unwrap());
        }
        // Delete 90% of accumulated live docs each wave.
        let keep = live_ids.len() / 10;
        for id in live_ids.drain(..live_ids.len().saturating_sub(keep)) {
            churn.delete(id);
        }
        let t0 = Instant::now();
        churn.compact().expect("wave compact");
        last_compact_ms = t0.elapsed().as_secs_f64() * 1e3;
    }
    let (post_churn_us, _, churn_hits) = bench_query_us(10, 51, 20, || {
        churn.eq("region", "us").count()
    });

    println!("  composite eq+lt+order_by.limit(10) [10k]       : {comp_push_us:>8.3} µs ({comp_hits} matches)");
    println!("  covering select([title, release_date]) [50]    : {cover_us:>8.3} µs ({cover_n} rows, zero JSON parse)");
    println!("  selective extract([overview]) [50]             : {extract_us:>8.3} µs ({extract_n} rows)");
    println!("  fulltext match_all(overview, \"jungle adv\")     : {ft_all_us:>8.3} µs ({ft_all_n} matches)");
    println!("  fulltext match_phrase(overview, \"high school\") : {ft_phrase_us:>8.3} µs ({ft_phrase_n} matches)");
    println!("  fulltext search_bm25(overview, top 10)         : {ft_bm25_us:>8.3} µs ({ft_bm25_n} hits)");
    println!(
        "  3-wave 90% delete+compact recovery             : compact={last_compact_ms:.2} ms | eq={post_churn_us:.3} µs ({} live, {churn_hits} us)",
        churn.doc_count()
    );
    println!();
}

/// Benchmarks multi-threaded concurrent read scaling on an immutable `Arc<Index>`.
fn bench_concurrent_reads(index: &Arc<Index>) -> f64 {
    println!("=========================================================================");
    println!("Concurrent Read Scaling (immutable Index, zero locks, 250 ms/run)");
    println!("=========================================================================");
    let title_id = index.field_id("title").unwrap();
    let release_id = index.field_id("release_date").unwrap();

    let mut best_qps = 0.0f64;
    let duration = Duration::from_millis(250);

    for &threads in &[1usize, 2, 4, 8] {
        let start_barrier = Barrier::new(threads + 1);
        let end_barrier = Barrier::new(threads + 1);
        let stop = AtomicBool::new(false);
        let total_queries = AtomicU64::new(0);

        let elapsed = std::thread::scope(|scope| {
            for tid in 0..threads {
                let idx = Arc::clone(index);
                let sb = &start_barrier;
                let eb = &end_barrier;
                let stop_ref = &stop;
                let total_ref = &total_queries;
                scope.spawn(move || {
                    sb.wait();
                    let mut local = 0u64;
                    let mut step = tid as u64;
                    while !stop_ref.load(AtomicOrdering::Relaxed) {
                        for _ in 0..256 {
                            match step & 3 {
                                0 => {
                                    let mut n = 0usize;
                                    idx.find_by(title_id, Op::Like, "Jumanji*")
                                        .for_each_str(|doc| {
                                            black_box(doc);
                                            n += 1;
                                        });
                                    black_box(n);
                                }
                                1 => {
                                    let mut n = 0usize;
                                    idx.find_by(title_id, Op::Eq, "Jumanji")
                                        .for_each_str(|doc| {
                                            black_box(doc);
                                            n += 1;
                                        });
                                    black_box(n);
                                }
                                2 => {
                                    black_box(
                                        idx.find_by(release_id, Op::Gt, 1500000000).count(),
                                    );
                                }
                                _ => {
                                    let mut n = 0usize;
                                    idx.order_by_id(release_id, Order::Desc)
                                        .limit(10)
                                        .for_each_str(|doc| {
                                            black_box(doc);
                                            n += 1;
                                        });
                                    black_box(n);
                                }
                            }
                            step += 1;
                            local += 1;
                        }
                    }
                    total_ref.fetch_add(local, AtomicOrdering::Relaxed);
                    eb.wait();
                });
            }

            start_barrier.wait();
            let t0 = Instant::now();
            std::thread::sleep(duration);
            stop.store(true, AtomicOrdering::Relaxed);
            end_barrier.wait();
            t0.elapsed()
        });

        let queries = total_queries.load(AtomicOrdering::Relaxed);
        let qps = queries as f64 / elapsed.as_secs_f64();
        if threads == 8 {
            best_qps = qps;
        }
        println!(
            "  {threads} reader thread(s): {:>12.0} QPS  ({:>6.2} M QPS, {queries} queries)",
            qps,
            qps / 1e6
        );
    }
    println!();
    best_qps
}

/// Benchmarks multi-threaded concurrent READ + WRITE throughput on 16-way
/// write-striped LSM `ConcurrentIndex` (8 threads, exact 20-call 80%R/20%W cycle,
/// rotating query keys, common start/end barriers, exact 1 API call = 1 op).
fn bench_concurrent_rw(base_index: Index) -> f64 {
    println!("=========================================================================");
    println!("Concurrent Read + Write (16-Way Write-Striped LSM ConcurrentIndex)");
    println!("=========================================================================");

    let base_docs = base_index.doc_count();
    let sample_docs: Vec<String> = (0..base_docs)
        .filter_map(|id| base_index.doc_str(id).map(str::to_owned))
        .collect();
    let idx = Arc::new(ConcurrentIndex::from_index(base_index));

    let threads = 8usize;
    let start_barrier = Barrier::new(threads + 1);
    let end_barrier = Barrier::new(threads + 1);
    let stop = AtomicBool::new(false);
    let total_reads = AtomicU64::new(0);
    let total_write_calls = AtomicU64::new(0);
    let total_docs_mutated = AtomicU64::new(0);
    let title_prefixes = ["Jumanji*", "Star*", "The *", "Captain*"];
    let exact_titles = ["Jumanji", "Shazam!", "Captain Marvel", "Avatar"];

    let elapsed = std::thread::scope(|scope| {
        for tid in 0..threads {
            let idx_ref = Arc::clone(&idx);
            let sb = &start_barrier;
            let eb = &end_barrier;
            let stop_ref = &stop;
            let reads_ref = &total_reads;
            let writes_ref = &total_write_calls;
            let docs_mut_ref = &total_docs_mutated;
            let docs_ref = &sample_docs;
            scope.spawn(move || {
                let mut owned_ids: Vec<u64> = Vec::with_capacity(64);
                let mut state: u64 = (tid as u64 + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                let mut reads = 0u64;
                let mut write_calls = 0u64;
                let mut docs_mutated = 0u64;

                sb.wait();
                while !stop_ref.load(AtomicOrdering::Relaxed) {
                    for step in 0..20u32 {
                        state ^= state << 13;
                        state ^= state >> 7;
                        state ^= state << 17;

                        if step < 12 {
                            let target = state % (base_docs as u64);
                            let len = idx_ref.with_doc_raw(target, |raw| raw.len());
                            assert!(len.is_some(), "base doc {target} must remain visible");
                            black_box(len);
                            reads += 1;
                        } else if step < 16 {
                            let snap = idx_ref.snapshot();
                            let k = (state as usize) & 3;
                            match step & 1 {
                                0 => {
                                    let mut n = 0usize;
                                    snap.eq("title", exact_titles[k]).for_each_str(|doc| {
                                        black_box(doc);
                                        n += 1;
                                    });
                                    black_box(n);
                                }
                                _ => {
                                    let mut n = 0usize;
                                    snap.like("title", title_prefixes[k]).for_each_str(|doc| {
                                        black_box(doc);
                                        n += 1;
                                    });
                                    black_box(n);
                                }
                            }
                            reads += 1;
                        } else if step == 16 {
                            let raw = docs_ref[(state as usize) % docs_ref.len()].as_bytes();
                            let id = idx_ref
                                .insert_raw(raw)
                                .expect("bench insert_raw must succeed");
                            owned_ids.push(id);
                            write_calls += 1;
                            docs_mutated += 1;
                        } else if step == 17 {
                            let raw = docs_ref[(state as usize) % docs_ref.len()].as_bytes();
                            if let Some(old_id) = owned_ids.pop() {
                                let new_id = idx_ref
                                    .update_raw(old_id, raw)
                                    .expect("bench update_raw must succeed");
                                owned_ids.push(new_id);
                            } else {
                                let id = idx_ref
                                    .insert_raw(raw)
                                    .expect("bench insert_raw must succeed");
                                owned_ids.push(id);
                            }
                            write_calls += 1;
                            docs_mutated += 1;
                        } else if step == 18 {
                            if let Some(old_id) = owned_ids.pop() {
                                assert!(idx_ref.delete(old_id), "owned doc delete must succeed");
                            } else {
                                let raw = docs_ref[(state as usize) % docs_ref.len()].as_bytes();
                                let id = idx_ref
                                    .insert_raw(raw)
                                    .expect("bench insert_raw must succeed");
                                owned_ids.push(id);
                            }
                            write_calls += 1;
                            docs_mutated += 1;
                        } else {
                            let r1 = docs_ref[(state as usize) % docs_ref.len()].as_bytes();
                            let r2 = docs_ref[((state as usize) + 1) % docs_ref.len()].as_bytes();
                            let ids = idx_ref
                                .insert_batch_raw(&[r1, r2])
                                .expect("bench insert_batch_raw must succeed");
                            if owned_ids.len() < 64 {
                                owned_ids.extend(ids);
                            }
                            write_calls += 1;
                            docs_mutated += 2;
                        }
                    }
                }
                reads_ref.fetch_add(reads, AtomicOrdering::Relaxed);
                writes_ref.fetch_add(write_calls, AtomicOrdering::Relaxed);
                docs_mut_ref.fetch_add(docs_mutated, AtomicOrdering::Relaxed);
                eb.wait();
            });
        }

        start_barrier.wait();
        let t0 = Instant::now();
        std::thread::sleep(Duration::from_millis(250));
        stop.store(true, AtomicOrdering::Relaxed);
        end_barrier.wait();
        t0.elapsed()
    });

    let reads = total_reads.load(AtomicOrdering::Relaxed);
    let write_calls = total_write_calls.load(AtomicOrdering::Relaxed);
    let docs_mutated = total_docs_mutated.load(AtomicOrdering::Relaxed);
    let ops_per_sec = (reads + write_calls) as f64 / elapsed.as_secs_f64();

    let t_flush = Instant::now();
    idx.flush().expect("LSM flush");
    let flush_ms = t_flush.elapsed().as_secs_f64() * 1e3;

    let t_compact = Instant::now();
    idx.compact().expect("LSM compact");
    let compact_ms = t_compact.elapsed().as_secs_f64() * 1e3;

    println!(
        "  8 threads (80% R / 20% W): {:>12.0} ops/s  ({:.2} M call-ops/s; {reads} reads + {write_calls} write calls [{docs_mutated} docs mutated] in {:.0} ms)",
        ops_per_sec,
        ops_per_sec / 1e6,
        elapsed.as_secs_f64() * 1e3
    );
    println!(
        "  LSM flush / compact      : flush={flush_ms:.2} ms | compact={compact_ms:.2} ms ({} live docs)",
        idx.doc_count()
    );
    println!();
    ops_per_sec
}

fn main() {
    if std::env::args().any(|a| a == "--1x-rss") {
        run_1x_rss_mode();
        return;
    }

    let raw_movies = std::fs::read_to_string(MOVIES_PATH).unwrap_or_else(|e| {
        panic!("failed to read {MOVIES_PATH}: {e}");
    });

    let pid = std::process::id();
    let tmp_1x = std::env::temp_dir().join(format!("json_indexer_v2_movies_1x_{pid}.jidx"));
    let tmp_10x = std::env::temp_dir().join(format!("json_indexer_v2_movies_10x_{pid}.jidx"));

    let (idx_1x, sum_1x) = run_suite("Dataset 1: movies.json (1x)", &raw_movies, 3, true, &tmp_1x);
    bench_round2_verbs(&idx_1x);
    bench_round3_features(&idx_1x, &raw_movies);
    let idx_1x = Arc::new(idx_1x);
    let concurrent_read_qps = bench_concurrent_reads(&idx_1x);
    let base_for_rw = Arc::try_unwrap(idx_1x).expect("single Arc owner");
    let concurrent_rw_ops = bench_concurrent_rw(base_for_rw);

    let movies_10x = replicate_json_array(&raw_movies, 10);
    let (_idx_10x, sum_10x) =
        run_suite("Dataset 2: movies.json (10x scaled)", &movies_10x, 30, false, &tmp_10x);

    let _ = std::fs::remove_file(&tmp_1x);
    let _ = std::fs::remove_file(&tmp_10x);

    println!("=========================================================================");
    println!("Leaderboard Metrics Summary (run `--1x-rss` under `/usr/bin/time -l` for peak_rss_mb)");
    println!("=========================================================================");
    println!("  build_1x_ms            : {:.3}", sum_1x.build_ms);
    println!("  build_10x_ms           : {:.3}", sum_10x.build_ms);
    println!(
        "  build_1x_st_ms         : {:.3}",
        sum_1x.build_st_ms.unwrap_or(0.0)
    );
    println!(
        "  index_size_mb          : {:.3} MiB ({:.3} MB, {} bytes)",
        mib(sum_1x.sstable_bytes),
        sum_1x.sstable_bytes as f64 / 1_000_000.0,
        sum_1x.sstable_bytes
    );
    println!("  open_1x_ms             : {:.3}", sum_1x.open_ms);
    println!("  --- Standard User API (field-name lookup + str_docs()/count()) ---");
    println!("  like_jumanji_us (std)  : {:.3}", sum_1x.like_jumanji_str_us);
    println!("  eq_title_us     (std)  : {:.3}", sum_1x.eq_title_str_us);
    println!("  gt_count_us     (std)  : {:.3}", sum_1x.gt_count_us);
    println!("  gt_str_docs_2770_us    : {:.3}", sum_1x.gt_str_docs_us);
    println!("  compound_and_us (std)  : {:.3}", sum_1x.compound_and_str_us);
    println!("  order_limit_us  (std)  : {:.3}", sum_1x.order_limit_str_us);
    println!("  --- Pre-Resolved FieldId Zero-Alloc Visitor API (for_each_str/count) ---");
    println!("  like_jumanji_us (vis)  : {:.3}", sum_1x.like_jumanji_vis_us);
    println!("  eq_title_us     (vis)  : {:.3}", sum_1x.eq_title_vis_us);
    println!("  gt_count_us     (vis)  : {:.3}", sum_1x.gt_count_id_us);
    println!("  compound_and_us (vis)  : {:.3}", sum_1x.compound_and_vis_us);
    println!("  order_limit_us  (vis)  : {:.3}", sum_1x.order_limit_vis_us);
    println!("  --- Concurrency ---");
    println!("  concurrent_read_qps    : {concurrent_read_qps:.0}");
    println!("  concurrent_rw_ops      : {concurrent_rw_ops:.0} (exact 1 call = 1 op)");
}
