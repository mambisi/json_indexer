//! Reproducible stress case for sparse sort keys, skewed text and nested separators.
#![forbid(unsafe_code)]
use json_index_codex::{Direction, Index, Op};
use std::fmt::Write;
use std::hint::black_box;
use std::time::Instant;

const N: usize = 24_000;
const PREFIX: &str = "product/catalog/region/sku/";
const PATHS: [&str; 3] = ["meta.name", "score", "group"];

fn data(nested: bool) -> String {
    let mut json = String::with_capacity(16 << 20);
    let pad = "abcdefgh".repeat(56);
    let list = if nested {
        r#"[{"x":1},{"x":2},{"x":3}]"#
    } else {
        "[1,2,3]"
    };
    json.push('[');
    for i in 0..N {
        if i != 0 {
            json.push(',');
        }
        let k = (i * 7919) % N;
        let base = match k % 25 {
            0 | 1 => "before/",
            2 => "z-last/",
            _ => PREFIX,
        };
        write!(json, r#"{{"id":"{k:05}","meta":{{"name":"{base}{k:05}\u2603"}},"group":{},"pad":"{pad}","list":{list}"#, k % 140).unwrap();
        match k % 100 {
            0 | 1 => (),
            2..=4 => json.push_str(r#","score":null"#),
            _ => write!(json, r#","score":{k}"#).unwrap(),
        }
        json.push('}');
    }
    json.push(']');
    json.shrink_to_fit();
    json
}

fn elapsed<T>(n: usize, mut run: impl FnMut(usize) -> T) -> f64 {
    let now = Instant::now();
    for i in 0..n {
        black_box(run(black_box(i)));
    }
    now.elapsed().as_secs_f64() * 1e6 / n as f64
}

fn main() {
    for nested in [false, true] {
        let json = data(nested);
        print!("nested={nested} bytes={}", json.len());
        let build = |workers: usize| {
            let data = json.clone();
            let start = Instant::now();
            let db = Index::from_json(PATHS, "id", data, workers).unwrap();
            let ms = start.elapsed().as_secs_f64() * 1e3;
            assert_eq!(db.len(), N);
            print!(" build{workers}_ms={ms:.4}");
            db
        };
        drop(build(1));
        let db = build(8);
        let names: Vec<_> = (0..N)
            .filter(|k| k % 25 >= 3)
            .map(|k| format!("{PREFIX}{k:05}☃"))
            .collect();
        let patterns: Vec<_> = (0..N / 100).map(|k| format!("{PREFIX}{k:03}*")).collect();
        for (op, set, expected) in [(Op::Eq, &names, 1), (Op::Like, &patterns, 88)] {
            let run = |i: usize| {
                db.query()
                    .filter("meta.name", op, set[i % set.len()].as_str())
                    .unwrap()
                    .count()
            };
            for i in 0..set.len() {
                assert_eq!(run(i), expected);
            }
            print!(" {op:?}_us={:.4}", elapsed(30_000, run));
        }
        for dir in [Direction::Desc, Direction::Asc] {
            let run = |_: usize| {
                db.query()
                    .order_by("score", black_box(dir))
                    .unwrap()
                    .limit(10)
                    .collect()
            };
            for (i, hit) in run(0).iter().enumerate() {
                let k = hit.id.parse::<usize>().unwrap();
                if dir == Direction::Desc {
                    assert_eq!(k, N - 1 - i);
                } else {
                    assert!(k % 100 < 2);
                }
            }
            print!(" {dir:?}_us={:.4}", elapsed(500, run));
        }
        println!();
    }
}
