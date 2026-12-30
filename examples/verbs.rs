//! Synthetic workloads for mixed types, sparse keys, deep pages and text.
#![forbid(unsafe_code)]
use json_index_codex::{Direction::*, Index, Op, Result};
use std::fmt::Write;
use std::hint::black_box;
use std::time::Instant;

const N: usize = 24_000;
const PATHS: [&str; 6] = [
    "profile.name",
    "profile.region",
    "cost",
    "rating",
    "labels",
    "code",
];

fn data() -> String {
    let mut s = String::with_capacity(N * 240);
    s.push('[');
    for i in 0..N {
        if i > 0 {
            s.push(',');
        }
        let k = i * 7919 % N;
        let token = if k.is_multiple_of(127) {
            r#"\u00c9CLAir"#
        } else {
            "regular"
        };
        write!(s,r#"{{"id":"{k:05}","profile":{{"name":"marketplace/catalogue/inventory/shared/department/{k:05}-{token} ☃","region":"R{}"}},"cost":{},"labels":["L{}","T{}","L{}"],"code":{k}"#,k%24,k%301,k%37,k%131,k%37).unwrap();
        if k.is_multiple_of(11) {
            write!(s, r#","rating":{}"#, k % 5).unwrap();
        } else if k % 11 == 1 {
            s.push_str(r#","rating":null"#);
        }
        s.push('}');
    }
    s.push(']');
    s
}

fn time<T>(name: &str, n: usize, mut run: impl FnMut() -> T) {
    black_box(run());
    let start = Instant::now();
    for _ in 0..n {
        black_box(run());
    }
    print!(
        " {name}_us={:.4}",
        start.elapsed().as_secs_f64() * 1e6 / n as f64
    );
}

fn main() -> Result<()> {
    let json = data();
    let bytes = json.len();
    let start = Instant::now();
    let index = Index::from_json(PATHS, "id", json, 8)?;
    print!(
        "rows={} bytes={bytes} build_ms={:.4}",
        index.len(),
        start.elapsed().as_secs_f64() * 1e3
    );
    assert_eq!(index.len(), N);
    let count = (0..N).filter(|k| k.is_multiple_of(127)).count();
    let contains = || {
        index
            .query()
            .contains("profile.name", black_box("ÉCLA"))
            .unwrap()
            .count()
    };
    let ilike = || {
        index
            .query()
            .ilike("profile.name", black_box("*éclair*"))
            .unwrap()
            .count()
    };
    let first = Instant::now();
    assert_eq!(contains(), count);
    print!(" text_cold_ms={:.4}", first.elapsed().as_secs_f64() * 1e3);
    assert_eq!(ilike(), count);
    time("contains", 200, contains);
    time("ilike", 200, ilike);
    for size in [10, 100, 1000] {
        let keys = (0..size).map(|k| (k * 71) % N).collect::<Vec<_>>();
        let count = || {
            index
                .query()
                .is_in("code", black_box(&keys))
                .unwrap()
                .count()
        };
        assert_eq!(count(), size);
        time(&format!("in{size}"), 400, count);
    }
    let ne = || index.query().ne("rating", black_box(2)).unwrap().count();
    assert_eq!(
        ne(),
        (0..N)
            .filter(|k| k % 11 == 1 || (k.is_multiple_of(11) && k % 5 != 2))
            .count()
    );
    time("ne", 4000, ne);
    let missing = || {
        index
            .query()
            .is_missing("rating")
            .unwrap()
            .order_by("rating", Asc)
            .unwrap()
            .limit(10)
            .collect()
    };
    let first = Instant::now();
    assert_eq!(missing()[0].id, "00002");
    print!(" sparse_cold_ms={:.4}", first.elapsed().as_secs_f64() * 1e3);
    time("sparse", 3000, missing);
    let q = || index.query().order_by("rating", Desc).unwrap();
    let cursor = q().cursor_for("22009")?;
    let at = q().collect().iter().position(|h| h.id == "22009").unwrap() + 1;
    let deep = || q().after(black_box(&cursor)).unwrap().limit(12).collect();
    assert_eq!(deep(), q().offset(at).limit(12).collect());
    time("keyset", 3000, deep);
    let all = || {
        index
            .query()
            .array_contains_all("labels", black_box(["L2", "T5"]))
            .unwrap()
            .count()
    };
    assert_eq!(
        all(),
        (0..N).filter(|k| k % 37 == 2 && k % 131 == 5).count()
    );
    time("array_all", 400, all);
    let grouped = || {
        index
            .query()
            .filter("cost", Op::Ge, black_box(225))
            .unwrap()
            .group_by("profile.region")
            .unwrap()
            .sum("cost")
            .unwrap()
    };
    assert_eq!(
        grouped().iter().map(|g| g.count).sum::<usize>(),
        (0..N).filter(|k| k % 301 >= 225).count()
    );
    time("group", 80, grouped);
    println!();
    Ok(())
}
