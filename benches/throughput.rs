use json_index_codex::{Index, Op, SharedIndex};
use std::hint::black_box;
use std::thread;
use std::time::Instant;

fn measure(label: &str, count: usize, f: impl FnOnce()) {
    let start = Instant::now();
    f();
    let seconds = start.elapsed().as_secs_f64();
    println!(
        "{label:42} {:9.2} ms  {:12.0} ops/s",
        seconds * 1000.,
        count as f64 / seconds
    );
}

fn parallel(n: usize, count: usize, f: impl Fn(usize) + Sync) {
    thread::scope(|s| {
        let f = &f;
        for worker in 0..n {
            s.spawn(move || {
                for i in (worker..count).step_by(n) {
                    f(i);
                }
            });
        }
    })
}

fn main() {
    const N: usize = 100_000;
    const PATHS: [&str; 2] = ["score", "meta.group"];
    // Build the input outside the measured sections. Mix high and low cardinality.
    let docs: Vec<_> = (0..N)
        .map(|i| {
            let score = (i as u64 * 43853) as usize % N;
            let group = i % 64;
            (
                i.to_string(),
                format!(r#"{{"score":{score},"meta":{{"group":"g{group}"}}}}"#),
            )
        })
        .collect();
    let mut local = Index::new(PATHS).unwrap();
    measure("local incremental inserts", N, || {
        for (id, json) in &docs {
            assert!(local.insert(id, json).unwrap());
        }
    });
    let count = N * 5;
    for workers in [1, 4] {
        measure(
            &format!("{workers} immutable readers, varying bounds"),
            count,
            || {
                parallel(workers, count, |i| {
                    let bound = i as u64 * 43853 % N as u64;
                    let found = local
                        .query()
                        .filter("score", Op::Ge, black_box(bound))
                        .unwrap()
                        .count();
                    assert_eq!(found, N - bound as usize);
                });
            },
        );
    }
    drop(local);
    for workers in [1, 4] {
        let shared = SharedIndex::new(PATHS, 16).unwrap();
        measure(&format!("{workers} shared writers, 16 shards"), N, || {
            parallel(workers, N, |i| {
                let (id, json) = &docs[i];
                assert!(shared.insert(id, json).unwrap());
            });
        });
        assert_eq!(shared.read().unwrap().len(), N);
        measure(
            &format!("{workers} shared threads, 90% gets 10% updates"),
            count,
            || {
                parallel(workers, count, |i| {
                    let (id, _) = &docs[(i as u64 * 43853) as usize % N];
                    if (i + i / N).is_multiple_of(10) {
                        assert!(!shared.insert(id, &docs[i % N].1).unwrap());
                    } else {
                        assert!(black_box(shared.get(id).unwrap()).is_some());
                    }
                });
            },
        );
        assert_eq!(
            shared
                .read()
                .unwrap()
                .query()
                .filter("score", Op::Ge, 0)
                .unwrap()
                .count(),
            N
        );
    }
}
