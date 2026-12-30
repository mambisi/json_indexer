# `json_indexer_v2`

**JSON indexer challenge · Round 3**

This is the final Gemini Neon (Antigravity) entry. Compare it with the [Codex entry](https://github.com/mambisi/json_indexer/tree/challenge-codex) or the [original Rust project](https://github.com/mambisi/json_indexer/tree/master).

Run `cargo test --locked` from the repository root. The [movie sample](sample/movies.json) contains 19,653 records.

A zero-dependency, `#![deny(unsafe_code)]`, zero-copy flat-SSTable JSON indexing and query engine written in pure Rust (`std` only, zero `std::collections`).

## Highlights

- **Zero runtime dependencies & zero `std::collections`**: Pure Rust `std` (`[dependencies]` is empty; `serde_json` is a dev-dependency used only in benchmark baselines) with custom open-addressing `FlatMap`/`FlatSet` and binary heaps in `src/ds/`.
- **Strict safety (`#![deny(unsafe_code)]`) with 2 audited fixed-array NEON SIMD blocks**: Unsafe code is denied crate-wide except for two isolated, unconditionally sound `#[cfg(all(target_arch = "aarch64", target_endian = "little"))]` fixed-array NEON SIMD functions (`&[u8; 64]` structural classifier in `src/scanner/swar.rs` and `&[u8; 16]` string scanner in `src/extract/parse.rs`), both with safe 64-bit SWAR fallbacks on all other targets and exhaustive parity tests.
- **Strict RFC 8259 & UTF-8 compliance**: Validates every object, array, string escape, UTF-16 surrogate pair, number grammar, and UTF-8 sequence during bulk ingest and live mutations (last-key-wins duplicate key semantics).
- **Zero-copy `JIDX0004` flat SSTable format**:
  - Pre-validated UTF-8 `raw_docs: String` stored alongside 8-byte aligned Struct-of-Arrays (SoA) column tables with `prefix8` inline string prefixes, `RawRef` zero-copy long strings, dense $O(1)$ inverse rank arrays, optional 3-state presence bitmaps (`null` vs `missing` vs `present`), and multi-valued array columns.
  - 64-bit parallel block-chunked full-file integrity checksum verified on `Index::open` / `Index::from_bytes`.
- **Linearizable MVCC Concurrency (`ConcurrentIndex`)**:
  - 16-way write-striped lock-free-read MemTables backed by a paged arena SkipList, wait-free `BirthSeq` / `DeleteSeq` visibility tables, and `version_epoch` seqlock snapshots.
  - Deadlock-free `with_doc_raw` / `with_doc_str` callbacks and atomic all-or-nothing batch inserts.
- **Composite Multi-Column Indexes & Named `IndexCatalog`**:
  - Composite `(c0, c1, ...)` SSTable and live MemTable indexes with automatic prefix reuse (`eq(c0)`), single-range pushdown (`eq(c0) AND c1 <op> v`), and `ORDER BY c1` pushdown reported in `EXPLAIN`.
  - Named multi-index `IndexCatalog` managing static `Index` and live `ConcurrentIndex` instances with directory persistence (`save_dir` / `open_dir`).
- **Covering-Index & Hybrid Projections (`select` / `project`)**:
  - Zero-JSON-parse covering-index fast path reading directly from SoA columns (`value_for_doc`) when all requested fields are indexed scalars, plus selective `PathTrie` extraction for uncovered fields and `explain_projection()`.
- **Full-Text Search & Okapi BM25 Ranking**:
  - Tokenized positional inverted index (`match_all`, `match_any`, `match_phrase`) and Okapi BM25 relevance ranking (`search_bm25`) across both static `JIDX0005` SSTables and live mutating `ConcurrentIndex` segments.
- **Symmetric Full Query Engine (`Index` & `ConcurrentIndex` / `Snapshot`)**:
  - Core filters: `eq`, `ne`, `not`, `lt`, `lte`, `gt`, `gte`, `between`, `in_values`, `not_in`
  - Text matching: `like` (glob), `ilike` (multi-branch `prefix8` case-insensitive glob), `contains` (SWAR substring)
  - 3-state presence: `exists`, `is_missing`, `is_null`
  - Multi-valued JSON arrays: `array_contains`, `array_contains_all`
  - Compound logic: `and` / `or` / `and_not` / `and_in` / `and_not_in` (dense rank-filter intersection, bitset intersection, and galloping posting-list merges)
  - Deterministic ordering & pagination: `order_by` (`NULLS LAST`, tie-broken by `doc_id ASC`), `offset`, `limit`, and $O(\log N)$ keyset pagination (`after(Cursor)` / `next_cursor()`)
  - Pushdown aggregations & grouping: `min`, `max`, `sum`, `avg`, `stats`, and `group_by(field)` (`count`, `top_k`, `sum`, `avg`, `stats`) without JSON materialization
  - Structured query introspection: `explain() -> QueryPlan`

## Quick Start

```rust
use json_indexer_v2::{Index, Op, Order};

let json = r#"[
    {"id": "1", "title": "Jumanji", "release_date": 818985600, "tags": ["adventure", "family"]},
    {"id": "2", "title": "Jumanji: Welcome to the Jungle", "release_date": 1512777600, "tags": ["adventure", "comedy"]},
    {"id": "3", "title": "Shazam!", "release_date": 1553299200, "tags": ["action", "comedy"]},
    {"id": "4", "title": "Mystery", "release_date": null, "tags": []}
]"#;

let index = Index::builder()
    .fields(["id", "title", "release_date", "tags"])
    .from_json(json)?;

// Compound filter + deterministic ORDER BY + LIMIT
let hits = index
    .gt("release_date", 1_500_000_000)
    .and("title", Op::ILike, "jumanji*")
    .order_by("release_date", Order::Desc)
    .limit(10)
    .str_docs();
assert_eq!(hits.len(), 1);

// Multi-valued array query + 3-state presence
assert_eq!(index.array_contains_all("tags", ["adventure", "comedy"]).count(), 1);
assert_eq!(index.is_null("release_date").count(), 1);
assert_eq!(index.is_missing("release_date").count(), 0);

// Pushdown aggregations & GROUP BY
let stats = index.all().stats("release_date");
let top_tags = index.all().group_by("tags").top_k(2);
let plan = index.gt("release_date", 1_500_000_000).and("title", Op::Like, "J*").explain();
println!("{plan}");
```

## Live Concurrent Reads & Writes (`ConcurrentIndex`)

```rust
use json_indexer_v2::{ConcurrentIndex, Order};

let live = ConcurrentIndex::builder()
    .fields(["id", "title", "release_date", "tags"])
    .build()?;

let id1 = live.insert_str(r#"{"id":"1","title":"Alpha","release_date":100,"tags":["rust"]}"#)?;
let id2 = live.insert_str(r#"{"id":"2","title":"Beta","release_date":200,"tags":["rust","db"]}"#)?;

// Linearizable MVCC snapshot — sees a consistent point-in-time cut across all segments
let snap = live.snapshot();
let page1 = snap.array_contains("tags", "rust").order_by("release_date", Order::Desc).limit(1);
let cursor = page1.next_cursor();
assert!(cursor.is_some());

live.update_str(id1, r#"{"id":"1","title":"Alpha v2","release_date":300,"tags":["rust"]}"#)?;
live.delete(id2);
live.flush()?;
live.compact()?;
```

## Architecture

| Module (internal `pub(crate)`) | Responsibility |
|---|---|
| `error` | Unified typed `Error` enum (`Display`, `std::error::Error`, `From<io::Error>`) and `Result<T>` |
| `ds` | Hand-rolled open-addressed `FlatMap` / `FlatSet` (`MixHasher`, backward-shift delete) and binary `MinHeap` / `MaxHeap` — zero `std::collections` imports anywhere |
| `num` | Single source of truth for IEEE-754 order-preserving `encode_f64`/`decode_f64` and exact lossless `cmp_int_float` above $2^{53}$ |
| `set_ops` | Shared galloping/two-pointer posting-list `intersect`/`union`/`difference`/`complement` and stack/heap membership bitsets |
| `scanner` | Fixed-array ARM64 NEON / safe 64-bit SWAR structural JSON scanner with dynamic `AtomicUsize` work-stealing |
| `extract` | Strict RFC 8259 streaming & parallel selective path extractor (`PathTrie`, fixed-array NEON string scan, scalar + multi-valued arrays, 3-state presence) |
| `fulltext` | Pure-safe Unicode-aware tokenizer, positional inverted index SSTable/live engine (`match_all`, `match_any`, `match_phrase`), and corpus-wide Okapi BM25 |
| `format` | `JIDX0005` flat SSTable writer/reader, SoA typed + lossless mixed-number + composite columns, dense inverse rank arrays, 3-state bitmaps, embedded full-text blobs, parallel 64-bit checksum |
| `build` | Fused parallel build pipeline and single-allocation adaptive MSB radix sort with dynamic LPT work-stealing |
| `query` | Shared query types, static `Index` query executor, composite optimizer, covering-index projections, keyset pagination, pushdown aggregations/`GROUP BY`, and `EXPLAIN` |
| `catalog` | Named multi-index `IndexCatalog` managing static and concurrent indexes with checksummed directory persistence |
| `memtable` | Lock-free-read paged arena SkipList (`TotalNumber`, composite keys, live full-text), 3-state presence bitmaps, multi-value arrays, and atomic batch pre-validation |
| `concurrent` | 16-way write-striped LSM engine, epoch-reclaimable linearizable MVCC (`MvccTables` + `version_epoch` seqlock), L0 auto-compaction, and symmetric `SnapshotQuery` |

## Testing & Benchmarking

```bash
# Run full debug & release test suites + doctests
cargo test --workspace
cargo test --release --workspace

# Strict lint & documentation checks
cargo clippy --all-targets -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps

# Release benchmark suite (movies.json 1x/10x, concurrency, new verbs, skew/sparse)
cargo run --release --example bench

# Exact 1x peak RSS measurement (macOS)
/usr/bin/time -l ./target/release/examples/bench --1x-rss
```
