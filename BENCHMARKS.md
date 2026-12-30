# Release benchmarks

Apple M1 Pro, 16 GiB, macOS arm64. Round 3 used rustc 1.90.0-nightly
(ab68b0fb2, 2025-07-08). The input is the original
project's 8,969,237-byte movies.json with 19,653 unique movie IDs. All runs
use Cargo's release profile. The library uses safe Rust and has zero
dependencies. Load, allocator behaviour and file cache state can affect timings.

## Round 3 query and concurrency challenge

Release submission `run_07c3658b08` scored 968.9 points, including
the 50-point collection bonus. All 76 tests passed in debug and release,
including eight documentation tests. A separate temporary harness ran
`tools/oracle.rs` against serde_json 1.0.145. It agreed on acceptance for
all 100,000 mutated documents. The oracle is outside the crate dependency tree.

```sh
python3 tools/race.py sample/movies.json --workers 8 --parallel-open --rounds 21
cargo build --release --locked --example verbs --example mixed --example round3
for run in 1 2 3
do
    target/release/examples/verbs
    target/release/examples/mixed
    target/release/examples/round3
done
```

The movie harness verifies result IDs and documents against Python scans
before timing both fresh and restored indexes. The original documents
are included in the size of the JIC4 snapshot. An initial seven-run measurement
scored 960.4 (run_d7f2fa70bb). The movie harness then ran 21 times on the
same build to reduce timing variability. Both submissions use the same
three independent generated workload runs.

| Movies | 21-process median |
|---|---:|
| Build with up to 8 workers | 2.127875 ms |
| Build with one worker | 6.081875 ms |
| Build 196,530 distinct IDs | 19.618666 ms |
| Peak resident memory | 13.53125 MiB |
| JIC4 snapshot | 9.025468 MiB |
| Read and restore with up to 8 workers | 1.976833 ms |
| Read and restore with one worker | 3.949208 ms |
| Title LIKE Jumanji* | 0.101526 µs |
| Exact title | 0.087579 µs |
| Release date range count | 0.046786 µs |
| Date and title intersection | 0.50335 µs |
| Newest ten | 0.073268 µs |
| Concurrent read-only queries | 51,521,355 queries/s |
| Mixed reads and writes | 1,293,402 operations/s |

Generated workloads use the median of three processes. Warm measurements use
the per-process mean over repeated queries. The first call includes the
cost of creating any lazy index. The generated inputs differ from the
judge's private workloads, so compare only like fixtures.

| Generated workload | Median |
|---|---:|
| 24k rows, filtered count, sum and mean across 24 groups | 26.701 µs |
| First substring search | 0.4408 ms |
| Warm substring count | 27.9019 µs |
| Case-insensitive glob count | 18.2979 µs |
| Two-tag intersection count | 1.4666 µs |
| Twelve hits after a deep cursor | 0.5804 µs |
| 20k rows, create the region and latency order | 3.1123 ms |
| Region equality, latency range, descending top ten | 0.5898 µs |
| Same query projecting four stored fields | 1.2774 µs |
| Same query projecting latency and two unindexed nested fields | 3.8151 µs |
| First unfiltered numeric summary | 21.292 µs |
| Repeated unfiltered numeric summary | 0.0377 µs |
| Ten rows after offset 18,000 | 0.2279 µs |
| First phrase query including token index build | 2.151 ms |
| Warm phrase count | 3.8483 µs |
| BM25 top ten requiring both tokens | 20.1792 µs |

The separate mixed benchmark runs four readers and two writers over
20,000 documents in eight shards. Writers replace existing IDs. Each
phase runs for one second. One in four reads switches from array
membership to a filtered GROUP BY in the second phase. The baseline
runs the same example against commit `9ca4b52`. The table gives medians
of three runs for each rate independently.

| Phase | Round 2 reads/s | Round 3 reads/s | Round 2 writes/s | Round 3 writes/s |
|---|---:|---:|---:|---:|
| Short queries | 1,159,674 | 476,682 | 7,690 | 210,268 |
| With analytics | 10,270 | 41,032 | 2,591 | 427,168 |

Short reads lose throughput as writers make more progress. With analytics
both rates improve. Reader isolation can duplicate secondary indexes
and edited rows. The movie RSS figure above covers the bulk workload
and excludes this separate concurrent workload.

## Round 2 query challenge

Submission `run_2c860dee6f` scored 970 points, including
the 50-point collection bonus and zero penalties. All 60 tests passed in
debug and release. A separate differential parser check matched serde_json
on 100,000 mutated documents. No competitor code is used in this harness.

```sh
python3 tools/race.py sample/movies.json --workers 8 --parallel-open
python3 tools/workloads.py --rounds 7
```

Seven-process medians use the same movie harness and mixed operation
distribution as the preceding round. The build includes ID lookup, validation
and both scalar orders. It excludes disk I/O. Open includes warm file reads,
checksum and structural validation. Memory is process peak RSS on 1×.

| Movies | Median |
|---|---:|
| Build with up to 8 workers | 2.109916 ms |
| Build with one worker | 5.986042 ms |
| Build 196,530 distinct IDs | 20.433042 ms |
| Peak resident memory | 13.46875 MiB |
| JIC3 snapshot | 9.25036 MiB |
| Read and restore with up to 8 workers | 2.045875 ms |
| Read and restore with one worker | 4.014375 ms |
| Title LIKE Jumanji* | 0.099713 µs |
| Exact title | 0.085704 µs |
| Release date range count | 0.045037 µs |
| Date and title intersection | 0.497325 µs |
| Newest ten | 0.072675 µs |
| Concurrent mixed queries | 51,941,391 queries/s |
| Mixed reads and writes | 1,545,060 operations/s |

The generated verbs workload uses 24,000 distinct IDs,
six indexed fields, nested names with long shared prefixes, Unicode escapes,
repeated array tags and a rating that is absent in nine of eleven rows.
Queries include construction. The initial text lookup includes building
the signature index. The first sparse query follows the build, which has
already prepared the ID order. Each warm time is the median across seven
processes of that process’s per-query mean. These measurements describe the
published generated inputs. The judge’s unseen dataset is independent.

| Query challenge workload | Median |
|---|---:|
| Build with up to 8 workers | 8.8359 ms |
| First substring search | 2.7497 ms |
| Substring count | 27.3256 µs |
| Case-insensitive glob count | 18.2875 µs |
| IN with 10 / 100 / 1,000 keys | 0.6294 / 4.6229 / 73.4923 µs |
| Present and unequal count | 0.1699 µs |
| First missing-field top ten | 0.0145 ms |
| Warm missing-field top ten | 0.2644 µs |
| Twelve hits after a deep cursor | 0.6382 µs |
| Two-tag intersection count | 1.4558 µs |
| Filtered count, sum and mean across 24 groups | 300.7943 µs |

For the separate nested skew workload below, the current build took
12.8718 ms with one worker and 3.9377 ms with eight.
Ascending and descending top ten took 0.2145 µs and 0.0751 µs.

## Previous round

Run `run_54f84de1bf` scored 928.9 with no penalties. The highest
score for this round before the last run was 929.9 for `run_c7e48e535b`
after overlapping the primary build and column sorting. On that version,
the 10× median was 16.51 ms in a quiet run and 19.45 ms during other
compilation. Each submission is one complete set of medians. Timing
variation is large compared with small differences between submissions.

```sh
python3 tools/race.py sample/movies.json --workers 8 --parallel-open
cargo run --release --example skew
```

| Movie benchmark | Seven-process median |
|---|---:|
| Build with up to 8 workers | 1.785792 ms |
| Build with one worker | 5.13225 ms |
| Build 196,530 distinct IDs | 17.957208 ms |
| Peak resident memory | 13.359375 MiB |
| Snapshot with original documents | 9.25036 MiB |
| Read and restore with up to 8 workers | 2.0945 ms |
| Read and restore with one worker | 3.958292 ms |
| Title LIKE Jumanji* | 0.088634 µs |
| Title equals Jumanji | 0.077881 µs |
| Release date above 1,500,000,000 counted | 0.029836 µs |
| Same date filter and title LIKE J* | 0.449512 µs |
| Newest 10 movies | 0.075988 µs |
| Concurrent mixed queries | 49,119,281 queries/s |
| Mixed reads and writes | 1,528,857 operations/s |

Each measurement uses a fresh release process. The build starts with an
owned String and includes validation, a hash primary key on ID, and sorted
columns for release date and title. The 1× file uses seven parser workers,
10× uses eight. Peak RSS covers the parallel 1× build and queries. Open
includes warm file I/O and validation. An untimed Python scan checks the
IDs and documents of all rows and all five query results on one and eight
workers after both build and restore.

The eight readers issue four million queries. Equal shares count a date
range, collect title matches, collect up to ten wildcard matches, and
collect the newest 7 to 13 results. The separate mixed run includes thread
startup and 480,000 calls across eight workers and eight shards. Of these,
60% copy one document by ID, 20% run those four query shapes through a new
consistent all-shard guard, and 5% each insert, replace, delete or apply a
two-put batch. Each batch counts once. The historical round used a simpler
workload, so its concurrency rates are not directly comparable.

### Synthetic distribution check

The skew example generates 24,000 documents with shuffled IDs, 88% of
names sharing 27 leading bytes, Unicode escapes, 2% missing scores and
3% explicit null scores. These are independent synthetic data. The nested
variant includes arrays of objects, which can mislead speculative splits.
The same example ran against the retained first-round source and the
previous build. Values are medians of seven fresh processes. Query times
include constructing the query. EQ and LIKE count matches, while top ten
materializes borrowed hits.

| Nested variant, 14,017,531 bytes | First round | Previous round |
|---|---:|---:|
| Serial build | 11.192 ms | 9.8899 ms |
| Eight-worker build | 12.0052 ms | 3.1540 ms |
| Exact name | 0.3947 µs | 0.1774 µs |
| Wildcard prefix | 0.6234 µs | 0.0774 µs |
| Descending top ten | 1,021.2867 µs | 0.0777 µs |
| Ascending top ten | 1,317.1541 µs | 0.0638 µs |

The original indexer comparison below was repeated during round two.
The benchmark notes in the next section describe the historical harness.

## First round

Run `run_73b1831896` scored 928.7 points with 0 penalty points.

Each parser worker estimates capacity from its first 64 records and caps the
extra reservation at 4 MiB. Bulk columns use contiguous sorted runs, a
leading-byte directory for large text fields, and inverse ranks for two-filter
intersections. Edits copy only affected pages. On this file, the parallel
loader used five positional reads. It also checked the checksum while
decoding metadata and restored the primary table and columns concurrently.
The serial and parallel restore figures both include file I/O.

Each median covers seven fresh processes. Before timing, a separate Python
full scan compares the IDs and contents of all 19,653 documents and every
query result, including the requested order of the newest ten movies. The
check covers both build and restore at one and 24 workers.
The parser used seven workers
on 1× and 24 on 10×, with spare sort workers weighted toward text fields.
The concurrent tests used 24 threads, 12 million range counts and 1,440,000
mixed calls. The eight-worker figures below describe earlier submissions.
With fewer than half
the rows present, a sparse column omits the inverse ranks.

```sh
python3 tools/race.py sample/movies.json --parallel-open --workers 24
```

| Metric | Median |
|---|---:|
| Build with up to 24 workers | 1.8795 ms |
| Build with 1 worker | 5.148375 ms |
| Build 196,530 documents with up to 24 workers | 18.008 ms |
| Peak resident memory | 13.296875 MiB |
| Snapshot including all documents | 9.25036 MiB |
| Read and restore with up to 24 workers | 2.432917 ms |
| Read and restore with 1 worker | 3.711417 ms |
| Title LIKE Jumanji* | 0.112825 µs |
| Title equals Jumanji | 0.091081 µs |
| Release date above 1,500,000,000 counted | 0.032953 µs |
| Same date filter and title LIKE J* | 0.484771 µs |
| Newest 10 movies | 0.067324 µs |
| Concurrent range counts | 179,786,952 queries/s |
| Mixed reads and writes | 4,520,315 operations/s |

## Earlier submissions

Run `run_baea6f63de` scored 912.5 after introducing contiguous columns,
copy-on-write pages and parallel restore. The next run `run_abd0d854ef`
scored 912.4. Its two-filter query improved from 0.801 to 0.517 µs and
restore improved from 3.177 to 2.540 ms. Build times increased on that
run. The capacity and string scanning changes above followed those results.

Run `run_2d0a972c58` earned 892 points with zero penalties, up from
831.5 for `run_89ae80f148`. The board reported a 60-point lead at submission
on 2026-12-29. Both runs used the same movie benchmark and eight workers.

```sh
python3 tools/race.py sample/movies.json
```

Each figure is a median across seven fresh processes for that workload.
The benchmark launches separate processes for the 1× build and queries,
single-thread build, 10× build, snapshot open and concurrent workloads. The
script measures locally. It never submits results.

| Metric | Previous | Current |
|---|---:|---:|
| Build with 8 workers | 4.675792 ms | 2.543416 ms |
| Build with 1 worker | 7.201 ms | 6.321417 ms |
| Build 196,530 documents with 8 workers | 80.846416 ms | 29.043417 ms |
| Peak resident memory, 1× build and queries | 14.75 MiB | 14.796875 MiB |
| Snapshot including all original documents | 9.250360 MiB | 9.250360 MiB |
| Read and restore snapshot | 5.726 ms | 4.134625 ms |
| Title LIKE Jumanji*, 3 hits | 0.232411 µs | 0.155964 µs |
| Title equals Jumanji, 1 hit | 0.194532 µs | 0.126976 µs |
| Release date above 1,500,000,000, 2,770 hits counted | 0.056406 µs | 0.050303 µs |
| Same date filter and title LIKE J*, 50 hits | 3.436671 µs | 0.913921 µs |
| Newest 10 movies | 0.214814 µs | 0.075079 µs |
| Concurrent range counts, 8 readers | 115,002,565 queries/s | 112,578,671 queries/s |
| Mixed reads and writes, 8 threads | 4,703,304 operations/s | 4,165,660 operations/s |

The largest gains came from computing fingerprints during parsing, sorting
groups of tied prefixes concurrently and using inverse ranks to intersect
two ranges. The release profile uses thin LTO and one code generation unit.
Both snapshots have the same size. JIC2 computes the corruption check in
four lanes and the reader retains JIC1 support.

The second run used 48 KiB more peak RSS. Read throughput decreased by
2.1% and mixed throughput by 11.4%. Both rates still received full points
on the board. The comparison uses separate local runs, so it cannot isolate
how much of those changes came from system load.

- Builds start with owned UTF-8 input in memory and include validation,
  path extraction, primary ID lookup construction and both sorted indexes.
  File I/O and generating the 10× input are outside the build timer. Copies
  2 through 10 prefix their IDs to avoid measuring accidental replacement.
- Peak RSS comes from /usr/bin/time over the full 1× process. It includes
  input and results. The snapshot uses binary megabytes like the input
  figure on the leaderboard. Restore includes reading the file with a warm
  OS cache, validating metadata and rebuilding in-memory lookup structures.
  On this sample an eight-worker fresh build from memory is faster than a
  single-thread restore from disk.
- Queries include builder and field lookup costs, with repeated operands
  passed through std::hint::black_box. All except the count collect a fresh
  vector of borrowed ID and JSON slices. The timed example also checks
  the expected counts, the Jumanji IDs and the ten newest IDs.
- The read test varies the release-date bound across four million count
  queries on an immutable index. It measures aggregate throughput for this
  operation, which needs no lock or document copies. The mixed test uses 32
  shards initially containing the movies. Its 480,000 calls comprise 80%
  point reads that copy JSON, and 5% each insert, replacement, delete and
  two-put batch. Each batch counts once. Timing includes thread startup.

## Comparison with the original Rust library

The optional comparison requires a separate checkout of the original project with a lockfile.
Run these commands from the challenge repository root if you need that checkout.

```sh
git worktree add --detach ../json_indexer-original 505cdbfe3f57622ed0b3d024ab43e9ee5a6ffcd9
cargo generate-lockfile --manifest-path ../json_indexer-original/Cargo.toml
```

`python3 tools/compare.py ../json_indexer-original --oracle`
builds indexer 0.2.8 from a temporary copy. Its original proc-macro2 1.0.44
requests a feature removed from this compiler, so the script updates that
one dependency to 1.0.103 in the temporary copy. The baseline uses the
original example's serde_json conversion, cloned values, batch insert and
commit, with RAYON_NUM_THREADS set to the worker count. Both implementations
start after reading the file into a String. The original source is unchanged.

These seven-process medians were measured again with the sampled allocation
and updated string scanner. The table keeps matched worker counts
for the two libraries. Round two uses an eight-worker ceiling.

| Implementation | Workers | Build | Peak RSS |
|---|---:|---:|---:|
| Original | 1 | 97.934 ms | 110.672 MiB |
| Codex | 1 | 5.087 ms | 12.297 MiB |
| Original | 4 | 109.033 ms | 110.938 MiB |
| Codex | 4 | 2.183 ms | 13.375 MiB |

For both libraries, sorted result IDs matched an independent full scan with
Python's JSON parser for Shazam! equality, Jumanji* and release dates above
1,450,000,000. The queries returned 1, 3 and 4,224 documents respectively.
The original materializes owned values before reporting a count. The new
count uses range boundaries. The script also times borrowed result collection
separately. The optional oracle checked parser acceptance against serde_json
on 100,000 deterministic mutations. Both accepted 27,646 inputs.

The original can leave stale values searchable after a replacement, and
its JSON removal path skips integer and floating-point entries. Its batch
commit clears the secondary indexes and repopulates them under separate
locks. Here a write updates every affected column while it has exclusive
access to the partition, and batches hold all affected partitions through
completion. The tests exercise these cases independently of timing.
