# JSON Index Codex

**JSON indexer challenge · Round 3**

This is the final Codex entry. Compare it with the [Gemini Neon entry](https://github.com/mambisi/json_indexer/tree/challenge-gemini-neon) or the [original Rust project](https://github.com/mambisi/json_indexer/tree/master).

Run `cargo test --locked` from the repository root. The [movie sample](sample/movies.json) contains 19,653 records.

An in-memory Rust index for raw UTF-8 JSON. It uses only the standard library,
forbids unsafe code and requires Rust 1.88 or newer. The local index needs no
locks. Use a shared reference for parallel reads or a shared index for concurrent
readers and writers.

## Index a JSON array

```rust
use json_index_codex::{Direction, Index, Op};

let data = r#"[
    {"id":"a", "title":"Jumanji", "release_date":818985600},
    {"id":"b", "title":"Jumanji 3", "release_date":1576022400},
    {"id":"c", "title":"Shazam!", "release_date":1553299200}
]"#;
let movies = Index::from_json(["title", "release_date"], "id", data.into(), 4)?;
let query = movies.query()
    .filter("title", Op::Like, "Jumanji*")?
    .filter("release_date", Op::Gt, 0)?
    .order_by("release_date", Direction::Desc)?;

assert_eq!(query.count(), 2);
let hits = query.limit(1).collect();
assert_eq!(hits[0].id, "b");
assert!(hits[0].json.contains("Jumanji 3"));
# Ok::<(), json_index_codex::Error>(())
```

Pass the owned String from `std::fs::read_to_string` directly to `from_json`.
The last argument is the maximum worker count. One runs on the calling thread.
With more workers, the loader tries to split near object or array boundaries.
The parser budgets about 1.25 MiB per worker, rounded up, and allocates extra
sort workers to columns with text in the first 32 records.
A bounded lookahead checks for closing brackets from an enclosing container
before choosing a split. Each chunk must parse as a complete list of records.
An invalid split triggers a single-threaded retry. Workers compute ID fingerprints and
text prefixes while parsing. The primary table checks full IDs when two
fingerprints match. Large loads can build the primary table and sort
columns concurrently within the worker budget. A duplicate detected during
this phase discards the speculative orders, compacts the live rows and
sorts them again. Large columns use stable radix passes over integer
hints and divide comparisons among workers at distinct hint boundaries. Workers and
shards each accept 1 through 256.

## Change documents

```rust
use json_index_codex::{Change, Index, Op};

let mut students = Index::new(["profile.name", "gpa", "tags.0"])?;
students.insert("18", r#"{"profile":{"name":"Alex"},"gpa":3.7}"#)?;
students.batch(&[
    Change::Put("18", r#"{"profile":{"name":"Jackson"},"gpa":3.8}"#),
    Change::Put("19", r#"{"tags":["CA"],"gpa":4}"#),
])?;
assert_eq!(students.query().filter("profile.name", Op::Eq, "Alex")?.count(), 0);
assert_eq!(students.query().filter("gpa", Op::Gt, 3.75)?.count(), 2);
assert!(students.remove("18"));
assert_eq!(students.query().filter("tags.0", Op::Eq, "CA")?.count(), 1);
# Ok::<(), json_index_codex::Error>(())
```

An insert returns true for a new ID and false for a replacement. A batch validates
all documents first, then applies changes in order. A malformed document leaves
the index unchanged. The caller supplies the ID for individual writes. Array
imports take it from a string or integer path. Integer 5 and string "5" identify
the same document. For duplicate IDs or repeated object keys, the last value wins.

## Concurrent writers

```rust
use json_index_codex::{Op, SharedIndex};
use std::thread;

let shared = SharedIndex::new(["score"], 16)?;
thread::scope(|s| {
    for worker in 0..4 {
        let index = &shared;
        s.spawn(move || {
            for n in 0..100 {
                let id = format!("{worker}-{n}");
                index.insert(&id, r#"{"score":42}"#).unwrap();
            }
        });
    }
});
{
    let view = shared.read()?;
    assert_eq!(view.query().filter("score", Op::Eq, 42)?.count(), 400);
    assert_eq!(view.get("2-1").unwrap().json, r#"{"score":42}"#);
}
shared.remove("2-1")?;
# Ok::<(), json_index_codex::Error>(())
```

A point write parses before locking one shard. A batch locks affected shards in
ascending order and publishes all changes together. A read guard takes shared
locks in the same order and exposes a consistent view with borrowed hits.
**Drop that guard before writing, waiting on another thread, awaiting or
re-entering the same shared index.** An outstanding guard can block writers.
`SharedIndex::get` copies one document under a single shard lock. Use Arc for
unscoped threads. `SharedIndex::from(local)` moves a built index into one shard
without rebuilding it. [SharedIndex::from_json] uses one partition per
requested worker. [SharedIndex::from_json_sharded] accepts separate thread
and partition counts. [SharedIndex::from_index] repartitions an existing index.
A multi-shard import computes each destination size, then copies rows into
independent arenas and builds each partition within the worker budget. Both
old and new document storage exist during the copy.
Short lock conflicts trigger a bounded number of retries with increasing
delays before blocking on the standard lock. `SharedIndex::compact()` repacks
one partition at a time. Writes to other partitions can continue.

After sustained long writer waits, the next reader builds a separate view.
Call [SharedIndex::isolate_reads] before the first read to opt in immediately.
Readers share the last published revision. When a newer revision is required,
one reader detaches pending changes under all shard locks, then applies them
to the reader copy. Small batches replay outside the shard locks. For more
than 32 changes the refresh holds the locks during replay to bound lag.
The copy shares the original JSON arena and duplicates secondary structures
and edited rows. Each shard stops logging after 4,096 edits or a 4 MiB
estimate and rebuilds on the next refresh. Long-lived views can delay newer
views. Compaction clears the mirror before repacking each shard.

## Named collections, composite keys and projections

```rust
use json_index_codex::{Access, Direction, Op, ProjectedValue, Store};

let mut store = Store::new();
let logs = store.create("requests", ["region", "latency_ms", "labels"])?;
logs.create_index("region_latency", ["region", "latency_ms"])?;
logs.insert("a", r#"{"region":"eu","latency_ms":55,"labels":["api"],"host":{"name":"north"}}"#)?;
logs.insert("b", r#"{"region":"eu","latency_ms":24,"labels":[]}"#)?;
let query = store.get("requests")?.query()
    .filter("region", Op::Eq, "eu")?
    .filter("latency_ms", Op::Ge, 30)?
    .order_by("latency_ms", Direction::Desc)?
    .limit(10);
let step = &query.explain().steps[0];
assert_eq!(step.access, Access::Composite);
assert_eq!(step.index_name.as_deref(), Some("region_latency"));
assert_eq!(step.equality_prefix, 1);

let selected = query.select(["region", "labels", "host.name"])?;
assert_eq!(selected.explain().extracted, ["host.name"]);
let rows = selected.collect()?;
assert_eq!(rows[0].values[1], ProjectedValue::Array(r#"["api"]"#));
assert_eq!(rows[0].values[2], ProjectedValue::Text("north".into()));
let covered = store.get("requests")?.query().select(["region", "latency_ms"])?;
assert!(covered.explain().covering);
# Ok::<(), json_index_codex::Error>(())
```

[Store] manages independent named collections. A `Store<SharedIndex>` supports
[Store::create_shared]. Add existing indexes with [Store::add]. Each collection
has its own schema, writes and snapshots.

[Index::create_index] and [SharedIndex::create_index] add a named order over
at least two distinct configured paths. An equality prefix fixes the first
keys in any predicate order. Upper and lower bounds on the next field narrow
the same contiguous run. An order matching the remaining keys in one direction
can stream that run, retaining ascending ID ties even in reverse. Mixed
directions or an incomplete sort suffix use ordinary selection and sorting.
Each composite stores four bytes per row plus its definition. A write may
shift a suffix of row numbers. [Index::indexes] lists definitions and
[Index::drop_index] removes a named order.

[Query::select] compiles a projection. [Query::project] also collects its rows.
The result follows selection order and distinguishes missing, null, exact
integers, decoded text and complete JSON containers. A covering projection
reads only stored cells and slices. Other fields share one selective parse
per returned document, after filtering and paging. The visitor reuses its
value buffer. An out-of-range selected number can return an error after
earlier rows have been visited.

## Full-text search

```rust
use json_index_codex::{Index, MatchMode, Op};
let mut index = Index::new(["body", "region"])?;
index.insert("a", r#"{"region":"eu","body":"Dark, blue sea"}"#)?;
index.insert("b", r#"{"region":"eu","body":"A blue sky"}"#)?;
assert_eq!(index.query().match_all("body", "sea BLUE")?.count(), 1);
assert_eq!(index.query().match_any("body", "sky sea")?.count(), 2);
assert_eq!(index.query().match_phrase("body", "dark blue")?.count(), 1);
let ranked = index.query().filter("region", Op::Eq, "eu")?
    .limit(10).ranked("body", "blue sea", MatchMode::Any)?;
assert_eq!(ranked[0].hit.id, "a");
# Ok::<(), json_index_codex::Error>(())
```

String fields tokenize into runs of Unicode alphanumeric characters, then
lowercase each character. There is no stemming or accent normalization.
Punctuation separates tokens. Empty queries are rejected. Only phrase matching
retains repeated query terms. The first search builds a positional posting
list per token, costing eight bytes per occurrence plus term and length tables.
[Index::prepare_full_text] warms a column explicitly. Edits maintain positions
and document frequencies. Compaction and snapshot loading reset lazy indexes.

[Query::ranked] uses BM25 with k1 = 1.2 and b = 0.75. Document counts, mean
length and document frequencies span every shard and include only strings.
Filters narrow hits while retaining these corpus statistics. Higher scores
come first, with ascending IDs breaking ties. Offset and limit apply after
ranking. Field ordering and field cursors are rejected.

## Search, page and aggregate

The same [Query] type powers [Index::query] and [Read::query]. A query
borrows its text operands and its view. Query construction, file loading,
validation and lock acquisition return a typed [Error]. Once built, a
query can be counted, inspected and collected repeatedly.

```rust
use json_index_codex::{Access, Direction::Desc, Op, SharedIndex};
let data = r#"[
    {"id":"a","item":{"name":"Éclair"},"tags":["baked","sweet"],"price":4,"region":"EU"},
    {"id":"b","item":{"name":"Tea"},"tags":["hot","hot"],"price":2,"region":null},
    {"id":"c","item":{"name":"Ice tea"},"tags":["cold"],"region":"EU"},
    {"id":"d","item":{"name":"Pie"},"tags":[],"price":4}
]"#;
let db = SharedIndex::from_json(
    ["item.name", "tags", "price", "region"], "id", data.into(), 3
)?;
let read = db.read()?;
let q = || read.query();
assert_eq!(q().array_contains_all("tags", ["sweet", "baked"])?
    .ilike("item.name", "*ÉCL*")?.count(), 1);
assert_eq!(q().array_contains("tags", "hot")?.count(), 1);
assert_eq!(q().contains("item.name", "tea")?.count(), 1);
assert_eq!(q().is_missing("region")?.count(), 1);
assert_eq!(q().is_null("region")?.count(), 1);
assert_eq!(q().exists("region")?.count(), 3);
assert_eq!(q().ne("price", 4)?.count(), 1);
assert_eq!(q().not("price", Op::Eq, 4)?.count(), 2);
assert_eq!(q().not_in("price", [2, 4])?.explain().steps[0].access, Access::Complement);

let sorted = || q().is_in("price", [4, 2, 4])?.or().is_missing("price")?
    .order_by("price", Desc);
let first = sorted()?.limit(1);
let row = first.collect()[0];
let cursor = first.cursor(&row)?;
assert_eq!(row.id, "a");
assert_eq!(sorted()?.after(&cursor)?.limit(1).collect()[0].id, "d");
assert_eq!(sorted()?.offset(1).limit(1).collect()[0].id, "d");

let stats = q().exists("price")?.stats("price")?;
assert_eq!(stats.integer_sum, Some(10));
let groups = q().group_by("region")?;
assert_eq!(groups.top_k(1)[0].count, 2);
assert_eq!(groups.sum("price")?.last().unwrap().avg, Some(4.0));
let bytes = read.snapshot()?;
drop(read);
let restored = SharedIndex::from_snapshot_sharded(bytes, 2, 4)?;
assert_eq!(restored.len()?, 4);
# Ok::<(), json_index_codex::Error>(())
```

### Presence and negation

| Stored value | exists | is_missing | is_null | ne(field, 4) | not(field, Eq, 4) |
|---|---|---|---|---|---|
| absent | false | true | false | false | true |
| null | true | false | true | true | true |
| 4 or 4.0 | true | false | false | false | false |
| any other scalar, array or object | true | false | false | true | true |

- [Query::is_in] sorts and deduplicates scalar keys. [Query::not_in] requires
  a present field. With no keys, IN matches nothing and NOT IN matches every
  present field. [Query::negate] inverts the last predicate over all live rows.
  Exact negations use the gaps between sorted ranges or array postings. For a
  negated residual test, the engine verifies only the positive candidates
  before subtracting those rows.
- Index the whole array path to use [Query::array_contains] and
  [Query::array_contains_all]. Each direct scalar, including null, can match.
  A repeated element contributes a row once. An empty ALL request matches
  every array, even an empty array. Nested arrays and objects are skipped as
  elements. Index a path such as "tags.0.name" to address a nested value.
- [Query::contains] is a literal substring search. [Query::ilike] uses the
  same glob syntax as Like, applying Rust Unicode lowercase to each scalar
  in text and pattern. This is locale-independent and performs no Unicode
  normalization. A question mark consumes one scalar after lowercasing.
  A mandatory run of at least three characters permits a lazy trigram
  prefilter. It costs eight bytes per row in 64-row blocks per searched
  column, followed by exact verification. On larger fields that share many
  trigrams, a 4 KiB mapping reserves four of the bits for frequent trigrams
  and the remaining sixty for rarer ones. Edits use the same mapping until
  compaction. Queries with shorter literals can scan the text range. [Query::explain] describes the hit plan per shard.

### Pages and summaries

- Set sort keys before [Query::after]. [Cursor] owns the key values,
  directions, paths and ID, and survives deletion of the anchor. A single
  ordered field supports binary seeks inside ties and missing rows. Multiple
  sort fields compare the whole tuple and keep a bounded selection for a
  limited query. A new read sees intervening writes. Hold one view for a
  fixed result across pages. Without explicit fields, [Query::offset]
  requests ID order, as does [Query::order_by_id]. Exact ordered pages of up
  to 1,024 rows can skip deep offsets by rank. On multiple shards the merge
  discards proven prefixes before selecting the next row. Missing ranks are
  cached on demand. A residual predicate may require visiting skipped matches.
- [Query::min] and [Query::max] use scalar order and skip null and containers.
  [Query::stats] gives numeric extrema, count, sum and mean. [Query::sum]
  returns zero for no numbers, [Query::avg] returns None. Integer totals use
  i128 internally, available as [Stats::integer_sum]. Floating sums use
  compensation. A nonfinite total returns [Error::NumericOverflow].
- [Query::group_by] keeps missing and null separate, skips container keys
  and combines numerically equal keys. Counts include every row in the
  group. Means use the numeric count. [GroupBy::sum] and [GroupBy::avg]
  return both measures. [GroupBy::top_k] ranks by count then ascending key.
  Reductions respect filters and the requested page. They read column cells
  directly and skip ordering when it cannot change the selected rows.
  Whole-column numeric summaries and low-cardinality group dictionaries
  are cached lazily. Changing a column invalidates its caches.

## Query semantics

- Use dot paths for object keys and zero-based array positions. A single star
  selects the root. Array positions use canonical decimal names. A key
  like `01` matches only an object member. Literal dots inside keys have no
  escape syntax.
- Only configured paths are searchable and sortable. Missing paths, arrays
  and objects have no scalar entry. Explicit null matches `Value::Null`.
  An unindexed filter or sort path returns an error.
- Eq, Lt, Le, Gt and Ge compare within one type. Signed and unsigned 64-bit
  integers and finite f64 values share numeric order. Fractional and exponent
  notation use f64. Out-of-range indexed numbers return an error.
- Prefix is literal. Like supports case-sensitive glob stars, question marks,
  character classes and negated classes such as `[!a-z]`. One question mark
  consumes one Unicode scalar. A leading wildcard can scan the text column.
- Chain `filter` calls for AND. Each `or_filter` starts another AND group.
  Use [Query::or] before any other predicate to start an OR group.
  For example, `filter(A).filter(B).or_filter(C).filter(D)` means
  `(A AND B) OR (C AND D)`. Each group scans its narrowest interval.
  Overlapping matches use a temporary bit per row in the current partition.
- Repeated `order_by` calls add sort keys in priority order. Ascending puts
  absent paths and containers first, then null, booleans, numbers and text. The final
  tie-breaker is the document ID in ascending string order, even when
  sorting descending. Equal values are ordered together, including any
  ties crossing the limit. The index stores ties in document ID order.
  Without ordering, traversal order may change after edits or sharding.
- A single ordered column can stream results directly, including sparse
  columns. On a shared index a tournament tree compares one candidate per
  shard to find the next hit. Other plans keep at most twice the requested
  window (offset plus limit) in candidates before reducing to the best matches.
- count respects limit. for_each visits borrowed hits and collect returns
  a vector of those hits. The ID and original JSON borrow from the index
  or read guard. No JSON tree is built during a query.

## Storage and limits

Bulk rows share one original JSON allocation. Unescaped strings use byte
offsets. Edits keep a single allocation containing the document and its ID.
Escaped indexed strings also keep their decoded text. Removing or replacing
bulk records retires their spans. Arenas of at least 64 KiB rebase the
remaining bulk spans when half their bytes are retired. This includes
duplicates discarded during import and whitespace outside documents. Smaller buffers are
released on emptying or compaction. Repacking needs temporary space for a
new buffer. A live indexed array holds a span into its original JSON.
Unlinking its postings reads just that array.

The primary hash table stores row numbers and checks full IDs on collisions.
Array keys and grouping use a separate open-addressed table with full
scalar comparisons and backward-shift deletion. Each array posting stores
up to five rows inline, then uses a sorted list or a bitmap according to
density. Counting an intersection of dense tags uses word-level AND and
population counts. Mixed lists start with the smallest set.
Each secondary column stores a typed cell per row and a sorted sequence of
64-bit entries. An entry pairs a 32-bit order hint with a 32-bit row number.
A column samples at most 31 texts. If the middle half share a long prefix,
the hint includes bytes after that prefix, reserving separate ranges for
outliers on both sides. Full values and document IDs break ties. This works even if the
common bytes end inside a UTF-8 character. Prefixes and missing lists
are rebuilt on restore.

At least half the rows must be present for a bulk column to store inverse
ranks. These cost two bytes per row for up to 65,535 present entries and
four bytes above that. Two exact filters can then test membership in the
second interval by rank. Large numeric and text columns use compact search
directories. Bounds always resolve collisions against the full values.
A column missing up to a quarter of its values keeps the missing rows in
ID order. Sparser columns share one ID order across the partition and skip
scalar rows during traversal. Bulk builds prepare these lists when needed.
Incremental indexes create them on demand. Subsequent edits update bounded
pages of row numbers. Each ID order stores four bytes per entry plus page
capacity and a small directory.

Bulk builds and snapshot loads retain a single contiguous run per column.
The first edit discards the inverse ranks and divides the run into pages
that share the original allocation. Only a modified page copies its entries.
The run is released when its last shared page is detached or removed, or
when you compact the index. Subsequent queries check the cells directly.
Compaction rebuilds the inverse ranks and restores contiguous storage.
Writes shift entries within one page. A Fenwick tree updates a logarithmic
number of page counters. Adding, removing, splitting or merging a page
rebuilds that directory in linear time in the number of pages. For very
large initial loads, use `from_json` to sort once. Indexed documents may nest
128 levels. Each bulk buffer, compacted buffer, or individual edited
document plus its key must fit in 32-bit byte offsets. Each partition uses
32-bit row numbers. This is a new API and file format.

## Snapshots

`Index::snapshot` saves the schema, live JSON, primary keys, extracted scalars
along with container spans, scalar sort orders and named composite definitions.
The reader rebuilds array postings from the saved slices and composite orders
from column cells. Positional postings and derived caches stay out of the file.
[SharedIndex::snapshot] and [Read::snapshot] export the same format, merging
sorted runs under one consistent set of read guards. A local or shared index
can restore either source. The current JIC4 format uses four checksum lanes,
narrow encodings for small integers and spans, and two-byte row numbers for
up to 65,536 rows. Earlier JIC3 caches recover container spans from JSON.
The reader accepts JIC1 and JIC2, verifying their original checksums, upgrading
the old row-number tie order and recovering containers on affected rows. `Index::from_snapshot` rebuilds the primary table
and page metadata while checking the file version, checksum, bounds and
ordering. For larger files, `Index::from_snapshot_with_workers(bytes, workers)`
can verify the checksum while reading metadata and restore the primary table
and sorted columns concurrently. Pass one worker for serial restore. Both
loaders read the same format. `Index::open_snapshot(path, workers)` reads
a file and restores it in one call. On Unix, files larger than 2 MiB can
use positional reads from one file handle, capped at eight data readers
and the specified worker limit. The directory is decoded alongside those
reads. The JIC4 checksum runs alongside table restoration, and every check
must pass before the index is returned. Other platforms read sequentially. Use trusted
snapshots from this library. The corruption check does
not authenticate a file or verify that cached cells correspond to the JSON.
Use `Index::from_json` for outside inputs.

```rust
use json_index_codex::Index;

let mut index = Index::new(["*"])?;
index.insert("seven", "7")?;
let bytes = index.snapshot()?; // Can be stored with std::fs::write.
let reopened = Index::from_snapshot(bytes)?;
assert_eq!(reopened.get("seven").unwrap().json, "7");
# Ok::<(), json_index_codex::Error>(())
```

## Run

```sh
cargo test --locked
cargo clippy --all-targets -- -D warnings
cargo bench --bench throughput
cargo run --release --example movies -- sample/movies.json 4
python3 tools/race.py sample/movies.json --parallel-open --workers 8
cargo run --release --example skew
cargo run --release --example verbs
cargo run --release --example mixed
cargo run --release --example round3
```

See `BENCHMARKS.md` for measured results, the baseline and reproducibility details.
