//! `json_indexer_v2` — a zero-dependency, `#![deny(unsafe_code)]`, zero-copy
//! flat-SSTable JSON indexing and query engine written in pure Rust (`std` only).
//!
//! # Architecture Overview
//!
//! 1. **Parallel SIMD/SWAR Structural Scanning**: Splits raw JSON arrays or NDJSON
//!    across CPU cores via [`std::thread::scope`] and 64-byte ARM64 NEON SIMD
//!    (with 100% safe 64-bit SWAR fallback on other targets) using dynamic
//!    `AtomicUsize` work-stealing.
//! 2. **Strict RFC 8259 Selective Extraction**: Compiles requested dot-paths
//!    into a `PathTrie` and strictly validates every object, array, escape,
//!    UTF-16 surrogate pair, number, and UTF-8 sequence while extracting scalars,
//!    multi-valued arrays, and 3-state presence (`missing` vs `null` vs `present`).
//! 3. **Flat Zero-Copy `JIDX0004` SSTable Storage**: Sorts columns via
//!    single-allocation adaptive MSB radix sort with dynamic LPT work-stealing
//!    and writes 8-byte aligned Struct-of-Arrays (SoA) column tables with
//!    `prefix8` inline string prefixes, `RawRef` zero-copy long strings, dense
//!    $O(1)$ inverse rank arrays, optional 3-state presence bitmaps, multi-valued
//!    array support, and a parallel 64-bit full-file integrity checksum.
//! 4. **Symmetric Query Engine (`Index` & `ConcurrentIndex` / `Snapshot`)**:
//!    Supports `eq`, `ne`, `not`, `lt`, `lte`, `gt`, `gte`, `between`, `like`,
//!    `ilike`, `contains`, `in_values`, `not_in`, `exists`, `is_missing`,
//!    `is_null`, `array_contains`, `array_contains_all`, compound `and`/`or`,
//!    deterministic `order_by` (`NULLS LAST`, tie-broken by `doc_id ASC`),
//!    `offset`, `limit`, $O(\log N)$ keyset pagination (`after` / `next_cursor`),
//!    zero-JSON-materialization pushdown aggregations (`min`/`max`/`sum`/`avg`/
//!    `stats`), `group_by`, and structured `explain() -> QueryPlan`.
//!
//! # Quick Example
//!
//! ```rust
//! use json_indexer_v2::{Index, Op, Order};
//!
//! let json = r#"[
//!     {"id": "1", "title": "Jumanji", "release_date": 818985600, "tags": ["adventure", "family"]},
//!     {"id": "2", "title": "Jumanji: Welcome to the Jungle", "release_date": 1512777600, "tags": ["adventure", "comedy"]},
//!     {"id": "3", "title": "Shazam!", "release_date": 1553299200, "tags": ["action", "comedy"]}
//! ]"#;
//!
//! let index = Index::builder()
//!     .fields(["title", "release_date", "tags"])
//!     .from_json(json)
//!     .unwrap();
//!
//! let titles: Vec<&str> = index
//!     .ilike("title", "jumanji*")
//!     .and_array_contains("tags", "adventure")
//!     .order_by("release_date", Order::Desc)
//!     .str_docs();
//!
//! assert_eq!(titles.len(), 2);
//! assert!(titles[0].contains("Welcome to the Jungle"));
//! ```

#![deny(unsafe_code)]
#![deny(missing_docs)]

pub(crate) mod build;
pub(crate) mod catalog;
pub(crate) mod concurrent;
pub(crate) mod ds;
pub(crate) mod error;
pub(crate) mod extract;
pub(crate) mod format;
pub(crate) mod fulltext;
pub(crate) mod memtable;
pub(crate) mod num;
pub(crate) mod query;
pub(crate) mod scanner;
pub(crate) mod set_ops;

use std::fs::File;
use std::io::{BufWriter, Write};
use std::path::Path;

use crate::build::{
    CompositeSpec, FieldSpec, build_split_string, build_unified_from_owned_docs,
    validate_extension_specs, validate_field_specs,
};
use crate::format::{
    FieldRecord, HeaderInfo, SstableView, split_unified_bytes, stream_unified_parts,
};
use crate::query::eval_ops::PresenceKind;
use crate::query::fulltext::{FullTextMode, run_bm25_search};

pub use crate::build::BuildTimings;
pub use crate::catalog::IndexCatalog;
pub use crate::concurrent::{
    ACTIVE_SHARDS, ConcurrentGroupBy, ConcurrentIndex, ConcurrentIndexBuilder, ConcurrentQuery,
    DEFAULT_FLUSH_THRESHOLD_BYTES, DEFAULT_FLUSH_THRESHOLD_DOCS, Snapshot, SnapshotGroupBy,
    SnapshotQuery,
};
pub use crate::error::{Error, Result};
pub use crate::format::{FieldId, FieldType};
pub use crate::query::{
    AggValue, Cursor, CursorKind, FieldStats, GroupByQuery, GroupCount, GroupKey, GroupStats, Op,
    Order, OrderPlan, OrderStrategy, OwnedScoredHit, PlanStep, PlanStrategy, ProjectedRow,
    ProjectedValue, ProjectionPlan, ProjectionStrategy, Query, QueryPlan, QueryValue, ScoredHit,
    SegmentPlan,
};

/// Builder for constructing a static [`Index`] from raw JSON or incremental documents.
///
/// Field types are inferred automatically from observed values (`Int` promotes
/// to `Float` when mixed, arrays set the column's multi-value flag), or pinned
/// explicitly with [`IndexBuilder::typed_field`].
#[derive(Debug, Default, Clone)]
pub struct IndexBuilder {
    fields: Vec<FieldSpec>,
    composites: Vec<CompositeSpec>,
    fulltext_fields: Vec<String>,
    docs: Vec<Vec<u8>>,
    threads: Option<usize>,
}

impl IndexBuilder {
    /// Creates an empty [`IndexBuilder`] with no indexed fields yet.
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a field path to index (supporting nested dot-paths like
    /// `"meta.rating"` and multi-valued JSON arrays like `"tags"`).
    ///
    /// The field's [`FieldType`] is inferred automatically from observed values.
    #[inline]
    pub fn field(mut self, path: impl Into<String>) -> Self {
        self.fields.push(FieldSpec {
            path: path.into(),
            explicit_type: None,
        });
        self
    }

    /// Registers multiple field paths to index with automatic type inference.
    ///
    /// ```rust
    /// use json_indexer_v2::Index;
    ///
    /// let index = Index::builder()
    ///     .fields(["id", "title", "release_date"])
    ///     .from_json(r#"[{"id":"1","title":"Jumanji","release_date":818985600}]"#)
    ///     .unwrap();
    /// assert_eq!(index.doc_count(), 1);
    /// ```
    pub fn fields<I, S>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for p in paths {
            self.fields.push(FieldSpec {
                path: p.into(),
                explicit_type: None,
            });
        }
        self
    }

    /// Registers a field path with an explicit [`FieldType`].
    #[inline]
    pub fn typed_field(mut self, path: impl Into<String>, field_type: FieldType) -> Self {
        self.fields.push(FieldSpec {
            path: path.into(),
            explicit_type: Some(field_type),
        });
        self
    }

    /// Registers a named multi-column composite index `(col_0, col_1, ...)` for
    /// prefix reuse, single-range `EQ + range` pushdown, and `ORDER BY` pushdown.
    pub fn composite_index<I, S>(mut self, name: impl Into<String>, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.composites.push(CompositeSpec {
            name: name.into(),
            fields: fields.into_iter().map(Into::into).collect(),
        });
        self
    }

    /// Registers a text field path for positional full-text inverted indexing
    /// (`match_all`, `match_any`, `match_phrase`, and Okapi `search_bm25`).
    #[inline]
    pub fn fulltext_field(mut self, path: impl Into<String>) -> Self {
        self.fulltext_fields.push(path.into());
        self
    }

    /// Registers multiple text field paths for full-text inverted indexing.
    pub fn fulltext_fields<I, S>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for p in paths {
            self.fulltext_fields.push(p.into());
        }
        self
    }

    /// Overrides the worker thread count used for parallel scanning, extraction,
    /// sorting, and SSTable serialization (`1` forces the single-threaded path).
    #[inline]
    pub fn threads(mut self, num_threads: usize) -> Self {
        self.threads = Some(num_threads.max(1));
        self
    }

    /// Queues one raw JSON object byte slice for incremental [`IndexBuilder::build`].
    #[inline]
    pub fn insert_raw(&mut self, json_bytes: &[u8]) -> &mut Self {
        self.docs.push(json_bytes.to_vec());
        self
    }

    /// Queues one JSON object string slice for incremental [`IndexBuilder::build`].
    #[inline]
    pub fn insert_str(&mut self, json: &str) -> &mut Self {
        self.insert_raw(json.as_bytes())
    }

    /// Builds an [`Index`] from a borrowed UTF-8 JSON string (JSON array
    /// `[ {...}, ... ]` or NDJSON `{...}\n{...}`).
    ///
    /// Strictly validates RFC 8259 syntax on every object, array, escape, and number.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidJson`], [`Error::InvalidSchema`], or
    /// [`Error::TypeMismatch`] on invalid input.
    pub fn from_json(&self, json: &str) -> Result<Index> {
        self.from_json_owned(json.to_owned())
    }

    /// Identical to [`IndexBuilder::from_json`], also returning per-stage [`BuildTimings`].
    pub fn from_json_profiled(&self, json: &str) -> Result<(Index, BuildTimings)> {
        self.from_json_owned_profiled(json.to_owned())
    }

    /// Zero-copy bulk JSON ingest taking ownership of an already-validated UTF-8
    /// `String` (for example from [`std::fs::read_to_string`]).
    ///
    /// Retains `raw_json` directly as the index's pre-validated UTF-8 document
    /// buffer with zero copying and zero redundant UTF-8 rescanning.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidJson`], [`Error::InvalidSchema`], or
    /// [`Error::TypeMismatch`] on invalid input.
    pub fn from_json_owned(&self, raw_json: String) -> Result<Index> {
        let (index, _) = self.from_json_owned_profiled(raw_json)?;
        Ok(index)
    }

    /// Identical to [`IndexBuilder::from_json_owned`], also returning per-stage [`BuildTimings`].
    pub fn from_json_owned_profiled(&self, raw_json: String) -> Result<(Index, BuildTimings)> {
        validate_field_specs(&self.fields)?;
        validate_extension_specs(&self.composites, &self.fulltext_fields)?;
        let parts = build_split_string(
            &self.fields,
            &self.composites,
            &self.fulltext_fields,
            raw_json,
            self.resolved_threads(),
        )?;
        Ok((
            Index {
                raw_docs: parts.raw_docs,
                tables: parts.tables,
                header: parts.header,
                fields: parts.fields,
            },
            parts.timings,
        ))
    }

    /// Zero-copy bulk JSON ingest taking ownership of raw bytes (`Vec<u8>`),
    /// validating UTF-8 once in-place without copying.
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidJson`] if `raw_bytes` is not valid UTF-8 or
    /// violates RFC 8259, or [`Error::InvalidSchema`] / [`Error::TypeMismatch`].
    pub fn from_json_bytes(&self, raw_bytes: Vec<u8>) -> Result<Index> {
        let raw_json = String::from_utf8(raw_bytes)
            .map_err(|e| Error::InvalidJson(format!("invalid UTF-8 in JSON input: {e}")))?;
        self.from_json_owned(raw_json)
    }

    /// Builds an [`Index`] from all documents queued via [`IndexBuilder::insert_raw`]
    /// and [`IndexBuilder::insert_str`].
    ///
    /// # Errors
    ///
    /// Returns [`Error::InvalidJson`], [`Error::InvalidSchema`], or
    /// [`Error::TypeMismatch`] on malformed documents or schema conflicts.
    pub fn build(&self) -> Result<Index> {
        validate_field_specs(&self.fields)?;
        validate_extension_specs(&self.composites, &self.fulltext_fields)?;
        let (unified, _) = build_unified_from_owned_docs(
            &self.fields,
            &self.composites,
            &self.fulltext_fields,
            &self.docs,
            self.resolved_threads(),
        )?;
        Index::from_bytes(unified)
    }

    #[inline]
    fn resolved_threads(&self) -> usize {
        self.threads.unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        })
    }
}

/// An immutable, zero-copy flat `JIDX0004` SSTable JSON index.
///
/// Both [`IndexBuilder::from_json_owned`] and [`Index::open`] / [`Index::from_bytes`]
/// produce the exact same split in-memory representation (`raw_docs: String` +
/// 8-byte aligned `tables: Vec<u8>`), so [`Index::doc_str`] and [`Query::str_docs`]
/// return zero-copy `&str` slices in $O(1)$ without re-validating UTF-8.
#[derive(Debug, Clone)]
pub struct Index {
    raw_docs: String,
    tables: Vec<u8>,
    header: HeaderInfo,
    fields: Vec<FieldRecord>,
}

impl Index {
    /// Returns a new [`IndexBuilder`] for configuring indexed fields and ingesting JSON.
    #[inline]
    pub fn builder() -> IndexBuilder {
        IndexBuilder::new()
    }

    /// Validates a unified `JIDX0004` SSTable byte buffer (including its parallel
    /// 64-bit full-file integrity checksum, UTF-8 `raw_docs`, doc spans, and field
    /// directory) and splits off the compact `tables` section without copying `raw_docs`.
    ///
    /// # Errors
    ///
    /// Returns [`Error::CorruptedChecksum`] on any bit flip or
    /// [`Error::InvalidFormat`] on malformed headers, alignment, or bounds.
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self> {
        let (raw_docs, tables, header, fields) = split_unified_bytes(bytes)?;
        Ok(Self {
            raw_docs,
            tables,
            header,
            fields,
        })
    }

    /// Streams the index to `path` as a single `JIDX0004` SSTable file with a
    /// full-file 64-bit integrity checksum without allocating a duplicate unified
    /// buffer in RAM.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`] if creating or writing the file fails.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        let file = File::create(path)?;
        let mut writer = BufWriter::with_capacity(64 * 1024, file);
        stream_unified_parts(&self.raw_docs, &self.tables, &mut writer)?;
        writer.flush()?;
        Ok(())
    }

    /// Reads a `JIDX0004` SSTable file from `path`, verifies its full-file 64-bit
    /// integrity checksum and UTF-8 `raw_docs` once in-place, and validates all
    /// doc spans and field tables.
    ///
    /// # Errors
    ///
    /// Returns [`Error::Io`], [`Error::CorruptedChecksum`], or [`Error::InvalidFormat`].
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let bytes = std::fs::read(path.as_ref())?;
        Self::from_bytes(bytes)
    }

    /// Serializes this index into a unified single-buffer `JIDX0004` SSTable
    /// `Vec<u8>` (including the 64-bit full-file integrity checksum footer).
    pub fn to_bytes(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.raw_docs.len() + self.tables.len() + 128);
        stream_unified_parts(&self.raw_docs, &self.tables, &mut out)
            .expect("writing unified SSTable to Vec cannot fail");
        out
    }

    /// Returns total backing byte storage held in memory (`raw_docs.len() + tables.len()`).
    #[inline]
    pub fn memory_bytes(&self) -> usize {
        self.raw_docs.len() + self.tables.len()
    }

    /// Returns the pre-validated UTF-8 raw JSON source backing this index.
    #[inline]
    pub fn raw_source(&self) -> &str {
        &self.raw_docs
    }

    #[inline]
    pub(crate) fn view(&self) -> SstableView<'_> {
        SstableView::from_validated(&self.raw_docs, &self.tables, self.header, &self.fields)
    }

    /// Returns the total number of indexed documents.
    #[inline]
    pub const fn doc_count(&self) -> u32 {
        self.header.doc_count
    }

    /// Returns the names of all indexed fields in directory order.
    pub fn field_names(&self) -> Vec<&str> {
        self.view().field_names().collect()
    }

    /// Returns the names of all composite multi-column indexes stored in this index.
    pub fn composite_names(&self) -> Vec<&str> {
        self.view().composite_names()
    }

    /// Returns the field paths that have embedded full-text inverted indexes.
    pub fn fulltext_fields(&self) -> Vec<&str> {
        self.view().fulltext_fields()
    }

    /// Resolves a field name to its opaque $O(1)$ [`FieldId`], if indexed.
    #[inline]
    pub fn field_id(&self, name: &str) -> Option<FieldId> {
        self.view().field_id(name)
    }

    /// Returns the indexed [`FieldType`] of `field`, if present.
    #[inline]
    pub fn field_type(&self, field: &str) -> Option<FieldType> {
        self.view().field_type(field)
    }

    /// Returns `true` if `field` is indexed as a multi-valued JSON array column.
    #[inline]
    pub fn field_is_multivalue(&self, field: &str) -> bool {
        self.view()
            .field_id(field)
            .and_then(|id| self.view().field_is_multivalue_by_id(id))
            .unwrap_or(false)
    }

    /// Returns the raw JSON bytes of `doc_id` in $O(1)$ time with zero copying.
    #[inline]
    pub fn doc_raw(&self, doc_id: u32) -> Option<&[u8]> {
        self.view().doc_bytes(doc_id)
    }

    /// Returns the raw JSON UTF-8 string slice of `doc_id` in $O(1)$ time with
    /// zero copying and zero UTF-8 re-validation.
    #[inline]
    pub fn doc_str(&self, doc_id: u32) -> Option<&str> {
        self.view().doc_str(doc_id)
    }

    // ------------------------------------------------------------------------
    // Query Entry Points (100% Symmetric with `ConcurrentIndex` / `Snapshot`)
    // ------------------------------------------------------------------------

    /// Starts a [`Query`] matching documents where `field <op> value`.
    #[inline]
    pub fn find<'a, 'v>(
        &'a self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> Query<'a> {
        Query::from_predicate(self.view(), field, op, value.into())
    }

    /// Starts a [`Query`] matching `field <op> value` using a pre-resolved [`FieldId`].
    #[inline]
    pub fn find_by<'a, 'v>(
        &'a self,
        field: FieldId,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> Query<'a> {
        Query::from_predicate_by_id(self.view(), field, op, value.into())
    }

    /// Shorthand for `self.find(field, Op::Eq, value)`.
    #[inline]
    pub fn eq<'a, 'v>(&'a self, field: &str, value: impl Into<QueryValue<'v>>) -> Query<'a> {
        self.find(field, Op::Eq, value)
    }

    /// Shorthand for `self.find(field, Op::Ne, value)` (present non-null values `!= value`).
    #[inline]
    pub fn ne<'a, 'v>(&'a self, field: &str, value: impl Into<QueryValue<'v>>) -> Query<'a> {
        self.find(field, Op::Ne, value)
    }

    /// Starts a [`Query`] matching `NOT (field <op> value)` via index complement
    /// over present non-null documents.
    #[inline]
    pub fn not<'a, 'v>(
        &'a self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> Query<'a> {
        Query::from_not(self.view(), field, op, value.into())
    }

    /// Shorthand for `self.find(field, Op::Lt, value)`.
    #[inline]
    pub fn lt<'a, 'v>(&'a self, field: &str, value: impl Into<QueryValue<'v>>) -> Query<'a> {
        self.find(field, Op::Lt, value)
    }

    /// Shorthand for `self.find(field, Op::Lte, value)`.
    #[inline]
    pub fn lte<'a, 'v>(&'a self, field: &str, value: impl Into<QueryValue<'v>>) -> Query<'a> {
        self.find(field, Op::Lte, value)
    }

    /// Shorthand for `self.find(field, Op::Gt, value)`.
    #[inline]
    pub fn gt<'a, 'v>(&'a self, field: &str, value: impl Into<QueryValue<'v>>) -> Query<'a> {
        self.find(field, Op::Gt, value)
    }

    /// Shorthand for `self.find(field, Op::Gte, value)`.
    #[inline]
    pub fn gte<'a, 'v>(&'a self, field: &str, value: impl Into<QueryValue<'v>>) -> Query<'a> {
        self.find(field, Op::Gte, value)
    }

    /// Starts a [`Query`] matching `low <= field <= high` (inclusive).
    #[inline]
    pub fn between<'a, 'v1, 'v2>(
        &'a self,
        field: &str,
        low: impl Into<QueryValue<'v1>>,
        high: impl Into<QueryValue<'v2>>,
    ) -> Query<'a> {
        Query::from_between(self.view(), field, low.into(), high.into())
    }

    /// Shorthand for case-sensitive glob matching (`*` = 0+ chars, `?` = 1 char).
    #[inline]
    pub fn like<'a>(&'a self, field: &str, pattern: &str) -> Query<'a> {
        self.find(field, Op::Like, pattern)
    }

    /// Shorthand for case-insensitive glob matching (accelerated via multi-branch `prefix8`).
    #[inline]
    pub fn ilike<'a>(&'a self, field: &str, pattern: &str) -> Query<'a> {
        self.find(field, Op::ILike, pattern)
    }

    /// Shorthand for case-sensitive substring containment (`CONTAINS`).
    #[inline]
    pub fn contains<'a>(&'a self, field: &str, needle: &str) -> Query<'a> {
        self.find(field, Op::Contains, needle)
    }

    /// Starts a [`Query`] matching documents where `field` equals any value in `values` (`IN`).
    pub fn in_values<'a, 'v, I, V>(&'a self, field: &str, values: I) -> Query<'a>
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        Query::from_in_list(self.view(), field, &vals, false)
    }

    /// Starts a [`Query`] matching present non-null documents where `field` is
    /// not in `values` (`NOT IN`).
    pub fn not_in<'a, 'v, I, V>(&'a self, field: &str, values: I) -> Query<'a>
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        Query::from_in_list(self.view(), field, &vals, true)
    }

    /// Starts a [`Query`] matching documents where `field` is present and non-null (`EXISTS`).
    #[inline]
    pub fn exists<'a>(&'a self, field: &str) -> Query<'a> {
        Query::from_presence(self.view(), field, PresenceKind::Exists)
    }

    /// Starts a [`Query`] matching documents where `field` is explicitly JSON `null` (`IS_NULL`).
    #[inline]
    pub fn is_null<'a>(&'a self, field: &str) -> Query<'a> {
        Query::from_presence(self.view(), field, PresenceKind::IsNull)
    }

    /// Starts a [`Query`] matching documents that omit `field` entirely (`IS_MISSING`).
    #[inline]
    pub fn is_missing<'a>(&'a self, field: &str) -> Query<'a> {
        Query::from_presence(self.view(), field, PresenceKind::IsMissing)
    }

    /// Starts a [`Query`] matching documents whose array field contains `value`.
    #[inline]
    pub fn array_contains<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> Query<'a> {
        self.find(field, Op::ArrayContains, value)
    }

    /// Starts a [`Query`] matching documents whose array field contains EVERY value in `values`.
    pub fn array_contains_all<'a, 'v, I, V>(&'a self, field: &str, values: I) -> Query<'a>
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        Query::from_array_contains_all(self.view(), field, &vals)
    }

    /// Starts a [`Query`] matching all documents in the index.
    #[inline]
    pub fn all(&self) -> Query<'_> {
        Query::all(self.view())
    }

    /// Starts a [`Query`] over all documents ordered by `field` (`NULLS LAST`,
    /// deterministic `(key <dir>, doc_id ASC)` tie-breaking).
    #[inline]
    pub fn order_by(&self, field: &str, order: Order) -> Query<'_> {
        self.all().order_by(field, order)
    }

    /// Starts a [`Query`] over all documents ordered by a pre-resolved [`FieldId`].
    #[inline]
    pub fn order_by_id(&self, field: FieldId, order: Order) -> Query<'_> {
        self.all().order_by_id(field, order)
    }

    /// Starts a [`Query`] matching documents whose full-text `field` contains
    /// every unique token in `query` (`AND`).
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn match_all(&self, field: &str, query: &str) -> Result<Query<'_>> {
        Query::from_fulltext(self.view(), field, FullTextMode::All, query)
    }

    /// Starts a [`Query`] matching documents whose full-text `field` contains
    /// at least one token in `query` (`OR`).
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn match_any(&self, field: &str, query: &str) -> Result<Query<'_>> {
        Query::from_fulltext(self.view(), field, FullTextMode::Any, query)
    }

    /// Starts a [`Query`] matching documents whose full-text `field` contains
    /// the exact adjacent token sequence in `phrase`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn match_phrase(&self, field: &str, phrase: &str) -> Result<Query<'_>> {
        Query::from_fulltext(self.view(), field, FullTextMode::Phrase, phrase)
    }

    /// Runs Okapi BM25 relevance ranking over full-text `field`, returning at
    /// most `limit` hits ordered by `(score DESC, doc_id ASC)`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn search_bm25(&self, field: &str, query: &str, limit: usize) -> Result<Vec<ScoredHit<'_>>> {
        run_bm25_search(&self.view(), field, query, limit, None)
    }
}
