//! [`ConcurrentIndexBuilder`] and fluent query entry points for [`ConcurrentIndex`].

use crate::build::{CompositeSpec, validate_extension_specs};
use crate::error::{Error, Result};
use crate::extract::validate_field_path;
use crate::format::FieldType;
use crate::memtable::{CompositeIndexSpec, MemTableFieldSpec};
use crate::query::{Op, Order, QueryValue};
use crate::Index;

use super::mvcc::{DEFAULT_FLUSH_THRESHOLD_BYTES, DEFAULT_FLUSH_THRESHOLD_DOCS};
use super::query::ConcurrentQuery;
use super::store::ConcurrentIndex;

// ConcurrentIndexBuilder
// ============================================================================

/// Builder for configuring and constructing a [`ConcurrentIndex`].
#[derive(Debug, Clone)]
pub struct ConcurrentIndexBuilder {
    fields: Vec<MemTableFieldSpec>,
    composites: Vec<CompositeIndexSpec>,
    fulltext_fields: Vec<String>,
    flush_threshold_docs: usize,
    flush_threshold_bytes: usize,
}

impl Default for ConcurrentIndexBuilder {
    fn default() -> Self {
        Self::new()
    }
}

impl ConcurrentIndexBuilder {
    /// Creates a new [`ConcurrentIndexBuilder`] with default flush thresholds.
    #[inline]
    pub fn new() -> Self {
        Self {
            fields: Vec::new(),
            composites: Vec::new(),
            fulltext_fields: Vec::new(),
            flush_threshold_docs: DEFAULT_FLUSH_THRESHOLD_DOCS,
            flush_threshold_bytes: DEFAULT_FLUSH_THRESHOLD_BYTES,
        }
    }

    /// Registers a field path to index (supporting nested dot-paths and JSON arrays).
    #[inline]
    pub fn field(mut self, path: impl Into<String>) -> Self {
        self.fields.push(MemTableFieldSpec::auto(path));
        self
    }

    /// Registers multiple field paths to index with automatic type inference.
    pub fn fields<I, S>(mut self, paths: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        for p in paths {
            self.fields.push(MemTableFieldSpec::auto(p));
        }
        self
    }

    /// Registers a field path with an explicit [`FieldType`].
    #[inline]
    pub fn typed_field(mut self, path: impl Into<String>, field_type: FieldType) -> Self {
        self.fields.push(MemTableFieldSpec::typed(path, field_type));
        self
    }

    /// Registers a named multi-column composite index `(col_0, col_1, ...)` for
    /// prefix reuse, single-range `EQ + range` pushdown, and `ORDER BY` pushdown
    /// across both live `MemTable`s and flushed/compacted `JIDX0005` SSTables.
    pub fn composite_index<I, S>(mut self, name: impl Into<String>, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.composites.push(CompositeIndexSpec {
            name: name.into(),
            fields: fields.into_iter().map(Into::into).collect(),
        });
        self
    }

    /// Registers a text field path for live positional full-text inverted indexing
    /// (`match_all`, `match_any`, `match_phrase`, and corpus-wide Okapi `search_bm25`).
    #[inline]
    pub fn fulltext_field(mut self, path: impl Into<String>) -> Self {
        self.fulltext_fields.push(path.into());
        self
    }

    /// Registers multiple text field paths for live positional full-text indexing.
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

    /// Sets the document-count threshold across active stripes that triggers an
    /// automatic background-safe [`ConcurrentIndex::flush`].
    #[inline]
    pub fn flush_threshold_docs(mut self, docs: usize) -> Self {
        self.flush_threshold_docs = docs.max(1);
        self
    }

    /// Sets the approximate byte-size threshold across active stripes that
    /// triggers an automatic [`ConcurrentIndex::flush`].
    #[inline]
    pub fn flush_threshold_bytes(mut self, bytes: usize) -> Self {
        self.flush_threshold_bytes = bytes.max(1);
        self
    }

    /// Builds an empty [`ConcurrentIndex`] ready for concurrent reads and writes.
    ///
    /// # Errors
    /// Returns [`Error::InvalidSchema`] if any field path, composite index, or
    /// full-text field is empty, malformed, or duplicated.
    pub fn build(&self) -> Result<ConcurrentIndex> {
        validate_all_specs(&self.fields, &self.composites, &self.fulltext_fields)?;
        ConcurrentIndex::from_parts(
            self.fields.clone(),
            self.composites.clone(),
            self.fulltext_fields.clone(),
            None,
            self.flush_threshold_docs,
            self.flush_threshold_bytes,
        )
    }

    /// Bulk-ingests raw JSON bytes (JSON array or NDJSON) straight into an
    /// immutable L0 `JIDX0005` SSTable segment and wraps it in a live [`ConcurrentIndex`].
    ///
    /// # Errors
    /// Returns [`Error::InvalidJson`], [`Error::InvalidSchema`], or [`Error::TypeMismatch`].
    pub fn from_json(&self, raw_bytes: &[u8]) -> Result<ConcurrentIndex> {
        validate_all_specs(&self.fields, &self.composites, &self.fulltext_fields)?;
        let index = build_initial_sstable(
            &self.fields,
            &self.composites,
            &self.fulltext_fields,
            raw_bytes,
        )?;
        ConcurrentIndex::from_parts(
            self.fields.clone(),
            self.composites.clone(),
            self.fulltext_fields.clone(),
            Some(index),
            self.flush_threshold_docs,
            self.flush_threshold_bytes,
        )
    }
}

pub(super) fn build_initial_sstable(
    field_specs: &[MemTableFieldSpec],
    composites: &[CompositeIndexSpec],
    fulltext_fields: &[String],
    raw_bytes: &[u8],
) -> Result<Index> {
    let mut builder = Index::builder();
    for spec in field_specs {
        builder = match spec.explicit_type {
            Some(ft) => builder.typed_field(spec.path.clone(), ft),
            None => builder.field(spec.path.clone()),
        };
    }
    for comp in composites {
        builder = builder.composite_index(comp.name.clone(), comp.fields.clone());
    }
    for ft in fulltext_fields {
        builder = builder.fulltext_field(ft.clone());
    }
    builder.from_json_bytes(raw_bytes.to_vec())
}

fn validate_all_specs(
    specs: &[MemTableFieldSpec],
    composites: &[CompositeIndexSpec],
    fulltext_fields: &[String],
) -> Result<()> {
    let mut paths: Vec<&str> = Vec::with_capacity(specs.len());
    for s in specs {
        validate_field_path(&s.path)?;
        paths.push(s.path.as_str());
    }
    paths.sort_unstable();
    for pair in paths.windows(2) {
        if pair[0] == pair[1] {
            return Err(Error::InvalidSchema(format!(
                "duplicate indexed field '{}'",
                pair[0]
            )));
        }
    }
    let build_comps: Vec<CompositeSpec> = composites
        .iter()
        .map(|c| CompositeSpec {
            name: c.name.clone(),
            fields: c.fields.clone(),
        })
        .collect();
    validate_extension_specs(&build_comps, fulltext_fields)?;
    Ok(())
}


impl ConcurrentIndex {
    // Fluent Query Entry Points (100% Symmetric with `Index` & `Snapshot`)
    // ------------------------------------------------------------------------

    /// Starts a [`ConcurrentQuery`] matching documents where `field <op> value`.
    #[inline]
    pub fn find<'v>(
        &self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.find(field, op, value).into_owned()
    }

    /// Shorthand for `self.find(field, Op::Eq, value)`.
    #[inline]
    pub fn eq<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> ConcurrentQuery {
        self.find(field, Op::Eq, value)
    }

    /// Shorthand for `self.find(field, Op::Ne, value)`.
    #[inline]
    pub fn ne<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> ConcurrentQuery {
        self.find(field, Op::Ne, value)
    }

    /// Starts a [`ConcurrentQuery`] matching `NOT (field <op> value)`.
    #[inline]
    pub fn not<'v>(
        &self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.not(field, op, value).into_owned()
    }

    /// Shorthand for `self.find(field, Op::Lt, value)`.
    #[inline]
    pub fn lt<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> ConcurrentQuery {
        self.find(field, Op::Lt, value)
    }

    /// Shorthand for `self.find(field, Op::Lte, value)`.
    #[inline]
    pub fn lte<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> ConcurrentQuery {
        self.find(field, Op::Lte, value)
    }

    /// Shorthand for `self.find(field, Op::Gt, value)`.
    #[inline]
    pub fn gt<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> ConcurrentQuery {
        self.find(field, Op::Gt, value)
    }

    /// Shorthand for `self.find(field, Op::Gte, value)`.
    #[inline]
    pub fn gte<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> ConcurrentQuery {
        self.find(field, Op::Gte, value)
    }

    /// Starts a [`ConcurrentQuery`] matching `low <= field <= high` (inclusive).
    #[inline]
    pub fn between<'v1, 'v2>(
        &self,
        field: &str,
        low: impl Into<QueryValue<'v1>>,
        high: impl Into<QueryValue<'v2>>,
    ) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.between(field, low, high).into_owned()
    }

    /// Shorthand for case-sensitive glob matching (`*` / `?`).
    #[inline]
    pub fn like(&self, field: &str, pattern: &str) -> ConcurrentQuery {
        self.find(field, Op::Like, pattern)
    }

    /// Shorthand for case-insensitive glob matching (`ILIKE`).
    #[inline]
    pub fn ilike(&self, field: &str, pattern: &str) -> ConcurrentQuery {
        self.find(field, Op::ILike, pattern)
    }

    /// Shorthand for case-sensitive substring containment (`CONTAINS`).
    #[inline]
    pub fn contains(&self, field: &str, needle: &str) -> ConcurrentQuery {
        self.find(field, Op::Contains, needle)
    }

    /// Starts a [`ConcurrentQuery`] matching documents where `field IN (values)`.
    #[inline]
    pub fn in_values<'v, I, V>(&self, field: &str, values: I) -> ConcurrentQuery
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let snap = self.snapshot();
        snap.in_values(field, values).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching present non-null documents where `field NOT IN (values)`.
    #[inline]
    pub fn not_in<'v, I, V>(&self, field: &str, values: I) -> ConcurrentQuery
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let snap = self.snapshot();
        snap.not_in(field, values).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching documents where `field` is present and non-null (`EXISTS`).
    #[inline]
    pub fn exists(&self, field: &str) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.exists(field).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching documents where `field` is explicitly JSON `null` (`IS_NULL`).
    #[inline]
    pub fn is_null(&self, field: &str) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.is_null(field).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching documents that omit `field` entirely (`IS_MISSING`).
    #[inline]
    pub fn is_missing(&self, field: &str) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.is_missing(field).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching documents whose array field contains `value`.
    #[inline]
    pub fn array_contains<'v>(
        &self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> ConcurrentQuery {
        self.find(field, Op::ArrayContains, value)
    }

    /// Starts a [`ConcurrentQuery`] matching documents whose array field contains EVERY value in `values`.
    #[inline]
    pub fn array_contains_all<'v, I, V>(&self, field: &str, values: I) -> ConcurrentQuery
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let snap = self.snapshot();
        snap.array_contains_all(field, values).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching all currently visible documents.
    #[inline]
    pub fn all(&self) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.all().into_owned()
    }

    /// Starts a [`ConcurrentQuery`] over all currently visible documents ordered by `field`.
    #[inline]
    pub fn order_by(&self, field: &str, order: Order) -> ConcurrentQuery {
        let snap = self.snapshot();
        snap.order_by(field, order).into_owned()
    }
}

