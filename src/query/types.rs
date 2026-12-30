//! Shared public query types (`Op`, `Order`, `QueryValue`, `Cursor`,
//! `AggValue`, `FieldStats`, `GroupKey`, `GroupCount`, `GroupStats`, and
//! `QueryPlan`) used symmetrically by [`crate::Index`] and
//! [`crate::ConcurrentIndex`] / [`crate::Snapshot`].

use std::borrow::Cow;
use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};

use crate::num::{cmp_int_float, encode_f64};

/// Comparison and matching operators supported by [`crate::Index::find`],
/// [`crate::Query::and`], [`crate::Query::or`], and [`crate::ConcurrentIndex::find`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Op {
    /// Exact equality (`=`).
    Eq,
    /// Inequality (`!=`) among present non-null values (missing/null excluded).
    Ne,
    /// Strictly less than (`<`).
    Lt,
    /// Less than or equal (`<=`).
    Lte,
    /// Strictly greater than (`>`).
    Gt,
    /// Greater than or equal (`>=`).
    Gte,
    /// Case-sensitive glob match (`*` = 0+ chars, `?` = 1 char).
    Like,
    /// Case-insensitive glob match (`*` = 0+ chars, `?` = 1 char).
    ILike,
    /// Case-sensitive substring containment.
    Contains,
    /// Multi-valued array membership (document array contains the target element).
    ArrayContains,
}

impl fmt::Display for Op {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Eq => f.write_str("="),
            Self::Ne => f.write_str("!="),
            Self::Lt => f.write_str("<"),
            Self::Lte => f.write_str("<="),
            Self::Gt => f.write_str(">"),
            Self::Gte => f.write_str(">="),
            Self::Like => f.write_str("LIKE"),
            Self::ILike => f.write_str("ILIKE"),
            Self::Contains => f.write_str("CONTAINS"),
            Self::ArrayContains => f.write_str("ARRAY_CONTAINS"),
        }
    }
}

/// Sort direction for [`crate::Query::order_by`] and [`crate::Index::order_by`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Order {
    /// Ascending order (smallest values first; equal keys ordered by `doc_id ASC`).
    Asc,
    /// Descending order (largest values first; equal keys ordered by `doc_id ASC`).
    Desc,
}

impl fmt::Display for Order {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Asc => f.write_str("ASC"),
            Self::Desc => f.write_str("DESC"),
        }
    }
}

/// Scalar operand accepted by all query filter predicates.
///
/// Ergonomic [`From`] implementations allow callers to pass `&str`, `String`,
/// `&String`, `i64`, `i32`, `u32`, `usize`, `f64`, or `bool` directly without
/// wrapping.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryValue<'a> {
    /// 64-bit signed integer operand.
    Int(i64),
    /// 64-bit IEEE-754 floating-point operand.
    Float(f64),
    /// UTF-8 string operand (borrowed when possible to avoid allocation).
    Str(Cow<'a, str>),
    /// Boolean operand.
    Bool(bool),
}

impl<'a> QueryValue<'a> {
    /// Converts this value into a `'static` owned [`QueryValue`].
    #[inline]
    pub fn into_owned(self) -> QueryValue<'static> {
        match self {
            Self::Int(v) => QueryValue::Int(v),
            Self::Float(v) => QueryValue::Float(v),
            Self::Str(s) => QueryValue::Str(Cow::Owned(s.into_owned())),
            Self::Bool(v) => QueryValue::Bool(v),
        }
    }

    /// Borrows this value as a shorter-lived [`QueryValue`] without cloning strings.
    #[inline]
    pub fn as_borrowed(&self) -> QueryValue<'_> {
        match self {
            Self::Int(v) => QueryValue::Int(*v),
            Self::Float(v) => QueryValue::Float(*v),
            Self::Str(s) => QueryValue::Str(Cow::Borrowed(s.as_ref())),
            Self::Bool(v) => QueryValue::Bool(*v),
        }
    }
}

impl<'a> From<&'a str> for QueryValue<'a> {
    #[inline]
    fn from(s: &'a str) -> Self {
        Self::Str(Cow::Borrowed(s))
    }
}

impl From<String> for QueryValue<'static> {
    #[inline]
    fn from(s: String) -> Self {
        Self::Str(Cow::Owned(s))
    }
}

impl<'a> From<&'a String> for QueryValue<'a> {
    #[inline]
    fn from(s: &'a String) -> Self {
        Self::Str(Cow::Borrowed(s.as_str()))
    }
}

impl From<i64> for QueryValue<'static> {
    #[inline]
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<i32> for QueryValue<'static> {
    #[inline]
    fn from(v: i32) -> Self {
        Self::Int(v as i64)
    }
}

impl From<u32> for QueryValue<'static> {
    #[inline]
    fn from(v: u32) -> Self {
        Self::Int(v as i64)
    }
}

impl From<usize> for QueryValue<'static> {
    #[inline]
    fn from(v: usize) -> Self {
        Self::Int(i64::try_from(v).unwrap_or(i64::MAX))
    }
}

impl From<f64> for QueryValue<'static> {
    #[inline]
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

impl From<bool> for QueryValue<'static> {
    #[inline]
    fn from(v: bool) -> Self {
        Self::Bool(v)
    }
}

/// Classification of the sort key carried by a keyset pagination [`Cursor`].
///
/// Under deterministic `NULLS LAST` ordering, all [`CursorKind::Value`] rows
/// sort before [`CursorKind::EmptyArray`] rows (for multi-valued array fields),
/// which sort before [`CursorKind::Null`] rows, which sort before
/// [`CursorKind::Missing`] rows (each tie-broken by `doc_id ASC`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum CursorKind {
    /// Document has a present, non-null sort key value.
    Value,
    /// Document has an explicit empty JSON array `[]` for a multi-valued sort field.
    EmptyArray,
    /// Document has an explicit JSON `null` for the sort field.
    Null,
    /// Document omits the sort field entirely.
    Missing,
}

/// Opaque-friendly keyset pagination cursor identifying the exact last returned
/// row under `(sort_key <dir>, doc_id ASC)` ordering.
///
/// Pass a [`Cursor`] returned by [`crate::Query::next_cursor`] into [`crate::Query::after`]
/// (or construct one via [`Cursor::value`], [`Cursor::null`], [`Cursor::missing`])
/// for $O(\log N)$ deep pagination with zero skipped or duplicated rows.
#[derive(Debug, Clone, PartialEq)]
pub struct Cursor {
    /// Sort-field scalar key when [`Cursor::kind`] is [`CursorKind::Value`].
    pub key: Option<QueryValue<'static>>,
    /// Three-state classification of the cursor's sort key.
    pub kind: CursorKind,
    /// Deterministic tie-breaker document ID (`doc_id ASC`).
    pub doc_id: u64,
}

impl Cursor {
    /// Constructs a cursor positioned at a present non-null `(key, doc_id)` row.
    #[inline]
    pub fn value(key: impl Into<QueryValue<'static>>, doc_id: u64) -> Self {
        Self {
            key: Some(key.into()),
            kind: CursorKind::Value,
            doc_id,
        }
    }

    /// Constructs a cursor positioned at an explicit empty-array `[]` row with `doc_id`.
    #[inline]
    pub const fn empty_array(doc_id: u64) -> Self {
        Self {
            key: None,
            kind: CursorKind::EmptyArray,
            doc_id,
        }
    }

    /// Constructs a cursor positioned at an explicit `null` row with `doc_id`.
    #[inline]
    pub const fn null(doc_id: u64) -> Self {
        Self {
            key: None,
            kind: CursorKind::Null,
            doc_id,
        }
    }

    /// Constructs a cursor positioned at a missing-field row with `doc_id`.
    #[inline]
    pub const fn missing(doc_id: u64) -> Self {
        Self {
            key: None,
            kind: CursorKind::Missing,
            doc_id,
        }
    }
}

/// Owned scalar value returned by pushdown aggregations (`min`, `max`, `stats`)
/// and [`GroupKey`] buckets.
///
/// Implements mathematically consistent [`Eq`], [`Ord`], and [`Hash`] using
/// lossless `i64`/`f64` comparison (`crate::num::cmp_int_float`) and canonical
/// IEEE-754 ordering (`crate::num::encode_f64`), so `Int(2) == Float(2.0)` and
/// integers above $2^{53}$ retain exact precision.
#[derive(Debug, Clone)]
pub enum AggValue {
    /// 64-bit signed integer value.
    Int(i64),
    /// 64-bit floating-point value.
    Float(f64),
    /// UTF-8 string value.
    Str(String),
    /// Boolean value.
    Bool(bool),
}

impl AggValue {
    /// Converts this owned aggregate value into a `'static` [`QueryValue`].
    #[inline]
    pub fn into_query_value(self) -> QueryValue<'static> {
        match self {
            Self::Int(v) => QueryValue::Int(v),
            Self::Float(v) => QueryValue::Float(v),
            Self::Str(s) => QueryValue::Str(Cow::Owned(s)),
            Self::Bool(v) => QueryValue::Bool(v),
        }
    }

    /// Converts a [`QueryValue`] into an owned [`AggValue`].
    #[inline]
    pub fn from_query_value(v: QueryValue<'_>) -> Self {
        match v {
            QueryValue::Int(i) => Self::Int(i),
            QueryValue::Float(f) => Self::Float(f),
            QueryValue::Str(s) => Self::Str(s.into_owned()),
            QueryValue::Bool(b) => Self::Bool(b),
        }
    }

    /// Returns this value as an `f64` if numeric (`Int` or `Float`), else `None`.
    #[inline]
    pub fn as_f64(&self) -> Option<f64> {
        match *self {
            Self::Int(i) => Some(i as f64),
            Self::Float(f) => Some(f),
            Self::Str(_) | Self::Bool(_) => None,
        }
    }

    #[inline]
    const fn type_rank(&self) -> u8 {
        match self {
            Self::Bool(_) => 0,
            Self::Int(_) | Self::Float(_) => 1,
            Self::Str(_) => 2,
        }
    }
}

impl PartialEq for AggValue {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for AggValue {}

impl PartialOrd for AggValue {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for AggValue {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Int(a), Self::Int(b)) => a.cmp(b),
            (Self::Int(a), Self::Float(b)) => cmp_int_float(*a, *b),
            (Self::Float(a), Self::Int(b)) => cmp_int_float(*b, *a).reverse(),
            (Self::Float(a), Self::Float(b)) => encode_f64(*a).cmp(&encode_f64(*b)),
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            _ => self.type_rank().cmp(&other.type_rank()),
        }
    }
}

impl Hash for AggValue {
    #[inline]
    fn hash<H: Hasher>(&self, state: &mut H) {
        const MIN_I64_F64: f64 = -9_223_372_036_854_775_808.0;
        const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
        match self {
            Self::Bool(b) => {
                0u8.hash(state);
                b.hash(state);
            }
            Self::Int(i) => {
                1u8.hash(state);
                i.hash(state);
            }
            Self::Float(f) => {
                if f.is_finite() && f.fract() == 0.0 && *f >= MIN_I64_F64 && *f < TWO_POW_63 {
                    1u8.hash(state);
                    (*f as i64).hash(state);
                } else {
                    2u8.hash(state);
                    encode_f64(*f).hash(state);
                }
            }
            Self::Str(s) => {
                3u8.hash(state);
                s.hash(state);
            }
        }
    }
}

impl fmt::Display for AggValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Int(v) => write!(f, "{v}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Str(s) => write!(f, "{s}"),
            Self::Bool(b) => write!(f, "{b}"),
        }
    }
}

/// Summary statistics computed over matching documents for a field.
#[derive(Debug, Clone, PartialEq)]
pub struct FieldStats {
    /// Count of matching documents with a present non-null value for the field.
    pub count: usize,
    /// Minimum observed value (if `count > 0`).
    pub min: Option<AggValue>,
    /// Maximum observed value (if `count > 0`).
    pub max: Option<AggValue>,
    /// Numeric sum (populated for `Int` / `Float` fields when `count > 0`).
    pub sum: Option<f64>,
    /// Numeric arithmetic mean (`sum / count`, populated for numeric fields).
    pub avg: Option<f64>,
}

/// Bucket key produced by [`crate::Query::group_by`] and [`crate::SnapshotQuery::group_by`].
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum GroupKey {
    /// Group for a present, non-null field value.
    Value(AggValue),
    /// Group for documents whose field value is explicit JSON `null`.
    Null,
    /// Group for documents that omit the grouped field.
    Missing,
}

impl fmt::Display for GroupKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(v) => write!(f, "{v}"),
            Self::Null => f.write_str("NULL"),
            Self::Missing => f.write_str("MISSING"),
        }
    }
}

/// Single `(key, count)` bucket returned by `group_by(field).count()` / `top_k(k)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroupCount {
    /// Group bucket key (`Value`, `Null`, or `Missing`).
    pub key: GroupKey,
    /// Number of matching documents belonging to this group.
    pub count: usize,
}

/// Per-group summary statistics returned by `group_by(field).stats(target)` / `sum` / `avg`.
#[derive(Debug, Clone, PartialEq)]
pub struct GroupStats {
    /// Group bucket key (`Value`, `Null`, or `Missing`).
    pub key: GroupKey,
    /// Number of matching documents in this group with a non-null target value.
    pub count: usize,
    /// Minimum target value observed in this group.
    pub min: Option<AggValue>,
    /// Maximum target value observed in this group.
    pub max: Option<AggValue>,
    /// Sum of numeric target values in this group.
    pub sum: Option<f64>,
    /// Arithmetic mean of numeric target values in this group.
    pub avg: Option<f64>,
}

/// Execution strategy selected for a single filter step in [`QueryPlan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PlanStrategy {
    /// Exact equality lookup via binary search on a sorted column.
    IndexEq,
    /// Range lookup (`<`, `<=`, `>`, `>=`, `BETWEEN`) via binary search.
    IndexRange,
    /// Index complement (`!=` / `NOT`) via complementary sorted ranges or bitmap.
    IndexComplement,
    /// Multi-key `IN` lookup via sorted deduplicated monotonic binary search.
    IndexInList,
    /// Complementary `NOT IN` lookup via gap intervals between sorted keys.
    IndexNotInList,
    /// Case-sensitive prefix lookup via `prefix8` binary search.
    IndexPrefix,
    /// Case-insensitive `ILIKE` via multi-branch `prefix8` case-variant search.
    IndexPrefixMultiBranch,
    /// Substring `CONTAINS` scan over a `StringTable` with length pre-filtering.
    IndexSubstringScan,
    /// General wildcard `LIKE` / `ILIKE` scan over a `StringTable`.
    IndexGlobScan,
    /// 3-state presence evaluation (`EXISTS`, `IS_NULL`, `IS_MISSING`) via column bitmaps/ranks.
    IndexPresenceBitmap,
    /// Multi-valued `ARRAY_CONTAINS` lookup on an indexed array column.
    IndexArrayContains,
    /// Multi-valued `ARRAY_CONTAINS_ALL` intersection across sorted posting lists.
    IndexArrayContainsAll,
    /// Composite multi-column index prefix lookup (`c0 = v0`).
    CompositePrefixScan,
    /// Composite multi-column single-range scan (`c0 = v0 AND c1 <op> v1`).
    CompositeEqRangeScan,
    /// Full-text inverted index `MATCH ALL` token intersection.
    FullTextMatchAll,
    /// Full-text inverted index `MATCH ANY` token union.
    FullTextMatchAny,
    /// Full-text positional `MATCH PHRASE` adjacency scan.
    FullTextMatchPhrase,
    /// $O(|smaller|)$ `AND` intersection using a dense $O(1)$ inverse rank array.
    RankFilterIntersection,
    /// Cache-resident bitset `AND` intersection.
    BitsetIntersection,
    /// Sorted posting-list `AND` intersection (two-pointer or galloping search).
    PostingListIntersection,
    /// Sorted posting-list `OR` union.
    PostingListUnion,
    /// Unfiltered full document set (`Index::all`).
    FullScan,
    /// Short-circuited empty result set.
    Empty,
}

impl fmt::Display for PlanStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// One recorded filter or combinator step inside a [`QueryPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PlanStep {
    /// Human-readable operation label (e.g., `"FILTER"`, `"AND"`, `"OR"`, `"NOT"`).
    pub op: &'static str,
    /// Target field path if applicable.
    pub field: Option<String>,
    /// Execution strategy selected by the planner.
    pub strategy: PlanStrategy,
    /// Concise human-readable detail string (operator, key count, or fast-path note).
    pub detail: String,
}

/// Strategy used to satisfy `ORDER BY` (and optional keyset pagination).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum OrderStrategy {
    /// Match slice is already ordered by the requested field (zero sort).
    AlreadyOrdered,
    /// Direct indexed SSTable/SkipList scan with early stop at `limit`.
    IndexedTableScan,
    /// $O(\log N)$ keyset binary-search seek (`after(cursor)`) on the indexed column.
    IndexedKeysetSeek,
    /// Sparse indexed scan emitting present values, then nulls, then missing docs (`NULLS LAST`).
    IndexedSparseNullsLast,
    /// Single-range composite index scan already ordered by the trailing range column.
    CompositeRangeOrderPushdown,
    /// On-the-fly path extraction fallback for an unindexed sort field.
    UnindexedFallback,
}

impl fmt::Display for OrderStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// Ordering plan recorded inside [`QueryPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderPlan {
    /// Sort field path.
    pub field: String,
    /// Sort direction (`Asc` or `Desc`, tie-broken by `doc_id ASC`).
    pub order: Order,
    /// Physical execution strategy for ordering.
    pub strategy: OrderStrategy,
}

/// LSM segment topology snapshot included in [`QueryPlan`] for concurrent queries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SegmentPlan {
    /// Number of immutable SSTable segments consulted.
    pub sstable_segments: usize,
    /// Number of frozen MemTables consulted.
    pub frozen_memtables: usize,
    /// Number of active write-striped MemTables consulted.
    pub active_stripes: usize,
}

/// Structured execution plan returned by [`crate::Query::explain`] and
/// [`crate::SnapshotQuery::explain`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryPlan {
    /// Ordered sequence of filter and set-operation steps.
    pub steps: Vec<PlanStep>,
    /// Ordering strategy if `order_by` was requested.
    pub order: Option<OrderPlan>,
    /// Requested `offset` (0 if unset).
    pub offset: usize,
    /// Requested `limit` (`None` if unbounded).
    pub limit: Option<usize>,
    /// Whether keyset pagination (`after(cursor)`) is active.
    pub has_cursor: bool,
    /// Segment counts for [`crate::ConcurrentIndex`] / [`crate::Snapshot`] queries (`None` for static [`crate::Index`]).
    pub segments: Option<SegmentPlan>,
}

impl fmt::Display for QueryPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        writeln!(f, "QueryPlan:")?;
        for (i, step) in self.steps.iter().enumerate() {
            match &step.field {
                Some(field) => writeln!(
                    f,
                    "  {}. {} [{}] on '{}' ({})",
                    i + 1,
                    step.op,
                    step.strategy,
                    field,
                    step.detail
                )?,
                None => writeln!(
                    f,
                    "  {}. {} [{}] ({})",
                    i + 1,
                    step.op,
                    step.strategy,
                    step.detail
                )?,
            }
        }
        if let Some(ord) = &self.order {
            writeln!(
                f,
                "  ORDER BY '{}' {} [{}]",
                ord.field, ord.order, ord.strategy
            )?;
        }
        if self.has_cursor {
            writeln!(f, "  KEYSET AFTER cursor")?;
        }
        if self.offset > 0 {
            writeln!(f, "  OFFSET {}", self.offset)?;
        }
        if let Some(lim) = self.limit {
            writeln!(f, "  LIMIT {lim}")?;
        }
        if let Some(seg) = &self.segments {
            writeln!(
                f,
                "  SEGMENTS: {} sstables, {} frozen, {} active stripes",
                seg.sstable_segments, seg.frozen_memtables, seg.active_stripes
            )?;
        }
        Ok(())
    }
}

/// Borrowed or owned field value returned by [`crate::Query::select`] /
/// [`crate::SnapshotQuery::select`] projections.
#[derive(Debug, Clone, PartialEq)]
pub enum ProjectedValue<'a> {
    /// Field is absent from the document.
    Missing,
    /// Field is present with explicit JSON `null`.
    Null,
    /// Signed 64-bit integer value.
    Int(i64),
    /// 64-bit IEEE-754 floating-point value.
    Float(f64),
    /// UTF-8 string value (zero-copy when backed by an unescaped SSTable/JSON slice).
    Str(Cow<'a, str>),
    /// Boolean value.
    Bool(bool),
    /// Multi-valued JSON array of projected scalar values.
    Array(Vec<ProjectedValue<'a>>),
}

impl ProjectedValue<'_> {
    /// Appends a valid RFC 8259 JSON encoding of this value into `out`.
    pub fn write_json(&self, out: &mut String) {
        match self {
            Self::Missing | Self::Null => out.push_str("null"),
            Self::Int(i) => {
                use std::fmt::Write as _;
                let _ = write!(out, "{i}");
            }
            Self::Float(f) => {
                use std::fmt::Write as _;
                if f.is_finite() {
                    let _ = write!(out, "{f}");
                } else {
                    out.push_str("null");
                }
            }
            Self::Bool(b) => out.push_str(if *b { "true" } else { "false" }),
            Self::Str(s) => write_json_escaped_str(s, out),
            Self::Array(items) => {
                out.push('[');
                for (i, item) in items.iter().enumerate() {
                    if i > 0 {
                        out.push(',');
                    }
                    item.write_json(out);
                }
                out.push(']');
            }
        }
    }

    /// Converts this value into an `'static` owned [`ProjectedValue`].
    pub fn into_owned(self) -> ProjectedValue<'static> {
        match self {
            Self::Missing => ProjectedValue::Missing,
            Self::Null => ProjectedValue::Null,
            Self::Int(i) => ProjectedValue::Int(i),
            Self::Float(f) => ProjectedValue::Float(f),
            Self::Str(s) => ProjectedValue::Str(Cow::Owned(s.into_owned())),
            Self::Bool(b) => ProjectedValue::Bool(b),
            Self::Array(items) => {
                ProjectedValue::Array(items.into_iter().map(Self::into_owned).collect())
            }
        }
    }
}

impl fmt::Display for ProjectedValue<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Missing => f.write_str("MISSING"),
            Self::Null => f.write_str("null"),
            Self::Int(i) => write!(f, "{i}"),
            Self::Float(v) => write!(f, "{v}"),
            Self::Str(s) => f.write_str(s),
            Self::Bool(b) => write!(f, "{b}"),
            Self::Array(_) => {
                let mut s = String::new();
                self.write_json(&mut s);
                f.write_str(&s)
            }
        }
    }
}

/// Escapes `s` as an RFC 8259 JSON string literal into `out`.
fn write_json_escaped_str(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{08}' => out.push_str("\\b"),
            '\u{0C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Projected subset of fields for a single matched document returned by
/// [`crate::Query::select`] / [`crate::SnapshotQuery::select`].
#[derive(Debug, Clone, PartialEq)]
pub struct ProjectedRow<'a> {
    /// Document identifier (`u64` across both static and concurrent indexes).
    pub doc_id: u64,
    /// Ordered `(field_path, value)` pairs matching the requested projection list.
    pub fields: Vec<(&'a str, ProjectedValue<'a>)>,
}

impl<'a> ProjectedRow<'a> {
    /// Returns the projected value for `field`, if included in this row.
    #[inline]
    pub fn get(&self, field: &str) -> Option<&ProjectedValue<'a>> {
        self.fields
            .iter()
            .find_map(|(name, val)| (*name == field).then_some(val))
    }

    /// Serializes this projected row as a compact RFC 8259 JSON object string,
    /// omitting [`ProjectedValue::Missing`] fields.
    pub fn to_json_string(&self) -> String {
        let mut out = String::with_capacity(self.fields.len() * 24 + 2);
        out.push('{');
        let mut first = true;
        for (name, val) in &self.fields {
            if matches!(val, ProjectedValue::Missing) {
                continue;
            }
            if !first {
                out.push(',');
            }
            first = false;
            write_json_escaped_str(name, &mut out);
            out.push(':');
            val.write_json(&mut out);
        }
        out.push('}');
        out
    }
}

/// Physical strategy chosen to evaluate a field projection (`select` / `project`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionStrategy {
    /// Every requested field is served directly from indexed SoA columns in $O(1)$
    /// with zero raw-JSON parsing.
    CoveringIndex,
    /// Indexed scalar fields are served from SoA columns while uncovered fields
    /// are selectively extracted from raw JSON via `PathTrie`.
    HybridCoveringAndExtract,
    /// All requested fields are selectively extracted from raw JSON via `PathTrie`.
    SelectiveExtract,
}

impl fmt::Display for ProjectionStrategy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{self:?}")
    }
}

/// Structured execution plan for a field projection returned by
/// `explain_projection(fields)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProjectionPlan {
    /// Physical projection strategy selected.
    pub strategy: ProjectionStrategy,
    /// Fields served directly from indexed columns (zero JSON parse).
    pub covered_fields: Vec<String>,
    /// Fields requiring selective `PathTrie` extraction from raw JSON.
    pub extracted_fields: Vec<String>,
}

impl fmt::Display for ProjectionPlan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "ProjectionPlan [{}]: covered={:?}, extracted={:?}",
            self.strategy, self.covered_fields, self.extracted_fields
        )
    }
}

/// Ranked full-text search hit borrowing the raw JSON document slice (zero copy).
#[derive(Debug, Clone, PartialEq)]
pub struct ScoredHit<'a> {
    /// Document identifier.
    pub doc_id: u64,
    /// Okapi BM25 relevance score (higher is more relevant).
    pub score: f64,
    /// Zero-copy UTF-8 raw JSON slice of the matched document.
    pub doc: &'a str,
}

/// Ranked full-text search hit owning its JSON document string (used by
/// [`crate::ConcurrentIndex::search_bm25`]).
#[derive(Debug, Clone, PartialEq)]
pub struct OwnedScoredHit {
    /// Document identifier.
    pub doc_id: u64,
    /// Okapi BM25 relevance score (higher is more relevant).
    pub score: f64,
    /// Owned UTF-8 raw JSON string of the matched document.
    pub doc: String,
}
