//! Zero-copy multi-column sorted SoA composite SSTable ([`CompositeTable`])
//! for single-range `EQ`-prefix + trailing range + `ORDER BY` pushdown in `JIDX0005`.

use std::cmp::Ordering;
use std::ops::Range;

use crate::error::{Error, Result};
use crate::num::{NumberKey, decode_f64, encode_f64};

use super::encoding::{
    align8_checked, galloping_partition_point, partition_point, prefix8, read_i64_le, read_u16_le,
    read_u32_le, read_u64_le,
};
use super::presence::DocIds;
use super::{ENCODING_DEFAULT, ENCODING_MIXED_NUMBER, FieldType};

/// Maximum number of columns permitted in a single composite index.
pub const MAX_COMPOSITE_COLS: usize = 64;

/// Fixed byte size of a composite table header (`num_rows`, `num_cols`, `flags`, `doc_ids_off`).
pub(crate) const COMPOSITE_HEADER_SIZE: usize = 16;

/// Fixed byte size of each column descriptor inside a composite table before the UTF-8 field name.
pub(crate) const COMPOSITE_COL_DESC_FIXED_SIZE: usize = 24;

// ============================================================================
// Public Composite Value, Definition & Input Types
// ============================================================================

/// Borrowed scalar value for one column of a composite index row or lookup key.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum CompositeVal<'a> {
    /// Exact 64-bit signed integer.
    Int(i64),
    /// IEEE-754 64-bit floating-point number (losslessly comparable with [`Self::Int`]).
    Float(f64),
    /// UTF-8 string slice.
    Str(&'a str),
    /// Boolean (`false` sorts before `true`).
    Bool(bool),
}

impl<'a> CompositeVal<'a> {
    /// Constructs a [`CompositeVal`] from a lossless [`NumberKey`].
    #[inline]
    pub const fn from_number(n: NumberKey) -> Self {
        match n {
            NumberKey::Int(i) => Self::Int(i),
            NumberKey::Float(f) => Self::Float(f),
        }
    }

    /// Extracts a lossless [`NumberKey`] if this value is `Int` or `Float`.
    #[inline]
    pub const fn as_number(self) -> Option<NumberKey> {
        match self {
            Self::Int(i) => Some(NumberKey::Int(i)),
            Self::Float(f) => Some(NumberKey::Float(f)),
            Self::Str(_) | Self::Bool(_) => None,
        }
    }

    /// Returns the [`FieldType`] corresponding to this value variant.
    #[inline]
    pub const fn field_type(self) -> FieldType {
        match self {
            Self::Int(_) => FieldType::Int,
            Self::Float(_) => FieldType::Float,
            Self::Str(_) => FieldType::String,
            Self::Bool(_) => FieldType::Bool,
        }
    }

    /// Returns `true` if this value is `Float(NaN)`.
    #[inline]
    pub fn is_nan(self) -> bool {
        matches!(self, Self::Float(v) if v.is_nan())
    }

    /// Compares two [`CompositeVal`]s under a strict total order consistent with
    /// [`NumberKey::cmp_total`] (exact `Int` vs `Float` above `2^53`), UTF-8
    /// lexicographical order for strings, and `false < true` for booleans.
    #[inline]
    pub fn cmp_total(&self, other: &Self) -> Ordering {
        match (*self, *other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(&b),
            (Self::Int(a), Self::Float(b)) => NumberKey::Int(a).cmp_total(&NumberKey::Float(b)),
            (Self::Float(a), Self::Int(b)) => NumberKey::Float(a).cmp_total(&NumberKey::Int(b)),
            (Self::Float(a), Self::Float(b)) => encode_f64(a).cmp(&encode_f64(b)),
            (Self::Str(a), Self::Str(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Self::Bool(a), Self::Bool(b)) => a.cmp(&b),
            (a, b) => a.type_rank().cmp(&b.type_rank()),
        }
    }

    /// Returns `true` if `self` and `other` compare equal under [`Self::cmp_total`].
    #[inline]
    pub fn eq_total(&self, other: &Self) -> bool {
        self.cmp_total(other) == Ordering::Equal
    }

    #[inline]
    const fn type_rank(self) -> u8 {
        match self {
            Self::Int(_) | Self::Float(_) => 0,
            Self::Str(_) => 1,
            Self::Bool(_) => 2,
        }
    }
}

/// Owned counterpart of [`CompositeVal`] implementing [`Eq`] and [`Ord`] via
/// [`CompositeVal::cmp_total`] for building and sorting composite rows.
#[derive(Debug, Clone)]
pub enum CompositeOwnedVal {
    /// Exact 64-bit signed integer.
    Int(i64),
    /// IEEE-754 64-bit floating-point number.
    Float(f64),
    /// Owned UTF-8 string.
    Str(String),
    /// Boolean (`false` sorts before `true`).
    Bool(bool),
}

impl CompositeOwnedVal {
    /// Borrows this owned value as a zero-copy [`CompositeVal`].
    #[inline]
    pub fn as_ref(&self) -> CompositeVal<'_> {
        match self {
            Self::Int(v) => CompositeVal::Int(*v),
            Self::Float(v) => CompositeVal::Float(*v),
            Self::Str(s) => CompositeVal::Str(s.as_str()),
            Self::Bool(b) => CompositeVal::Bool(*b),
        }
    }
}

impl PartialEq for CompositeOwnedVal {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.as_ref().eq_total(&other.as_ref())
    }
}

impl Eq for CompositeOwnedVal {}

impl PartialOrd for CompositeOwnedVal {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for CompositeOwnedVal {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.as_ref().cmp_total(&other.as_ref())
    }
}

/// Schema definition of a named multi-column composite index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeDef {
    /// Unique name of the composite index (e.g. `"region_latency"`).
    pub name: String,
    /// Ordered field paths participating in the composite key.
    pub fields: Vec<String>,
    /// Physical [`FieldType`] of each participating column.
    pub field_types: Vec<FieldType>,
}

/// Trailing range operator supported by [`CompositeTable::prefix_eq_and_range`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CompositeRangeOp {
    /// `col == val`
    Eq,
    /// `col < val`
    Lt,
    /// `col <= val`
    Lte,
    /// `col > val`
    Gt,
    /// `col >= val`
    Gte,
    /// `val <= col <= hi_val` (inclusive; requires `hi_val.is_some()`)
    Between,
}

/// Borrowed, pre-sorted composite multi-column payload passed to `JIDX0005` writers.
///
/// Values are laid out row-major in `values` (`values.len() == doc_ids.len() * fields.len()`),
/// sorted in ascending lexicographical `(col_0, col_1, ..., col_{K-1}, doc_id)` order.
#[derive(Debug, Clone, Copy)]
pub struct CompositeColumn<'a> {
    /// Unique composite index name.
    pub name: &'a str,
    /// Ordered field names (`1..=MAX_COMPOSITE_COLS`).
    pub fields: &'a [&'a str],
    /// Physical [`FieldType`] of each column (`field_types.len() == fields.len()`).
    pub field_types: &'a [FieldType],
    /// Row-major flat slice of pre-sorted cell values (`doc_ids.len() * fields.len()`).
    pub values: &'a [CompositeVal<'a>],
    /// Pre-sorted `doc_id`s corresponding 1-to-1 with each row in `values`.
    pub doc_ids: &'a [u32],
}

impl<'a> CompositeColumn<'a> {
    /// Returns the number of rows in this composite column.
    #[inline]
    pub const fn len(&self) -> usize {
        self.doc_ids.len()
    }

    /// Returns `true` if this composite column has zero rows.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.doc_ids.is_empty()
    }

    /// Returns the slice of column values for `row_idx`.
    #[inline]
    pub fn row(&self, row_idx: usize) -> Option<&'a [CompositeVal<'a>]> {
        let k = self.fields.len();
        let start = row_idx.checked_mul(k)?;
        let end = start.checked_add(k)?;
        self.values.get(start..end)
    }
}

// ============================================================================
// Zero-Copy CompositeTable View
// ============================================================================

#[derive(Debug, Clone, Copy)]
enum CompositeColStorage<'a> {
    Int {
        keys: &'a [u8],
    },
    MixedNumber {
        tags: &'a [u8],
        payloads: &'a [u8],
    },
    Bool {
        keys: &'a [u8],
    },
    String {
        prefix8s: &'a [u8],
        str_offsets: &'a [u8],
        blob: &'a [u8],
    },
}

#[derive(Debug, Clone, Copy)]
struct CompositeColView<'a> {
    name: &'a str,
    field_type: FieldType,
    storage: CompositeColStorage<'a>,
}

impl<'a> CompositeColView<'a> {
    #[inline]
    fn val_unchecked(&self, row: usize) -> CompositeVal<'a> {
        match self.storage {
            CompositeColStorage::Int { keys } => CompositeVal::Int(read_i64_le(keys, row * 8)),
            CompositeColStorage::MixedNumber { tags, payloads } => {
                if tags[row] == 0 {
                    CompositeVal::Int(read_i64_le(payloads, row * 8))
                } else {
                    CompositeVal::Float(decode_f64(read_u64_le(payloads, row * 8)))
                }
            }
            CompositeColStorage::Bool { keys } => CompositeVal::Bool(keys[row] != 0),
            CompositeColStorage::String {
                str_offsets, blob, ..
            } => {
                let start = read_u32_le(str_offsets, row * 4) as usize;
                let end = read_u32_le(str_offsets, (row + 1) * 4) as usize;
                let s = blob
                    .get(start..end)
                    .and_then(|b| std::str::from_utf8(b).ok())
                    .unwrap_or("");
                CompositeVal::Str(s)
            }
        }
    }

    #[inline]
    fn is_nan_at(&self, row: usize) -> bool {
        match self.storage {
            CompositeColStorage::MixedNumber { tags, payloads } => {
                tags[row] != 0 && read_u64_le(payloads, row * 8) > encode_f64(f64::INFINITY)
            }
            _ => false,
        }
    }

    #[inline]
    fn non_nan_end_in(&self, range: Range<usize>) -> usize {
        if !matches!(self.storage, CompositeColStorage::MixedNumber { .. }) || range.is_empty() {
            return range.end;
        }
        if !self.is_nan_at(range.end - 1) {
            return range.end;
        }
        range.start + partition_point(range.len(), |i| !self.is_nan_at(range.start + i))
    }

    #[inline]
    fn cmp_row_with(&self, row: usize, needle: CompositeVal<'_>) -> Ordering {
        match (self.storage, needle) {
            (CompositeColStorage::Int { keys }, CompositeVal::Int(v)) => {
                read_i64_le(keys, row * 8).cmp(&v)
            }
            (
                CompositeColStorage::String {
                    prefix8s,
                    str_offsets,
                    blob,
                },
                CompositeVal::Str(s),
            ) => {
                let sb = s.as_bytes();
                let np8 = prefix8(sb);
                match read_u64_le(prefix8s, row * 8).cmp(&np8) {
                    Ordering::Equal => {
                        let start = read_u32_le(str_offsets, row * 4) as usize;
                        let end = read_u32_le(str_offsets, (row + 1) * 4) as usize;
                        let slice = blob.get(start..end).unwrap_or(&[]);
                        slice.cmp(sb)
                    }
                    other => other,
                }
            }
            (CompositeColStorage::Bool { keys }, CompositeVal::Bool(b)) => {
                (keys[row] != 0).cmp(&b)
            }
            _ => self.val_unchecked(row).cmp_total(&needle),
        }
    }

    #[inline]
    fn lower_bound_in(&self, range: Range<usize>, val: CompositeVal<'_>) -> usize {
        range.start
            + partition_point(range.len(), |i| {
                self.cmp_row_with(range.start + i, val) == Ordering::Less
            })
    }

    #[inline]
    fn upper_bound_in(&self, range: Range<usize>, val: CompositeVal<'_>) -> usize {
        range.start
            + partition_point(range.len(), |i| {
                self.cmp_row_with(range.start + i, val) != Ordering::Greater
            })
    }

    #[inline]
    fn eq_range_in(&self, range: Range<usize>, val: CompositeVal<'_>) -> Range<usize> {
        if val.is_nan() {
            return range.start..range.start;
        }
        let limit = self.non_nan_end_in(range.clone());
        let lo = self.lower_bound_in(range.start..limit, val);
        if lo == limit || self.cmp_row_with(lo, val) != Ordering::Equal {
            return lo..lo;
        }
        let next = lo + 1;
        let hi = next
            + galloping_partition_point(limit - next, |i| {
                self.cmp_row_with(next + i, val) == Ordering::Equal
            });
        lo..hi
    }
}

/// Zero-copy read-only view over a sorted multi-column composite SSTable in `JIDX0005`.
#[derive(Debug, Clone)]
pub struct CompositeTable<'a> {
    name: &'a str,
    cols: Vec<CompositeColView<'a>>,
    doc_ids: DocIds<'a>,
}

impl<'a> CompositeTable<'a> {
    /// Validates and constructs a zero-copy [`CompositeTable`] from an 8-byte aligned slice.
    pub(crate) fn parse(name: &'a str, bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < COMPOSITE_HEADER_SIZE || !bytes.len().is_multiple_of(8) {
            return Err(Error::InvalidFormat(format!(
                "composite table '{name}' has invalid size {}",
                bytes.len()
            )));
        }
        let num_rows = read_u32_le(bytes, 0) as usize;
        let num_cols = read_u16_le(bytes, 4) as usize;
        let flags = read_u16_le(bytes, 6);
        let doc_ids_off_u64 = read_u64_le(bytes, 8);
        if flags != 0 {
            return Err(Error::InvalidFormat(format!(
                "composite table '{name}' has unknown flags 0x{flags:04x}"
            )));
        }
        if num_cols == 0 || num_cols > MAX_COMPOSITE_COLS {
            return Err(Error::InvalidFormat(format!(
                "composite table '{name}' has invalid column count {num_cols}"
            )));
        }
        let doc_ids_off = usize::try_from(doc_ids_off_u64).map_err(|_| {
            Error::InvalidFormat(format!("composite '{name}' doc_ids_off overflows usize"))
        })?;
        let doc_ids_len = num_rows
            .checked_mul(4)
            .ok_or_else(|| Error::InvalidFormat("composite doc_ids overflow".to_string()))?;
        let doc_ids_padded = align8_checked(doc_ids_len)
            .ok_or_else(|| Error::InvalidFormat("composite doc_ids align overflow".to_string()))?;
        let doc_ids_end_padded = doc_ids_off
            .checked_add(doc_ids_padded)
            .ok_or_else(|| Error::InvalidFormat("composite doc_ids end overflow".to_string()))?;
        if !doc_ids_off.is_multiple_of(8) || doc_ids_end_padded != bytes.len() {
            return Err(Error::InvalidFormat(format!(
                "composite table '{name}' doc_ids bounds ({doc_ids_off}..{doc_ids_end_padded}) != {}",
                bytes.len()
            )));
        }

        let mut cursor = COMPOSITE_HEADER_SIZE;
        let mut cols = Vec::with_capacity(num_cols);
        for c in 0..num_cols {
            let fixed_end = cursor
                .checked_add(COMPOSITE_COL_DESC_FIXED_SIZE)
                .ok_or_else(|| Error::InvalidFormat("composite desc overflow".to_string()))?;
            if fixed_end > doc_ids_off {
                return Err(Error::InvalidFormat(format!(
                    "composite table '{name}' truncated at column descriptor {c}"
                )));
            }
            let ft = FieldType::from_u8(bytes[cursor]).ok_or_else(|| {
                Error::InvalidFormat(format!(
                    "composite '{name}' unknown column FieldType {}",
                    bytes[cursor]
                ))
            })?;
            let col_enc = bytes[cursor + 1];
            let name_len = read_u16_le(bytes, cursor + 2) as usize;
            let col_off_u64 = read_u64_le(bytes, cursor + 8);
            let col_len_u64 = read_u64_le(bytes, cursor + 16);

            let name_end = fixed_end
                .checked_add(name_len)
                .ok_or_else(|| Error::InvalidFormat("composite col name overflow".to_string()))?;
            if name_end > doc_ids_off {
                return Err(Error::InvalidFormat(format!(
                    "composite '{name}' column {c} name out of bounds"
                )));
            }
            let col_name = std::str::from_utf8(&bytes[fixed_end..name_end]).map_err(|e| {
                Error::InvalidFormat(format!(
                    "composite '{name}' invalid UTF-8 column name: {e}"
                ))
            })?;
            cursor = align8_checked(name_end)
                .ok_or_else(|| Error::InvalidFormat("composite desc align overflow".to_string()))?;

            let col_off = usize::try_from(col_off_u64).map_err(|_| {
                Error::InvalidFormat(format!("composite '{name}' col_off overflows usize"))
            })?;
            let col_len = usize::try_from(col_len_u64).map_err(|_| {
                Error::InvalidFormat(format!("composite '{name}' col_len overflows usize"))
            })?;
            let col_end = col_off
                .checked_add(col_len)
                .ok_or_else(|| Error::InvalidFormat("composite col end overflow".to_string()))?;
            if !col_off.is_multiple_of(8) || !col_len.is_multiple_of(8) || col_end > doc_ids_off {
                return Err(Error::InvalidFormat(format!(
                    "composite '{name}' column '{col_name}' slice ({col_off}..{col_end}) invalid"
                )));
            }
            let slice = &bytes[col_off..col_end];
            let storage = match ft {
                FieldType::Int => {
                    if col_enc != ENCODING_DEFAULT {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' invalid int col_enc {col_enc}"
                        )));
                    }
                    let need = num_rows
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("composite int overflow".to_string()))?;
                    if slice.len() != need {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' int col len mismatch"
                        )));
                    }
                    CompositeColStorage::Int { keys: slice }
                }
                FieldType::Float => {
                    if col_enc != ENCODING_MIXED_NUMBER {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' invalid float col_enc {col_enc}"
                        )));
                    }
                    let tags_padded = align8_checked(num_rows).ok_or_else(|| {
                        Error::InvalidFormat("composite float tags align overflow".to_string())
                    })?;
                    let payloads_len = num_rows.checked_mul(8).ok_or_else(|| {
                        Error::InvalidFormat("composite float payloads overflow".to_string())
                    })?;
                    let need = tags_padded.checked_add(payloads_len).ok_or_else(|| {
                        Error::InvalidFormat("composite float total overflow".to_string())
                    })?;
                    if slice.len() != need {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' float col len mismatch"
                        )));
                    }
                    let tags = &slice[..num_rows];
                    if tags.iter().any(|&t| t > 1) {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' invalid mixed number tag"
                        )));
                    }
                    CompositeColStorage::MixedNumber {
                        tags,
                        payloads: &slice[tags_padded..need],
                    }
                }
                FieldType::Bool => {
                    if col_enc != ENCODING_DEFAULT {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' invalid bool col_enc {col_enc}"
                        )));
                    }
                    let need = align8_checked(num_rows)
                        .ok_or_else(|| Error::InvalidFormat("composite bool align".to_string()))?;
                    if slice.len() != need {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' bool col len mismatch"
                        )));
                    }
                    CompositeColStorage::Bool {
                        keys: &slice[..num_rows],
                    }
                }
                FieldType::String => {
                    if col_enc != ENCODING_DEFAULT {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' invalid str col_enc {col_enc}"
                        )));
                    }
                    let p8_len = num_rows
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("composite str p8".to_string()))?;
                    let offs_len = num_rows
                        .checked_add(1)
                        .and_then(|v| v.checked_mul(4))
                        .ok_or_else(|| Error::InvalidFormat("composite str offs".to_string()))?;
                    let offs_end = p8_len
                        .checked_add(offs_len)
                        .ok_or_else(|| Error::InvalidFormat("composite str offs end".to_string()))?;
                    let blob_off = align8_checked(offs_end)
                        .ok_or_else(|| Error::InvalidFormat("composite str align".to_string()))?;
                    if blob_off > slice.len() {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' string col truncated"
                        )));
                    }
                    let str_offsets = &slice[p8_len..offs_end];
                    if read_u32_le(str_offsets, 0) != 0 {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' first string offset must be 0"
                        )));
                    }
                    let blob_len = read_u32_le(str_offsets, num_rows * 4) as usize;
                    let blob_end = blob_off
                        .checked_add(blob_len)
                        .ok_or_else(|| Error::InvalidFormat("composite str blob end".to_string()))?;
                    let expected_end = align8_checked(blob_end).ok_or_else(|| {
                        Error::InvalidFormat("composite str final align".to_string())
                    })?;
                    if expected_end != slice.len() {
                        return Err(Error::InvalidFormat(format!(
                            "composite '{name}' string col length mismatch"
                        )));
                    }
                    CompositeColStorage::String {
                        prefix8s: &slice[..p8_len],
                        str_offsets,
                        blob: &slice[blob_off..blob_end],
                    }
                }
            };
            cols.push(CompositeColView {
                name: col_name,
                field_type: ft,
                storage,
            });
        }

        let doc_ids = DocIds::from_bytes(&bytes[doc_ids_off..doc_ids_off + doc_ids_len]);
        Ok(Self {
            name,
            cols,
            doc_ids,
        })
    }

    /// Returns the unique name of this composite index.
    #[inline]
    pub const fn name(&self) -> &'a str {
        self.name
    }

    /// Returns the number of columns in this composite index.
    #[inline]
    pub fn num_cols(&self) -> usize {
        self.cols.len()
    }

    /// Returns the ordered field names of this composite index.
    pub fn fields(&self) -> Vec<&'a str> {
        self.cols.iter().map(|c| c.name).collect()
    }

    /// Returns the name of column `col_idx`, if in bounds.
    #[inline]
    pub fn field_name(&self, col_idx: usize) -> Option<&'a str> {
        self.cols.get(col_idx).map(|c| c.name)
    }

    /// Returns the ordered [`FieldType`]s of this composite index.
    pub fn field_types(&self) -> Vec<FieldType> {
        self.cols.iter().map(|c| c.field_type).collect()
    }

    /// Returns the [`FieldType`] of column `col_idx`, if in bounds.
    #[inline]
    pub fn field_type(&self, col_idx: usize) -> Option<FieldType> {
        self.cols.get(col_idx).map(|c| c.field_type)
    }

    /// Returns the total number of indexed composite rows.
    #[inline]
    pub const fn len(&self) -> usize {
        self.doc_ids.len()
    }

    /// Returns `true` if this composite table has zero rows.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.doc_ids.is_empty()
    }

    /// Returns all document IDs in composite sort order.
    #[inline]
    pub const fn doc_ids(&self) -> DocIds<'a> {
        self.doc_ids
    }

    /// Returns the `doc_id` at sorted row position `row_idx`.
    #[inline]
    pub fn doc_id_at(&self, row_idx: usize) -> Option<u32> {
        self.doc_ids.get(row_idx)
    }

    /// Returns the value of column `col_idx` at sorted row position `row_idx`.
    #[inline]
    pub fn val_at(&self, row_idx: usize, col_idx: usize) -> Option<CompositeVal<'a>> {
        if row_idx >= self.len() {
            return None;
        }
        self.cols.get(col_idx).map(|c| c.val_unchecked(row_idx))
    }

    /// Returns the contiguous sorted row range matching an equality prefix
    /// `(col_0 == eq_prefix[0] AND col_1 == eq_prefix[1] AND ...)` in $O(\log N)$ time.
    ///
    /// An empty `eq_prefix` returns `0..self.len()`. If `eq_prefix.len() > self.num_cols()`,
    /// returns `0..0`.
    pub fn prefix_eq_range(&self, eq_prefix: &[CompositeVal<'_>]) -> Range<usize> {
        if eq_prefix.len() > self.cols.len() {
            return 0..0;
        }
        let mut range = 0..self.len();
        for (col_idx, &val) in eq_prefix.iter().enumerate() {
            if range.is_empty() {
                return range;
            }
            range = self.cols[col_idx].eq_range_in(range, val);
        }
        range
    }

    /// Single-range $O(\log N)$ scan for an equality prefix on `cols[0..eq_prefix.len()]`
    /// combined with a trailing range predicate (`Eq`, `Lt`, `Lte`, `Gt`, `Gte`, `Between`)
    /// on `cols[eq_prefix.len()]`.
    ///
    /// The returned row range is already sorted ascending by `(cols[eq_prefix.len()], ..., doc_id)`,
    /// enabling zero-sort `ORDER BY` pushdown.
    pub fn prefix_eq_and_range(
        &self,
        eq_prefix: &[CompositeVal<'_>],
        op: CompositeRangeOp,
        val: CompositeVal<'_>,
        hi_val: Option<CompositeVal<'_>>,
    ) -> Range<usize> {
        let range_col_idx = eq_prefix.len();
        if range_col_idx >= self.cols.len() || val.is_nan() {
            return 0..0;
        }
        let base = self.prefix_eq_range(eq_prefix);
        if base.is_empty() {
            return base;
        }
        let col = &self.cols[range_col_idx];
        let limit = col.non_nan_end_in(base.clone());
        let finite = base.start..limit;
        match op {
            CompositeRangeOp::Eq => col.eq_range_in(finite, val),
            CompositeRangeOp::Lt => finite.start..col.lower_bound_in(finite, val),
            CompositeRangeOp::Lte => finite.start..col.upper_bound_in(finite, val),
            CompositeRangeOp::Gt => col.upper_bound_in(finite, val)..limit,
            CompositeRangeOp::Gte => col.lower_bound_in(finite, val)..limit,
            CompositeRangeOp::Between => {
                let Some(hi) = hi_val else {
                    return 0..0;
                };
                if hi.is_nan() || val.cmp_total(&hi) == Ordering::Greater {
                    return 0..0;
                }
                let lo = col.lower_bound_in(finite, val);
                let hi_idx = col.upper_bound_in(lo..limit, hi);
                lo..hi_idx
            }
        }
    }

    /// Slices the document IDs for a sorted row `range` in $O(1)$ time.
    #[inline]
    pub fn doc_ids_in_range(&self, range: Range<usize>) -> DocIds<'a> {
        self.doc_ids.slice(range)
    }

    #[inline]
    fn cmp_rows_keys(&self, a: usize, b: usize) -> Ordering {
        for col in &self.cols {
            let ord = col.val_unchecked(a).cmp_total(&col.val_unchecked(b));
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }

    /// Visits `range` in descending composite-key order with ascending `doc_id` tie-breaking,
    /// invoking `f(row_idx, doc_id)` until `f` returns `false` or `range` is exhausted.
    pub fn for_each_desc_tie_asc(
        &self,
        range: Range<usize>,
        mut f: impl FnMut(usize, u32) -> bool,
    ) {
        let start = range.start.min(self.len());
        let mut end = range.end.min(self.len());
        while end > start {
            let pivot = end - 1;
            let run_start = start
                + partition_point(end - start, |i| {
                    self.cmp_rows_keys(start + i, pivot) == Ordering::Less
                });
            for idx in run_start..end {
                if !f(idx, self.doc_ids.get(idx).unwrap_or(0)) {
                    return;
                }
            }
            end = run_start;
        }
    }

    /// Returns the first row index inside `range` strictly after `(key, after_doc_id)`
    /// in `(col_idx ASC, doc_id ASC)` order (when `range` has fixed earlier prefix columns).
    pub fn keyset_start_asc(
        &self,
        range: Range<usize>,
        col_idx: usize,
        key: CompositeVal<'_>,
        after_doc_id: u32,
    ) -> usize {
        let Some(col) = self.cols.get(col_idx) else {
            return range.end.min(self.len());
        };
        let clamped = range.start.min(self.len())..range.end.min(self.len());
        let eq = col.eq_range_in(clamped, key);
        if eq.is_empty() {
            eq.start
        } else {
            self.doc_ids.first_gt_in_range(eq, after_doc_id)
        }
    }

    /// Computes `(same_key_tail, smaller_keys_end)` within `range` for
    /// `(col_idx DESC, doc_id ASC)` keyset pagination.
    pub fn keyset_start_desc(
        &self,
        range: Range<usize>,
        col_idx: usize,
        key: CompositeVal<'_>,
        after_doc_id: u32,
    ) -> (Range<usize>, usize) {
        let clamped = range.start.min(self.len())..range.end.min(self.len());
        let Some(col) = self.cols.get(col_idx) else {
            return (0..0, clamped.start);
        };
        let eq = col.eq_range_in(clamped, key);
        let tail = if eq.is_empty() {
            0..0
        } else {
            let start = self.doc_ids.first_gt_in_range(eq.clone(), after_doc_id);
            start..eq.end
        };
        (tail, eq.start)
    }
}
