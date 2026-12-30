//! Format version constants, encoding flags, and core metadata / input types for `JIDX0005`.

use std::borrow::Cow;

use crate::error::{Error, Result};
use crate::num::NumberKey;

/// Minimum total output size (bytes) before parallel serialization fans out
/// across multiple OS threads via [`std::thread::scope`].
pub(crate) const PARALLEL_WRITE_THRESHOLD: usize = 256 * 1024;

/// Minimum entry count in a single column before splitting its output arrays
/// across multiple parallel work-stealing tasks.
pub(crate) const PARALLEL_COLUMN_CHUNK_THRESHOLD: usize = 32_768;

/// 8-byte magic tag in the trailing 64-byte footer identifying a `json_indexer_v2`
/// v5 SSTable file (`JIDX0005`).
pub const MAGIC: &[u8; 8] = b"JIDX0005";

/// Current binary format version stored in the 64-byte footer.
pub const FORMAT_VERSION: u32 = 5;

/// Fixed size of the trailing 64-byte file footer in bytes.
pub const FOOTER_SIZE: usize = 64;

/// Fixed byte size of the leading fields in each field-directory entry before the UTF-8 name.
pub(crate) const FIELD_DIR_ENTRY_FIXED_SIZE: usize = 24;

/// Footer flag: `tables` starts with `[u32; doc_count + 1]` contiguous offsets (`raw_docs_len <= u32::MAX`).
pub(crate) const FOOTER_FLAG_DOC_OFFSETS_U32: u32 = 1 << 0;

/// Footer flag: `tables` starts with `[(start: u32, len: u32); doc_count]` spans into `raw_docs`.
pub(crate) const FOOTER_FLAG_SPANS_U32: u32 = 1 << 1;

/// Footer flag: `tables` starts with `[(start: u64, len: u64); doc_count]` spans into `raw_docs`.
pub(crate) const FOOTER_FLAG_SPANS_U64: u32 = 1 << 2;

/// Footer flag: `tables` carries a trailing extensions directory (composite indexes and/or
/// embedded full-text blobs) plus an 8-byte `ext_dir_off` trailer at `tables_len - 8`.
pub(crate) const FOOTER_FLAG_HAS_EXTENSIONS: u32 = 1 << 3;

/// Mask of footer flag bits encoding [`DocSpansMode`].
pub(crate) const DOC_SPANS_MODE_FLAGS_MASK: u32 =
    FOOTER_FLAG_DOC_OFFSETS_U32 | FOOTER_FLAG_SPANS_U32 | FOOTER_FLAG_SPANS_U64;

/// Mask of all recognized footer flag bits.
pub(crate) const KNOWN_FOOTER_FLAGS: u32 = DOC_SPANS_MODE_FLAGS_MASK | FOOTER_FLAG_HAS_EXTENSIONS;

/// Bitmask for key physical encoding within a field directory entry's `encoding` byte (bits `0..=1`).
pub(crate) const KEY_ENC_MASK: u8 = 0b0000_0011;

/// Default physical key encoding (`Int64`, `Float64`, `BoolU8`, `StringBlob`).
pub(crate) const ENCODING_DEFAULT: u8 = 0;

/// Compact physical key encoding for `FieldType::Int` when every key fits in `i32::MIN..=i32::MAX`.
pub(crate) const ENCODING_INT32: u8 = 1;

/// Lossless physical key encoding for `FieldType::Float` storing exact `(is_float: u8, payload: u64)`
/// pairs (`i64` LE or `encode_f64` LE) sorted under [`NumberKey::cmp_total`].
pub(crate) const ENCODING_MIXED_NUMBER: u8 = 1;

/// Compact physical key encoding for `FieldType::String` when every string has byte length `<= 8`.
pub(crate) const ENCODING_STRING_INLINE_SHORT: u8 = 1;

/// Zero-copy physical key encoding for `FieldType::String` referencing `raw_docs` + `escaped_blob`.
pub(crate) const ENCODING_STRING_RAW_REF: u8 = 2;

/// Physical encoding flag (on scalar tables): dense inverse rank
/// array `pos_by_doc: [u16; doc_count]` (`u16::MAX` sentinel for missing/null).
pub(crate) const RANK_FLAG_U16: u8 = 1 << 2;

/// Physical encoding flag (on scalar tables): dense inverse rank
/// array `pos_by_doc: [u32; doc_count]` (`u32::MAX` sentinel for missing/null).
pub(crate) const RANK_FLAG_U32: u8 = 1 << 3;

/// Bitmask of inverse-rank width flags in a field's `encoding` byte.
pub(crate) const RANK_FLAGS_MASK: u8 = RANK_FLAG_U16 | RANK_FLAG_U32;

/// Encoding flag: field holds multi-valued array elements (1-to-many `(elem, doc_id)` entries).
pub(crate) const FLAG_MULTIVALUE: u8 = 1 << 4;

/// Encoding flag: table tail includes a bit-packed `null_bitmap` for explicit JSON `null`s.
pub(crate) const FLAG_HAS_NULL_BITMAP: u8 = 1 << 5;

/// Encoding flag: table tail includes a bit-packed `present_bitmap` for non-null presence.
pub(crate) const FLAG_HAS_PRESENT_BITMAP: u8 = 1 << 6;

/// Encoding flag: every document `0..doc_count` is present non-null (0 bitmap bytes stored).
pub(crate) const FLAG_ALL_PRESENT: u8 = 1 << 7;

/// Selects the inverse-rank encoding flag for a scalar column table.
#[inline]
pub(crate) const fn choose_rank_flag(
    doc_count: usize,
    entry_count: usize,
    is_multivalue: bool,
) -> u8 {
    if is_multivalue || doc_count == 0 || entry_count >= u32::MAX as usize {
        0
    } else if entry_count < u16::MAX as usize {
        RANK_FLAG_U16
    } else {
        RANK_FLAG_U32
    }
}

/// Computes the unaligned byte length of `pos_by_doc` for a given rank flag.
#[inline]
pub(crate) fn rank_array_byte_len(rank_flag: u8, doc_count: usize) -> Option<usize> {
    match rank_flag {
        0 => Some(0),
        RANK_FLAG_U16 => doc_count.checked_mul(2),
        RANK_FLAG_U32 => doc_count.checked_mul(4),
        _ => None,
    }
}

// ============================================================================
// Core Metadata & Input Types
// ============================================================================

/// The indexed scalar value type of a field stored in an SSTable.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[repr(u8)]
pub enum FieldType {
    /// 64-bit signed integer (`i64`).
    Int = 0,
    /// 64-bit IEEE-754 floating-point number (`f64`), stored via order-preserving IEEE-754 encoding.
    Float = 1,
    /// UTF-8 string, stored with 8-byte big-endian `prefix8` acceleration.
    String = 2,
    /// Boolean (`false` = 0, `true` = 1).
    Bool = 3,
}

impl FieldType {
    /// Decodes a 1-byte wire tag into a [`FieldType`].
    #[inline]
    pub const fn from_u8(tag: u8) -> Option<Self> {
        match tag {
            0 => Some(Self::Int),
            1 => Some(Self::Float),
            2 => Some(Self::String),
            3 => Some(Self::Bool),
            _ => None,
        }
    }

    /// Returns the 1-byte wire tag for this [`FieldType`].
    #[inline]
    pub const fn as_u8(self) -> u8 {
        self as u8
    }
}

/// Opaque, zero-cost typed handle identifying an indexed field by its slot in
/// the SSTable field directory.
///
/// Resolving a field name once via `Index::field_id` avoids repeated string
/// comparisons on hot query loops: subsequent lookups are direct $O(1)$ array
/// index operations.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct FieldId(usize);

impl FieldId {
    /// Constructs a [`FieldId`] for an internal directory slot.
    #[inline]
    pub(crate) const fn new(index: usize) -> Self {
        Self(index)
    }

    /// Returns the 0-based directory slot index of this handle.
    #[inline]
    pub(crate) const fn index(self) -> usize {
        self.0
    }
}

/// How document byte ranges are stored at the start of the `tables` section.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DocSpansMode {
    /// `[u64; doc_count + 1]` contiguous offsets into `raw_docs`.
    ContiguousU64,
    /// Compact `[u32; doc_count + 1]` contiguous offsets (`raw_docs_len <= u32::MAX`).
    ContiguousU32,
    /// `[(start: u32, len: u32); doc_count]` spans into `raw_docs`.
    SpansU32,
    /// `[(start: u64, len: u64); doc_count]` spans into `raw_docs`.
    SpansU64,
}

impl DocSpansMode {
    /// Returns `true` if this mode stores `(start, len)` span pairs rather than
    /// contiguous prefix-sum offsets.
    #[inline]
    pub const fn is_split(self) -> bool {
        matches!(self, Self::SpansU32 | Self::SpansU64)
    }

    /// Encodes this mode into its 32-bit footer flags word.
    #[inline]
    pub(crate) const fn to_flags(self) -> u32 {
        match self {
            Self::ContiguousU64 => 0,
            Self::ContiguousU32 => FOOTER_FLAG_DOC_OFFSETS_U32,
            Self::SpansU32 => FOOTER_FLAG_SPANS_U32,
            Self::SpansU64 => FOOTER_FLAG_SPANS_U64,
        }
    }
}

/// Lifetime-free, validated summary of the 64-byte `JIDX0005` SSTable footer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeaderInfo {
    /// Total number of raw JSON documents stored in the SSTable.
    pub doc_count: u32,
    /// Total number of indexed fields in the field directory.
    pub field_count: u32,
    /// Exact UTF-8 byte length of `raw_docs`.
    pub raw_docs_len: usize,
    /// 8-byte aligned byte offset where `tables` starts in a unified file (`align8(raw_docs_len)`).
    pub tables_off: usize,
    /// Byte length of the `tables` body before the 64-byte footer (multiple of 8).
    pub tables_len: usize,
    /// Byte offset of `field_dir` relative to the start of `tables` (multiple of 8).
    pub field_dir_off: usize,
    /// Encoding of document locations (`ContiguousU64`, `ContiguousU32`, `SpansU32`, or `SpansU64`).
    pub doc_spans_mode: DocSpansMode,
    /// `true` if `tables` carries a trailing extensions directory (composite indexes and/or
    /// embedded full-text blobs) with an 8-byte `ext_dir_off` trailer at `tables_len - 8`.
    pub has_extensions: bool,
    /// 64-bit full-file integrity checksum stored in the footer (`0` for in-memory split tables).
    pub checksum: u64,
}

/// Lifetime-free, compact directory record for a single indexed field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldRecord {
    /// Byte offset of the field's UTF-8 name relative to the start of `tables`.
    pub name_off: usize,
    /// Byte length of the field's UTF-8 name.
    pub name_len: usize,
    /// Indexed scalar type of this field's SSTable.
    pub field_type: FieldType,
    /// Packed physical table encoding, rank width, multivalue, and presence-bitmap flags.
    pub encoding: u8,
    /// 8-byte aligned byte offset of the field's table relative to the start of `tables`.
    pub table_off: usize,
    /// Total byte length of the field's table (including trailing alignment padding).
    pub table_len: usize,
    /// Number of indexed `(key, doc_id)` entries stored in the table.
    pub entry_count: u32,
}

impl FieldRecord {
    /// Returns `true` if this field indexes multi-valued JSON arrays.
    #[inline]
    pub const fn is_multivalue(&self) -> bool {
        (self.encoding & FLAG_MULTIVALUE) != 0
    }

    /// Returns `true` if this field's table stores an explicit `null_bitmap`.
    #[inline]
    pub const fn has_null_bitmap(&self) -> bool {
        (self.encoding & FLAG_HAS_NULL_BITMAP) != 0
    }

    /// Returns `true` if this field's table stores an explicit `present_bitmap`.
    #[inline]
    pub const fn has_present_bitmap(&self) -> bool {
        (self.encoding & FLAG_HAS_PRESENT_BITMAP) != 0
    }
}

/// Directory metadata describing a single indexed field inside an [`super::SstableView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FieldMeta<'a> {
    /// Field name (or dot-separated JSON path, e.g. `"title"` or `"user.city"`).
    pub name: &'a str,
    /// Indexed scalar type of this field's SSTable.
    pub field_type: FieldType,
    /// `true` if this field indexes multi-valued JSON arrays.
    pub is_multivalue: bool,
    /// 8-byte aligned byte offset of the field's table relative to `tables`.
    pub table_off: u64,
    /// Total byte length of the field's table (including trailing alignment padding).
    pub table_len: u64,
    /// Number of indexed `(key, doc_id)` entries stored in the table.
    pub entry_count: u32,
}

/// Borrowed document source passed to [`super::write_sstable_parallel`].
#[derive(Debug, Clone, Copy)]
pub enum DocInput<'a> {
    /// Contiguous source buffer paired with `(start, end)` byte spans per document.
    Spans {
        /// Contiguous source JSON buffer.
        source: &'a [u8],
        /// `(start, end)` byte ranges slicing into `source`.
        spans: &'a [(usize, usize)],
    },
    /// Slice of independently owned document buffers.
    Owned(&'a [Vec<u8>]),
    /// Slice of borrowed document slices.
    Slices(&'a [&'a [u8]]),
}

impl<'a> DocInput<'a> {
    #[inline]
    pub(crate) fn len(&self) -> usize {
        match self {
            Self::Spans { spans, .. } => spans.len(),
            Self::Owned(docs) => docs.len(),
            Self::Slices(docs) => docs.len(),
        }
    }

    #[inline]
    pub(crate) fn doc_len(&self, idx: usize) -> Result<usize> {
        match self {
            Self::Spans { source, spans } => {
                let (s, e) = spans[idx];
                if s > e || e > source.len() {
                    return Err(Error::InvalidFormat(format!(
                        "document span ({s}, {e}) out of bounds for source length {}",
                        source.len()
                    )));
                }
                Ok(e - s)
            }
            Self::Owned(docs) => Ok(docs[idx].len()),
            Self::Slices(docs) => Ok(docs[idx].len()),
        }
    }

    #[inline]
    pub(crate) fn get(&self, idx: usize) -> &'a [u8] {
        match self {
            Self::Spans { source, spans } => {
                let (s, e) = spans[idx];
                &source[s..e]
            }
            Self::Owned(docs) => docs[idx].as_slice(),
            Self::Slices(docs) => docs[idx],
        }
    }
}

/// Compact 24-byte string entry referencing either an unescaped UTF-8 slice
/// inside `raw_source` or an escaped UTF-8 slice inside `escaped_arena`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CompactStrRef {
    /// Big-endian 8-byte inline prefix ([`super::prefix8`]).
    pub prefix: u64,
    /// Byte offset inside `raw_source` (unescaped) or `escaped_arena` (escaped).
    pub offset: u32,
    /// Byte length in bits `0..31`; bit 31 ([`Self::ESCAPED_FLAG`]) set when stored in `escaped_arena`.
    pub len_and_flag: u32,
    /// Document ID owning this string entry.
    pub doc_id: u32,
}

impl CompactStrRef {
    /// Bit 31 of `len_and_flag`, indicating the slice resides in `escaped_arena`.
    pub const ESCAPED_FLAG: u32 = 1 << 31;

    /// Creates a reference to an unescaped UTF-8 slice inside `raw_source`.
    #[inline]
    pub const fn raw(prefix: u64, offset: u32, len: u32, doc_id: u32) -> Self {
        Self {
            prefix,
            offset,
            len_and_flag: len & !Self::ESCAPED_FLAG,
            doc_id,
        }
    }

    /// Creates a reference to an unescaped UTF-8 slice inside `escaped_arena`.
    #[inline]
    pub const fn escaped(prefix: u64, offset: u32, len: u32, doc_id: u32) -> Self {
        Self {
            prefix,
            offset,
            len_and_flag: (len & !Self::ESCAPED_FLAG) | Self::ESCAPED_FLAG,
            doc_id,
        }
    }

    /// Returns the byte length of the referenced UTF-8 string.
    #[inline]
    pub const fn len(self) -> usize {
        (self.len_and_flag & !Self::ESCAPED_FLAG) as usize
    }

    /// Returns `true` if the referenced string is empty.
    #[inline]
    pub const fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Returns `true` if the slice resides in `escaped_arena` rather than `raw_source`.
    #[inline]
    pub const fn is_escaped(self) -> bool {
        (self.len_and_flag & Self::ESCAPED_FLAG) != 0
    }

    /// Resolves the referenced byte slice from either `raw_source` or `escaped_arena`.
    #[inline]
    pub fn as_bytes<'a>(self, raw_source: &'a [u8], escaped_arena: &'a [u8]) -> Option<&'a [u8]> {
        let start = self.offset as usize;
        let end = start.checked_add(self.len())?;
        if self.is_escaped() {
            escaped_arena.get(start..end)
        } else {
            raw_source.get(start..end)
        }
    }

    /// Resolves the referenced UTF-8 `&str` from either `raw_source` or `escaped_arena`.
    #[inline]
    pub fn as_str<'a>(self, raw_source: &'a [u8], escaped_arena: &'a [u8]) -> Option<&'a str> {
        std::str::from_utf8(self.as_bytes(raw_source, escaped_arena)?).ok()
    }
}

/// Optional 3-state presence metadata (`null` vs `present` vs `missing`) and
/// multi-value flag attached to a field column during SSTable serialization.
#[derive(Debug, Clone, Copy, Default)]
pub struct ColumnFlags<'a> {
    /// `true` if this field indexes multi-valued JSON arrays (multiple `(elem, doc_id)` per doc).
    pub is_multivalue: bool,
    /// Optional bit-packed `null_bitmap` (`doc_count.div_ceil(8)` bytes, LSB-first).
    /// Bit `id` is 1 iff document `id` had explicit JSON `null` for this field.
    pub null_bitmap: Option<&'a [u8]>,
    /// Optional bit-packed `present_bitmap` (`doc_count.div_ceil(8)` bytes, LSB-first).
    /// Bit `id` is 1 iff document `id` has a present non-null scalar or array (including `[]`).
    ///
    /// When `None`, the serializer infers presence automatically from the column's entries.
    pub present_bitmap: Option<&'a [u8]>,
}

/// Typed, borrowed pre-sorted column payload for one indexed field.
#[derive(Debug, Clone, Copy)]
pub enum ColumnData<'a> {
    /// Pre-sorted `i64` entries in ascending `(key, doc_id)` order.
    Int(&'a [(i64, u32)]),
    /// Pre-sorted `f64` entries in ascending `(encode_f64(key), doc_id)` order.
    Float(&'a [(f64, u32)]),
    /// Pre-sorted `f64` entries already encoded via [`super::encode_f64`].
    EncodedFloat(&'a [(u64, u32)]),
    /// Pre-sorted lossless mixed numeric (`Int(i64)` + `Float(f64)`) entries sorted in
    /// ascending `(TotalNumber(key), doc_id)` order (preserves exact `i64` above `2^53`).
    MixedNumber(&'a [(NumberKey, u32)]),
    /// Pre-sorted boolean entries in ascending `(key, doc_id)` order (`false` before `true`).
    Bool(&'a [(bool, u32)]),
    /// Pre-sorted string slices (`&str`) in ascending lexicographical `(key, doc_id)` order.
    String(&'a [(&'a str, u32)]),
    /// Pre-sorted `(prefix8, Cow<str>, doc_id)` tuples.
    PrefixedString(&'a [(u64, Cow<'a, str>, u32)]),
    /// Pre-sorted 24-byte [`CompactStrRef`] entries backed by `raw_source` and `escaped_arena`.
    CompactString {
        /// Contiguous raw JSON buffer for unescaped string slices.
        raw_source: &'a [u8],
        /// Auxiliary arena buffer for escaped UTF-8 strings.
        escaped_arena: &'a [u8],
        /// Sorted [`CompactStrRef`] entries in ascending `(str, doc_id)` order.
        entries: &'a [CompactStrRef],
    },
}

/// Borrowed, pre-sorted column specification passed to parallel SSTable writers.
#[derive(Debug, Clone, Copy)]
pub struct FieldColumn<'a> {
    /// Indexed field name (or dot-separated JSON path).
    pub name: &'a str,
    /// Typed pre-sorted `(key, doc_id)` entries.
    pub data: ColumnData<'a>,
    /// Multi-value flag and optional 3-state presence bitmaps.
    pub flags: ColumnFlags<'a>,
}

impl<'a> FieldColumn<'a> {
    /// Creates a scalar `Int` column with default inferred presence.
    #[inline]
    pub const fn int(name: &'a str, entries: &'a [(i64, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::Int(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a scalar `Float` column with default inferred presence.
    #[inline]
    pub const fn float(name: &'a str, entries: &'a [(f64, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::Float(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a pre-encoded `Float` column with default inferred presence.
    #[inline]
    pub const fn encoded_float(name: &'a str, entries: &'a [(u64, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::EncodedFloat(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a lossless mixed numeric (`Int` + `Float`) column with default inferred presence.
    #[inline]
    pub const fn mixed_number(name: &'a str, entries: &'a [(NumberKey, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::MixedNumber(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a scalar `Bool` column with default inferred presence.
    #[inline]
    pub const fn bool(name: &'a str, entries: &'a [(bool, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::Bool(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a scalar `String` column with default inferred presence.
    #[inline]
    pub const fn string(name: &'a str, entries: &'a [(&'a str, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::String(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a `PrefixedString` column with default inferred presence.
    #[inline]
    pub const fn prefixed_string(name: &'a str, entries: &'a [(u64, Cow<'a, str>, u32)]) -> Self {
        Self {
            name,
            data: ColumnData::PrefixedString(entries),
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Creates a `CompactString` column with default inferred presence.
    #[inline]
    pub const fn compact_string(
        name: &'a str,
        raw_source: &'a [u8],
        escaped_arena: &'a [u8],
        entries: &'a [CompactStrRef],
    ) -> Self {
        Self {
            name,
            data: ColumnData::CompactString {
                raw_source,
                escaped_arena,
                entries,
            },
            flags: ColumnFlags {
                is_multivalue: false,
                null_bitmap: None,
                present_bitmap: None,
            },
        }
    }

    /// Attaches explicit [`ColumnFlags`] (`is_multivalue`, `null_bitmap`, `present_bitmap`).
    #[inline]
    pub const fn with_flags(mut self, flags: ColumnFlags<'a>) -> Self {
        self.flags = flags;
        self
    }

    #[inline]
    pub(crate) const fn field_type(&self) -> FieldType {
        match self.data {
            ColumnData::Int(_) => FieldType::Int,
            ColumnData::Float(_) | ColumnData::EncodedFloat(_) | ColumnData::MixedNumber(_) => {
                FieldType::Float
            }
            ColumnData::Bool(_) => FieldType::Bool,
            ColumnData::String(_)
            | ColumnData::PrefixedString(_)
            | ColumnData::CompactString { .. } => FieldType::String,
        }
    }

    #[inline]
    pub(crate) const fn entry_len(&self) -> usize {
        match self.data {
            ColumnData::Int(e) => e.len(),
            ColumnData::Float(e) => e.len(),
            ColumnData::EncodedFloat(e) => e.len(),
            ColumnData::MixedNumber(e) => e.len(),
            ColumnData::Bool(e) => e.len(),
            ColumnData::String(e) => e.len(),
            ColumnData::PrefixedString(e) => e.len(),
            ColumnData::CompactString { entries, .. } => entries.len(),
        }
    }
}
