//! Zero-copy, 8-byte aligned, little-endian flat SSTable binary format (`JIDX0005`).
//!
//! # Overview
//!
//! An index is stored in two logical parts — a pre-validated UTF-8 `raw_docs`
//! string and an 8-byte aligned `tables` buffer ending with a fixed 64-byte
//! checksummed footer — supporting zero-leak open ([`split_unified_bytes`]),
//! $O(1)$ zero-UTF8-recheck [`SstableView::doc_str`], lossless mixed `Int + Float`
//! columns, $O(1)$ covering-index `value_for_doc` lookups across all scalar types,
//! Unicode-accurate `ILIKE`, explicit 3-state presence bitmaps, multi-column
//! [`CompositeTable`]s, and embedded full-text binary blobs.

#![allow(dead_code)]

mod bool_table;
mod columns;
mod columns_parallel;
mod composite;
mod composite_write;
mod encoding;
mod ext_dir;
mod float_table;
mod layout;
mod parallel;
mod presence;
mod reader;
mod string_table;
mod tables;
mod types;
mod validate;
mod writer;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_v5;

pub use crate::num::encode_f64;
pub use bool_table::BoolTable;
pub use composite::{
    CompositeColumn, CompositeOwnedVal, CompositeRangeOp, CompositeTable, CompositeVal,
};
pub use encoding::{
    bitmap_byte_len, contains_bytes_swar, glob_match, glob_match_ci, prefix8, set_bitmap_bit,
};
pub use float_table::FloatTable;
pub use parallel::{
    write_sstable_parallel, write_sstable_parallel_v5, write_sstable_parallel_v5_with_threads,
    write_sstable_parallel_with_threads, write_tables_only_parallel_trusted_with_meta,
    write_tables_only_parallel_v5_trusted_with_meta,
};
pub use presence::DocIds;
pub use reader::{SstableView, split_unified_bytes};
pub use string_table::StringTable;
pub use tables::{FieldTable, IntTable};
pub use types::{
    ColumnData, ColumnFlags, CompactStrRef, DocInput, DocSpansMode, FOOTER_SIZE, FORMAT_VERSION,
    FieldColumn, FieldId, FieldMeta, FieldRecord, FieldType, HeaderInfo, MAGIC,
};
pub use writer::{SstableWriter, stream_unified_parts};

#[cfg(test)]
pub(crate) use encoding::{checksum64, contains_ci};
#[cfg(test)]
pub(crate) use parallel::write_tables_only_parallel;
#[cfg(test)]
pub(crate) use writer::stream_unified_sstable;

pub(crate) use types::{
    DOC_SPANS_MODE_FLAGS_MASK, ENCODING_DEFAULT, ENCODING_INT32, ENCODING_MIXED_NUMBER,
    ENCODING_STRING_INLINE_SHORT, ENCODING_STRING_RAW_REF, FIELD_DIR_ENTRY_FIXED_SIZE,
    FLAG_ALL_PRESENT, FLAG_HAS_NULL_BITMAP, FLAG_HAS_PRESENT_BITMAP, FLAG_MULTIVALUE,
    FOOTER_FLAG_DOC_OFFSETS_U32, FOOTER_FLAG_HAS_EXTENSIONS, FOOTER_FLAG_SPANS_U32,
    FOOTER_FLAG_SPANS_U64, KEY_ENC_MASK, KNOWN_FOOTER_FLAGS, PARALLEL_COLUMN_CHUNK_THRESHOLD,
    PARALLEL_WRITE_THRESHOLD, RANK_FLAG_U16, RANK_FLAG_U32, RANK_FLAGS_MASK, choose_rank_flag,
    rank_array_byte_len,
};
