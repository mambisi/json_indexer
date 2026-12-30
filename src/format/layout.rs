//! Column layout planning, presence-bitmap packing, `JIDX0005` extensions
//! directory planning, and low-level doc/directory slice writers.

use std::ops::Range;

use crate::ds::FlatSet;
use crate::error::{Error, Result};

use super::composite::CompositeColumn;
use super::composite_write::PlannedCompositeLayout;
use super::encoding::{
    align8_checked, bitmap_byte_len, bitmap_padded_len, count_bitmap_bits, set_bitmap_bit,
};
use super::ext_dir::{EXT_DIR_ENTRY_FIXED_SIZE, EXT_DIR_HEADER_SIZE};
use super::{
    ColumnData, ColumnFlags, DocInput, ENCODING_DEFAULT, ENCODING_INT32, ENCODING_MIXED_NUMBER,
    ENCODING_STRING_INLINE_SHORT, ENCODING_STRING_RAW_REF, FIELD_DIR_ENTRY_FIXED_SIZE,
    FLAG_ALL_PRESENT, FLAG_HAS_NULL_BITMAP, FLAG_HAS_PRESENT_BITMAP, FLAG_MULTIVALUE, FieldColumn,
    FieldType, choose_rank_flag, rank_array_byte_len,
};

/// Pre-computed layout metadata for one field table during serialization.
pub(crate) struct PlannedFieldLayout<'a> {
    pub(crate) name: &'a str,
    pub(crate) field_type: FieldType,
    pub(crate) encoding: u8,
    pub(crate) entry_count: u32,
    pub(crate) table_off: usize,
    pub(crate) table_len: usize,
    pub(crate) core_len: usize,
    pub(crate) blob_len: usize,
}

/// Pre-computed layout metadata for one embedded composite table.
pub(crate) struct PlannedCompositeEntry<'a> {
    pub(crate) name: &'a str,
    pub(crate) num_cols: u16,
    pub(crate) num_rows: u32,
    pub(crate) table_off: usize,
    pub(crate) layout: PlannedCompositeLayout,
}

/// Pre-computed layout metadata for one embedded full-text blob.
pub(crate) struct PlannedFullTextEntry<'a> {
    pub(crate) field: &'a str,
    pub(crate) blob_off: usize,
    pub(crate) blob_len: usize,
    pub(crate) padded_len: usize,
}

/// Pre-computed layout for all optional `JIDX0005` extensions (composites + full-text blobs).
pub(crate) struct PlannedExtensions<'a> {
    pub(crate) composites: Vec<PlannedCompositeEntry<'a>>,
    pub(crate) fulltexts: Vec<PlannedFullTextEntry<'a>>,
    pub(crate) ext_dir_len: usize,
    pub(crate) has_extensions: bool,
}

/// Computes presence + multivalue flag bits and trailing bitmap byte size for a column.
pub(crate) fn plan_presence_flags(
    name: &str,
    flags: ColumnFlags<'_>,
    doc_count: usize,
    entry_count: usize,
) -> Result<(u8, usize)> {
    let min_bm = bitmap_byte_len(doc_count);
    let padded_bm = bitmap_padded_len(doc_count)
        .ok_or_else(|| Error::CapacityExceeded(format!("bitmap size overflow for '{name}'")))?;

    let mut enc_bits = if flags.is_multivalue {
        FLAG_MULTIVALUE
    } else {
        0u8
    };

    let mut has_null = false;
    if let Some(nb) = flags.null_bitmap {
        if nb.len() < min_bm {
            return Err(Error::InvalidFormat(format!(
                "null_bitmap for '{name}' too short: {} < {min_bm}",
                nb.len()
            )));
        }
        if doc_count > 0 && count_bitmap_bits(nb, doc_count) > 0 {
            has_null = true;
            enc_bits |= FLAG_HAS_NULL_BITMAP;
        }
    }

    let mut extra_bytes = if has_null { padded_bm } else { 0 };

    if doc_count > 0 {
        if let Some(pb) = flags.present_bitmap {
            if pb.len() < min_bm {
                return Err(Error::InvalidFormat(format!(
                    "present_bitmap for '{name}' too short: {} < {min_bm}",
                    pb.len()
                )));
            }
            let pcount = count_bitmap_bits(pb, doc_count);
            if pcount == doc_count && !has_null {
                enc_bits |= FLAG_ALL_PRESENT;
            } else if pcount > 0 {
                enc_bits |= FLAG_HAS_PRESENT_BITMAP;
                extra_bytes = extra_bytes
                    .checked_add(padded_bm)
                    .ok_or_else(|| Error::CapacityExceeded("bitmap length overflow".to_string()))?;
            }
        } else if !flags.is_multivalue {
            if entry_count == doc_count && !has_null {
                enc_bits |= FLAG_ALL_PRESENT;
            } else if entry_count > 0 {
                enc_bits |= FLAG_HAS_PRESENT_BITMAP;
                extra_bytes = extra_bytes
                    .checked_add(padded_bm)
                    .ok_or_else(|| Error::CapacityExceeded("bitmap length overflow".to_string()))?;
            }
        } else if entry_count > 0 {
            enc_bits |= FLAG_HAS_PRESENT_BITMAP;
            extra_bytes = extra_bytes
                .checked_add(padded_bm)
                .ok_or_else(|| Error::CapacityExceeded("bitmap length overflow".to_string()))?;
        }
    }

    Ok((enc_bits, extra_bytes))
}

/// Copies a bitmap slice of `doc_count` valid bits into `dst` (clearing trailing bits).
#[inline]
pub(crate) fn copy_masked_bitmap(src: &[u8], doc_count: usize, dst: &mut [u8]) {
    let min_bytes = bitmap_byte_len(doc_count);
    dst[..min_bytes].copy_from_slice(&src[..min_bytes]);
    let rem = doc_count & 7;
    if rem > 0 && min_bytes > 0 {
        dst[min_bytes - 1] &= (1u8 << rem) - 1;
    }
}

/// Writes the optional trailing `present_bitmap` and `null_bitmap` slices into `tail_dst`.
pub(crate) fn write_presence_tail(
    col: &FieldColumn<'_>,
    encoding: u8,
    doc_count: usize,
    tail_dst: &mut [u8],
) {
    let padded_bm = bitmap_padded_len(doc_count).expect("bitmap padded len pre-validated");
    let mut cursor = 0usize;

    if (encoding & FLAG_HAS_PRESENT_BITMAP) != 0 {
        let dst = &mut tail_dst[cursor..cursor + padded_bm];
        if let Some(pb) = col.flags.present_bitmap {
            copy_masked_bitmap(pb, doc_count, dst);
        } else {
            match col.data {
                ColumnData::Int(e) => {
                    for &(_, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::Float(e) => {
                    for &(_, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::EncodedFloat(e) => {
                    for &(_, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::MixedNumber(e) => {
                    for &(_, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::Bool(e) => {
                    for &(_, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::String(e) => {
                    for &(_, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::PrefixedString(e) => {
                    for &(_, _, id) in e {
                        set_bitmap_bit(dst, id);
                    }
                }
                ColumnData::CompactString { entries, .. } => {
                    for &e in entries {
                        set_bitmap_bit(dst, e.doc_id);
                    }
                }
            }
        }
        cursor += padded_bm;
    }

    if (encoding & FLAG_HAS_NULL_BITMAP) != 0
        && let Some(nb) = col.flags.null_bitmap
    {
        copy_masked_bitmap(nb, doc_count, &mut tail_dst[cursor..cursor + padded_bm]);
    }
}

/// Adds an aligned inverse rank array byte length to an already 8-byte aligned payload length.
#[inline]
fn add_aligned_rank(rank_off: usize, rank_len: usize, label: &str) -> Result<usize> {
    align8_checked(
        rank_off
            .checked_add(rank_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("{label} rank end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("{label} rank align overflow")))
}

/// Plans exact 8-byte aligned offsets and encodings for all `fields` plus optional
/// `composites` and `fulltext_blobs` starting at `start_off`.
///
/// Returns `(planned_fields, planned_ext, field_dir_off, field_dir_len, ext_dir_off, total_tables_len)`.
#[allow(clippy::type_complexity)]
pub(crate) fn plan_all_layouts<'a>(
    fields: &[FieldColumn<'a>],
    composites: &[CompositeColumn<'a>],
    fulltext_blobs: &[(&'a str, &'a [u8])],
    doc_count: usize,
    start_off: usize,
    allow_raw_ref: bool,
    trusted: bool,
) -> Result<(
    Vec<PlannedFieldLayout<'a>>,
    PlannedExtensions<'a>,
    usize,
    usize,
    usize,
    usize,
)> {
    let mut cursor = start_off;
    let mut seen_names = FlatSet::with_capacity(fields.len());
    let mut planned = Vec::with_capacity(fields.len());

    for col in fields {
        let name = col.name;
        if name.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema(format!(
                "field name '{name}' exceeds maximum length of {} bytes",
                u16::MAX
            )));
        }
        if !seen_names.insert(name) {
            return Err(Error::InvalidSchema(format!(
                "duplicate indexed field name '{name}'"
            )));
        }
        let n = col.entry_len();
        let entry_count = u32::try_from(n).map_err(|_| {
            Error::CapacityExceeded(format!("field '{name}' entry count exceeds u32::MAX"))
        })?;
        let (presence_bits, presence_bytes) =
            plan_presence_flags(name, col.flags, doc_count, n)?;
        let rank_flag = choose_rank_flag(doc_count, n, col.flags.is_multivalue);
        let rank_len = rank_array_byte_len(rank_flag, doc_count)
            .ok_or_else(|| Error::CapacityExceeded(format!("rank overflow for '{name}'")))?;

        let (base_enc, core_len, blob_len) = match col.data {
            ColumnData::Int(entries) => {
                let use_int32 = !entries.is_empty()
                    && entries[0].0 >= i32::MIN as i64
                    && entries[entries.len() - 1].0 <= i32::MAX as i64;
                let rank_off = if use_int32 {
                    let keys_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::CapacityExceeded("int32 keys overflow".to_string()))?;
                    let doc_ids_off = align8_checked(keys_len)
                        .ok_or_else(|| Error::CapacityExceeded("int32 align overflow".to_string()))?;
                    let raw = doc_ids_off
                        .checked_add(
                            n.checked_mul(4).ok_or_else(|| {
                                Error::CapacityExceeded("int32 doc_ids overflow".to_string())
                            })?,
                        )
                        .ok_or_else(|| Error::CapacityExceeded("int32 len overflow".to_string()))?;
                    align8_checked(raw)
                        .ok_or_else(|| Error::CapacityExceeded("int32 align overflow".to_string()))?
                } else {
                    let raw = n
                        .checked_mul(12)
                        .ok_or_else(|| Error::CapacityExceeded("int64 len overflow".to_string()))?;
                    align8_checked(raw)
                        .ok_or_else(|| Error::CapacityExceeded("int64 align overflow".to_string()))?
                };
                let core = add_aligned_rank(rank_off, rank_len, name)?;
                let key_enc = if use_int32 {
                    ENCODING_INT32
                } else {
                    ENCODING_DEFAULT
                };
                (key_enc | rank_flag, core, 0usize)
            }
            ColumnData::Float(_) | ColumnData::EncodedFloat(_) => {
                let raw = n
                    .checked_mul(12)
                    .ok_or_else(|| Error::CapacityExceeded("float len overflow".to_string()))?;
                let rank_off = align8_checked(raw)
                    .ok_or_else(|| Error::CapacityExceeded("float align overflow".to_string()))?;
                let core = add_aligned_rank(rank_off, rank_len, name)?;
                (ENCODING_DEFAULT | rank_flag, core, 0usize)
            }
            ColumnData::MixedNumber(_) => {
                let payloads_off = align8_checked(n)
                    .ok_or_else(|| Error::CapacityExceeded("mixed tags align overflow".to_string()))?;
                let payloads_len = n
                    .checked_mul(8)
                    .ok_or_else(|| Error::CapacityExceeded("mixed payloads overflow".to_string()))?;
                let doc_ids_len = n
                    .checked_mul(4)
                    .ok_or_else(|| Error::CapacityExceeded("mixed doc_ids overflow".to_string()))?;
                let raw = payloads_off
                    .checked_add(payloads_len)
                    .and_then(|v| v.checked_add(doc_ids_len))
                    .ok_or_else(|| Error::CapacityExceeded("mixed table overflow".to_string()))?;
                let rank_off = align8_checked(raw)
                    .ok_or_else(|| Error::CapacityExceeded("mixed align overflow".to_string()))?;
                let core = add_aligned_rank(rank_off, rank_len, name)?;
                (ENCODING_MIXED_NUMBER | rank_flag, core, 0usize)
            }
            ColumnData::Bool(_) => {
                let doc_ids_off = align8_checked(n)
                    .ok_or_else(|| Error::CapacityExceeded("bool align overflow".to_string()))?;
                let raw = doc_ids_off
                    .checked_add(
                        n.checked_mul(4)
                            .ok_or_else(|| Error::CapacityExceeded("bool doc_ids overflow".to_string()))?,
                    )
                    .ok_or_else(|| Error::CapacityExceeded("bool len overflow".to_string()))?;
                let rank_off = align8_checked(raw)
                    .ok_or_else(|| Error::CapacityExceeded("bool align overflow".to_string()))?;
                let core = add_aligned_rank(rank_off, rank_len, name)?;
                (ENCODING_DEFAULT | rank_flag, core, 0usize)
            }
            ColumnData::String(entries) => {
                let (max_len, total_blob) =
                    measure_str_iter(name, entries.iter().map(|&(s, _)| s.len()))?;
                if n > 0 && max_len <= 8 {
                    let rank_off = compute_inline_short_table_len(name, n)?;
                    (
                        ENCODING_STRING_INLINE_SHORT | rank_flag,
                        add_aligned_rank(rank_off, rank_len, name)?,
                        0,
                    )
                } else {
                    let rank_off = compute_string_table_len(name, n, total_blob)?;
                    (
                        ENCODING_DEFAULT | rank_flag,
                        add_aligned_rank(rank_off, rank_len, name)?,
                        total_blob,
                    )
                }
            }
            ColumnData::PrefixedString(entries) => {
                let (max_len, total_blob) =
                    measure_str_iter(name, entries.iter().map(|(_, s, _)| s.len()))?;
                if n > 0 && max_len <= 8 {
                    let rank_off = compute_inline_short_table_len(name, n)?;
                    (
                        ENCODING_STRING_INLINE_SHORT | rank_flag,
                        add_aligned_rank(rank_off, rank_len, name)?,
                        0,
                    )
                } else {
                    let rank_off = compute_string_table_len(name, n, total_blob)?;
                    (
                        ENCODING_DEFAULT | rank_flag,
                        add_aligned_rank(rank_off, rank_len, name)?,
                        total_blob,
                    )
                }
            }
            ColumnData::CompactString {
                raw_source,
                escaped_arena,
                entries,
            } => {
                if allow_raw_ref && trusted {
                    if n > 0 && entries.iter().all(|e| e.len() <= 8) {
                        let rank_off = compute_inline_short_table_len(name, n)?;
                        (
                            ENCODING_STRING_INLINE_SHORT | rank_flag,
                            add_aligned_rank(rank_off, rank_len, name)?,
                            0,
                        )
                    } else if n > 0 {
                        let esc_len = escaped_arena.len();
                        let rank_off = compute_raw_ref_table_len(name, n, esc_len)?;
                        (
                            ENCODING_STRING_RAW_REF | rank_flag,
                            add_aligned_rank(rank_off, rank_len, name)?,
                            esc_len,
                        )
                    } else {
                        let rank_off = compute_string_table_len(name, 0, 0)?;
                        (
                            ENCODING_DEFAULT | rank_flag,
                            add_aligned_rank(rank_off, rank_len, name)?,
                            0,
                        )
                    }
                } else {
                    let mut total_blob: u64 = 0;
                    let mut max_len = 0usize;
                    for &e in entries {
                        let len = e.len();
                        let start = e.offset as usize;
                        let end = start.checked_add(len).ok_or_else(|| {
                            Error::InvalidFormat(format!("compact string '{name}' offset overflow"))
                        })?;
                        let limit = if e.is_escaped() {
                            escaped_arena.len()
                        } else {
                            raw_source.len()
                        };
                        if end > limit {
                            return Err(Error::InvalidFormat(format!(
                                "compact string '{name}' slice {start}..{end} out of bounds ({limit})"
                            )));
                        }
                        max_len = max_len.max(len);
                        total_blob = total_blob.checked_add(len as u64).ok_or_else(|| {
                            Error::CapacityExceeded(format!("string field '{name}' blob overflow"))
                        })?;
                    }
                    if n > 0 && max_len <= 8 {
                        let rank_off = compute_inline_short_table_len(name, n)?;
                        (
                            ENCODING_STRING_INLINE_SHORT | rank_flag,
                            add_aligned_rank(rank_off, rank_len, name)?,
                            0,
                        )
                    } else if allow_raw_ref && n > 0 {
                        let esc_len = escaped_arena.len();
                        let rank_off = compute_raw_ref_table_len(name, n, esc_len)?;
                        (
                            ENCODING_STRING_RAW_REF | rank_flag,
                            add_aligned_rank(rank_off, rank_len, name)?,
                            esc_len,
                        )
                    } else {
                        if total_blob > u32::MAX as u64 {
                            return Err(Error::CapacityExceeded(format!(
                                "string field '{name}' blob exceeds u32::MAX bytes"
                            )));
                        }
                        let bl = total_blob as usize;
                        let rank_off = compute_string_table_len(name, n, bl)?;
                        (
                            ENCODING_DEFAULT | rank_flag,
                            add_aligned_rank(rank_off, rank_len, name)?,
                            bl,
                        )
                    }
                }
            }
        };

        let table_len = core_len.checked_add(presence_bytes).ok_or_else(|| {
            Error::CapacityExceeded(format!("table '{name}' total length overflow"))
        })?;
        let table_off = cursor;
        cursor = cursor.checked_add(table_len).ok_or_else(|| {
            Error::CapacityExceeded(format!("table '{name}' end offset overflow"))
        })?;
        planned.push(PlannedFieldLayout {
            name,
            field_type: col.field_type(),
            encoding: base_enc | presence_bits,
            entry_count,
            table_off,
            table_len,
            core_len,
            blob_len,
        });
    }

    // Plan optional composite tables and full-text blobs before `field_dir`.
    let has_extensions = !composites.is_empty() || !fulltext_blobs.is_empty();
    let mut planned_composites = Vec::with_capacity(composites.len());
    let mut seen_comp = FlatSet::with_capacity(composites.len());
    for comp in composites {
        if !seen_comp.insert(comp.name) {
            return Err(Error::InvalidSchema(format!(
                "duplicate composite index name '{}'",
                comp.name
            )));
        }
        let layout = comp.measure_layout()?;
        let table_off = cursor;
        cursor = cursor.checked_add(layout.total_len).ok_or_else(|| {
            Error::CapacityExceeded(format!("composite '{}' end offset overflow", comp.name))
        })?;
        planned_composites.push(PlannedCompositeEntry {
            name: comp.name,
            num_cols: comp.fields.len() as u16,
            num_rows: comp.doc_ids.len() as u32,
            table_off,
            layout,
        });
    }

    let mut planned_fulltexts = Vec::with_capacity(fulltext_blobs.len());
    let mut seen_ft = FlatSet::with_capacity(fulltext_blobs.len());
    for &(field, blob) in fulltext_blobs {
        if field.is_empty() || field.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema(format!(
                "full-text field name '{field}' has invalid length"
            )));
        }
        if !seen_ft.insert(field) {
            return Err(Error::InvalidSchema(format!(
                "duplicate full-text field name '{field}'"
            )));
        }
        let padded_len = align8_checked(blob.len()).ok_or_else(|| {
            Error::CapacityExceeded(format!("full-text blob '{field}' align overflow"))
        })?;
        let blob_off = cursor;
        cursor = cursor.checked_add(padded_len).ok_or_else(|| {
            Error::CapacityExceeded(format!("full-text blob '{field}' end offset overflow"))
        })?;
        planned_fulltexts.push(PlannedFullTextEntry {
            field,
            blob_off,
            blob_len: blob.len(),
            padded_len,
        });
    }

    let field_dir_off = cursor;
    let mut field_dir_len = 0usize;
    for p in &planned {
        let entry_len = align8_checked(FIELD_DIR_ENTRY_FIXED_SIZE + p.name.len())
            .ok_or_else(|| Error::CapacityExceeded("field_dir entry overflow".to_string()))?;
        field_dir_len = field_dir_len
            .checked_add(entry_len)
            .ok_or_else(|| Error::CapacityExceeded("field_dir length overflow".to_string()))?;
    }

    let ext_dir_off = field_dir_off
        .checked_add(field_dir_len)
        .ok_or_else(|| Error::CapacityExceeded("ext_dir_off overflow".to_string()))?;

    let ext_dir_len = if has_extensions {
        let mut len = EXT_DIR_HEADER_SIZE;
        for c in &planned_composites {
            let e = align8_checked(EXT_DIR_ENTRY_FIXED_SIZE + c.name.len())
                .ok_or_else(|| Error::CapacityExceeded("ext_dir comp entry overflow".to_string()))?;
            len = len
                .checked_add(e)
                .ok_or_else(|| Error::CapacityExceeded("ext_dir length overflow".to_string()))?;
        }
        for f in &planned_fulltexts {
            let e = align8_checked(EXT_DIR_ENTRY_FIXED_SIZE + f.field.len())
                .ok_or_else(|| Error::CapacityExceeded("ext_dir ft entry overflow".to_string()))?;
            len = len
                .checked_add(e)
                .ok_or_else(|| Error::CapacityExceeded("ext_dir length overflow".to_string()))?;
        }
        len
    } else {
        0
    };

    let total_len = if has_extensions {
        ext_dir_off
            .checked_add(ext_dir_len)
            .and_then(|v| v.checked_add(8))
            .ok_or_else(|| Error::CapacityExceeded("total tables length overflow".to_string()))?
    } else {
        ext_dir_off
    };

    let planned_ext = PlannedExtensions {
        composites: planned_composites,
        fulltexts: planned_fulltexts,
        ext_dir_len,
        has_extensions,
    };

    Ok((
        planned,
        planned_ext,
        field_dir_off,
        field_dir_len,
        ext_dir_off,
        total_len,
    ))
}

fn measure_str_iter(name: &str, lens: impl Iterator<Item = usize>) -> Result<(usize, usize)> {
    let mut total_blob: u64 = 0;
    let mut max_len = 0usize;
    for len in lens {
        max_len = max_len.max(len);
        total_blob = total_blob.checked_add(len as u64).ok_or_else(|| {
            Error::CapacityExceeded(format!("string field '{name}' blob size overflow"))
        })?;
    }
    if total_blob > u32::MAX as u64 {
        return Err(Error::CapacityExceeded(format!(
            "string field '{name}' blob exceeds u32::MAX bytes"
        )));
    }
    Ok((max_len, total_blob as usize))
}

pub(crate) fn compute_string_table_len(name: &str, n: usize, blob_len: usize) -> Result<usize> {
    let prefix8_len = n
        .checked_mul(8)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' prefix8 overflow")))?;
    let str_offsets_len = n
        .checked_add(1)
        .and_then(|c| c.checked_mul(4))
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' str_offsets overflow")))?;
    let doc_ids_off = align8_checked(
        prefix8_len
            .checked_add(str_offsets_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' offsets end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc_ids align overflow")))?;
    let doc_ids_len = n
        .checked_mul(4)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc_ids overflow")))?;
    let blob_off = align8_checked(
        doc_ids_off
            .checked_add(doc_ids_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc_ids end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' blob align overflow")))?;
    align8_checked(
        blob_off
            .checked_add(blob_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' blob end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' final align overflow")))
}

pub(crate) fn compute_inline_short_table_len(name: &str, n: usize) -> Result<usize> {
    let inline8_len = n
        .checked_mul(8)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' inline8 overflow")))?;
    let doc_ids_off = align8_checked(
        inline8_len
            .checked_add(n)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' lens overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc_ids align overflow")))?;
    let doc_ids_len = n
        .checked_mul(4)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc_ids overflow")))?;
    align8_checked(
        doc_ids_off
            .checked_add(doc_ids_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc_ids end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' final align overflow")))
}

pub(crate) fn compute_raw_ref_table_len(
    name: &str,
    n: usize,
    escaped_blob_len: usize,
) -> Result<usize> {
    let prefix8_len = n
        .checked_mul(8)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' prefix8 overflow")))?;
    let off_len = n
        .checked_mul(4)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' off overflow")))?;
    let len_array_off = align8_checked(
        prefix8_len
            .checked_add(off_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' off end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' len align overflow")))?;
    let doc_ids_off = align8_checked(
        len_array_off
            .checked_add(off_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' len end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc align overflow")))?;
    let esc_hdr_off = align8_checked(
        doc_ids_off
            .checked_add(off_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' doc end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' esc align overflow")))?;
    let esc_blob_off = esc_hdr_off
        .checked_add(8)
        .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' esc blob off overflow")))?;
    align8_checked(
        esc_blob_off
            .checked_add(escaped_blob_len)
            .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' esc end overflow")))?,
    )
    .ok_or_else(|| Error::CapacityExceeded(format!("'{name}' final align overflow")))
}

// ============================================================================
// Low-Level Slice Writers
// ============================================================================

/// Validates UTF-8 and copies documents in `range` sequentially into `dst`.
pub(crate) fn copy_docs_range(docs: DocInput<'_>, range: Range<usize>, dst: &mut [u8]) -> Result<()> {
    let mut pos = 0usize;
    for idx in range {
        let src = docs.get(idx);
        std::str::from_utf8(src)
            .map_err(|e| Error::InvalidJson(format!("document {idx} is not valid UTF-8: {e}")))?;
        let next = pos + src.len();
        dst[pos..next].copy_from_slice(src);
        pos = next;
    }
    Ok(())
}

/// Writes `doc_offsets` as little-endian `u32` or `u64` values into `dst`.
pub(crate) fn write_doc_offsets_slice(doc_offsets: &[u64], use_u32: bool, dst: &mut [u8]) {
    if use_u32 {
        let (chunks, _) = dst.as_chunks_mut::<4>();
        for (slot, &off) in chunks.iter_mut().zip(doc_offsets) {
            *slot = (off as u32).to_le_bytes();
        }
    } else {
        let (chunks, _) = dst.as_chunks_mut::<8>();
        for (slot, &off) in chunks.iter_mut().zip(doc_offsets) {
            *slot = off.to_le_bytes();
        }
    }
}

/// Writes split-storage `(start, len)` span pairs as `u32` or `u64` pairs into `dst`.
pub(crate) fn write_doc_spans_slice(spans: &[(usize, usize)], use_u32: bool, dst: &mut [u8]) {
    if use_u32 {
        let (chunks, _) = dst.as_chunks_mut::<8>();
        for (slot, &(s, e)) in chunks.iter_mut().zip(spans) {
            slot[0..4].copy_from_slice(&(s as u32).to_le_bytes());
            slot[4..8].copy_from_slice(&((e - s) as u32).to_le_bytes());
        }
    } else {
        let (chunks, _) = dst.as_chunks_mut::<16>();
        for (slot, &(s, e)) in chunks.iter_mut().zip(spans) {
            slot[0..8].copy_from_slice(&(s as u64).to_le_bytes());
            slot[8..16].copy_from_slice(&((e - s) as u64).to_le_bytes());
        }
    }
}

/// Writes all field directory entries into `dst`.
pub(crate) fn write_field_dir_slice(planned: &[PlannedFieldLayout<'_>], dst: &mut [u8]) {
    let mut cursor = 0usize;
    for p in planned {
        let name_bytes = p.name.as_bytes();
        let name_len = name_bytes.len() as u16;
        dst[cursor] = p.field_type.as_u8();
        dst[cursor + 1] = p.encoding;
        dst[cursor + 2..cursor + 4].copy_from_slice(&name_len.to_le_bytes());
        dst[cursor + 4..cursor + 8].copy_from_slice(&p.entry_count.to_le_bytes());
        dst[cursor + 8..cursor + 16].copy_from_slice(&(p.table_off as u64).to_le_bytes());
        dst[cursor + 16..cursor + 24].copy_from_slice(&(p.table_len as u64).to_le_bytes());
        let name_end = cursor + FIELD_DIR_ENTRY_FIXED_SIZE + name_bytes.len();
        dst[cursor + FIELD_DIR_ENTRY_FIXED_SIZE..name_end].copy_from_slice(name_bytes);
        cursor = align8_checked(name_end).expect("field_dir cursor pre-validated");
    }
}
