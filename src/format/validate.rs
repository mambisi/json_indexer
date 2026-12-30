//! Structural, UTF-8 boundary, presence-bitmap, SoA table, and `JIDX0005`
//! extension-directory validation.

use crate::ds::FlatSet;
use crate::error::{Error, Result};

use super::bool_table::BoolTable;
use super::encoding::{
    align8_checked, bitmap_padded_len, read_u16_le, read_u32_le, read_u64_le,
};
use super::ext_dir::validate_extensions_dir;
use super::float_table::{FloatStorage, FloatTable};
use super::presence::{DocIds, PresenceView, PresentStorage, RankIndex};
use super::string_table::{StringData, StringTable};
use super::tables::{FieldTable, IntEncoding, IntTable};
use super::{
    DocSpansMode, ENCODING_DEFAULT, ENCODING_INT32, ENCODING_MIXED_NUMBER,
    ENCODING_STRING_INLINE_SHORT, ENCODING_STRING_RAW_REF, FIELD_DIR_ENTRY_FIXED_SIZE,
    FLAG_ALL_PRESENT, FLAG_HAS_NULL_BITMAP, FLAG_HAS_PRESENT_BITMAP, FLAG_MULTIVALUE, FOOTER_SIZE,
    FieldRecord, FieldType, HeaderInfo, KEY_ENC_MASK, RANK_FLAGS_MASK, rank_array_byte_len,
};

/// Validates `doc_offsets`/`doc_spans` (bounds + UTF-8 char boundaries),
/// `field_dir`, all field tables, and any trailing `JIDX0005` extensions
/// (composite tables + full-text blobs) inside `tables` against `raw_docs`.
pub(crate) fn validate_tables_with_header(
    raw_docs: &str,
    tables: &[u8],
    header: HeaderInfo,
) -> Result<Vec<FieldRecord>> {
    let expected_tables_buf = header
        .tables_len
        .checked_add(FOOTER_SIZE)
        .ok_or_else(|| Error::InvalidFormat("tables buffer size overflow".to_string()))?;
    if tables.len() != expected_tables_buf {
        return Err(Error::InvalidFormat(format!(
            "tables buffer length mismatch: expected {expected_tables_buf}, got {}",
            tables.len()
        )));
    }
    if raw_docs.len() != header.raw_docs_len {
        return Err(Error::InvalidFormat(format!(
            "raw_docs length mismatch: footer expects {}, got {}",
            header.raw_docs_len,
            raw_docs.len()
        )));
    }

    let doc_count = header.doc_count as usize;
    let tables_body = &tables[..header.tables_len];
    let doc_locs_padded_len = validate_doc_locations(raw_docs, tables_body, header)?;

    let field_dir_end = if header.has_extensions {
        if header.tables_len < 8 {
            return Err(Error::InvalidFormat(
                "tables buffer too short for extensions trailer".to_string(),
            ));
        }
        let ext_dir_off_u64 = read_u64_le(tables_body, header.tables_len - 8);
        let ext_dir_off = usize::try_from(ext_dir_off_u64).map_err(|_| {
            Error::InvalidFormat("ext_dir_off overflows usize".to_string())
        })?;
        if !ext_dir_off.is_multiple_of(8)
            || ext_dir_off < header.field_dir_off
            || ext_dir_off > header.tables_len - 8
        {
            return Err(Error::InvalidFormat(format!(
                "invalid ext_dir_off {ext_dir_off} (field_dir_off={}, tables_len={})",
                header.field_dir_off, header.tables_len
            )));
        }
        ext_dir_off
    } else {
        header.tables_len
    };

    let field_dir = &tables_body[header.field_dir_off..field_dir_end];
    let field_count_usize = header.field_count as usize;
    if field_count_usize.saturating_mul(FIELD_DIR_ENTRY_FIXED_SIZE) > field_dir.len() {
        return Err(Error::InvalidFormat(format!(
            "field_count ({}) exceeds field_dir capacity ({} bytes)",
            header.field_count,
            field_dir.len()
        )));
    }

    let mut records = Vec::with_capacity(field_count_usize);
    let mut seen_names = FlatSet::with_capacity(field_count_usize);
    let mut cursor = 0usize;

    for idx in 0..field_count_usize {
        let fixed_end = cursor
            .checked_add(FIELD_DIR_ENTRY_FIXED_SIZE)
            .ok_or_else(|| Error::InvalidFormat("field_dir cursor overflow".to_string()))?;
        if fixed_end > field_dir.len() {
            return Err(Error::InvalidFormat(format!(
                "truncated field directory entry {idx} at offset {cursor}"
            )));
        }

        let type_tag = field_dir[cursor];
        let encoding = field_dir[cursor + 1];
        let field_type = FieldType::from_u8(type_tag).ok_or_else(|| {
            Error::InvalidFormat(format!("unknown FieldType tag {type_tag} in entry {idx}"))
        })?;
        let name_len = read_u16_le(field_dir, cursor + 2) as usize;
        let entry_count = read_u32_le(field_dir, cursor + 4);
        let table_off_u64 = read_u64_le(field_dir, cursor + 8);
        let table_len_u64 = read_u64_le(field_dir, cursor + 16);

        let name_end = fixed_end
            .checked_add(name_len)
            .ok_or_else(|| Error::InvalidFormat("field name end overflow".to_string()))?;
        if name_end > field_dir.len() {
            return Err(Error::InvalidFormat(format!(
                "field directory entry {idx} name extends past field_dir"
            )));
        }
        let name = std::str::from_utf8(&field_dir[fixed_end..name_end]).map_err(|e| {
            Error::InvalidFormat(format!("invalid UTF-8 in field name at entry {idx}: {e}"))
        })?;

        if !seen_names.insert(name) {
            return Err(Error::InvalidSchema(format!(
                "duplicate field name '{name}' in field directory"
            )));
        }

        let entry_raw_size = FIELD_DIR_ENTRY_FIXED_SIZE
            .checked_add(name_len)
            .ok_or_else(|| Error::InvalidFormat("field directory entry size overflow".to_string()))?;
        let padded_size = align8_checked(entry_raw_size).ok_or_else(|| {
            Error::InvalidFormat("field directory entry alignment overflow".to_string())
        })?;
        let next_cursor = cursor
            .checked_add(padded_size)
            .ok_or_else(|| Error::InvalidFormat("field_dir cursor overflow".to_string()))?;
        if next_cursor > field_dir.len() {
            return Err(Error::InvalidFormat(format!(
                "field directory entry {idx} padding extends past field_dir"
            )));
        }
        cursor = next_cursor;

        let table_bytes = checked_table_slice(
            tables_body,
            doc_locs_padded_len,
            header.field_dir_off,
            table_off_u64,
            table_len_u64,
            name,
        )?;
        let _validated = parse_field_table(
            field_type,
            encoding,
            entry_count,
            doc_count,
            table_bytes,
            raw_docs,
            name,
        )?;

        let name_off = header
            .field_dir_off
            .checked_add(fixed_end)
            .ok_or_else(|| Error::InvalidFormat("field name offset overflow".to_string()))?;
        let table_off = usize::try_from(table_off_u64)
            .map_err(|_| Error::InvalidFormat(format!("table '{name}' offset overflows usize")))?;
        let table_len = usize::try_from(table_len_u64)
            .map_err(|_| Error::InvalidFormat(format!("table '{name}' length overflows usize")))?;

        records.push(FieldRecord {
            name_off,
            name_len,
            field_type,
            encoding,
            table_off,
            table_len,
            entry_count,
        });
    }

    if cursor != field_dir.len() {
        return Err(Error::InvalidFormat(format!(
            "trailing bytes in field directory: parsed {cursor} of {} bytes",
            field_dir.len()
        )));
    }

    if header.has_extensions {
        validate_extensions_dir(
            tables_body,
            doc_locs_padded_len,
            header.field_dir_off,
            field_dir_end,
            header.tables_len - 8,
        )?;
    }

    Ok(records)
}

/// Validates all document offsets or spans at offset 0 of `tables_body`,
/// ensuring monotonic bounds and valid UTF-8 character boundaries in `raw_docs`.
fn validate_doc_locations(
    raw_docs: &str,
    tables_body: &[u8],
    header: HeaderInfo,
) -> Result<usize> {
    let doc_count = header.doc_count as usize;
    let raw_len = raw_docs.len();
    match header.doc_spans_mode {
        DocSpansMode::ContiguousU32 => {
            let count_plus_1 = doc_count
                .checked_add(1)
                .ok_or_else(|| Error::InvalidFormat("doc_count overflow".to_string()))?;
            let raw_arr_len = count_plus_1
                .checked_mul(4)
                .ok_or_else(|| Error::InvalidFormat("doc_offsets byte length overflow".to_string()))?;
            let padded = align8_checked(raw_arr_len)
                .ok_or_else(|| Error::InvalidFormat("doc_offsets aligned length overflow".to_string()))?;
            if padded > header.field_dir_off {
                return Err(Error::InvalidFormat(format!(
                    "doc_offsets ({padded} bytes) extends past field_dir_off ({})",
                    header.field_dir_off
                )));
            }
            let (chunks, _) = tables_body[..raw_arr_len].as_chunks::<4>();
            let first = u32::from_le_bytes(chunks[0]) as usize;
            if first != 0 {
                return Err(Error::InvalidFormat(format!(
                    "first doc_offset must be 0, found {first}"
                )));
            }
            let last = u32::from_le_bytes(chunks[doc_count]) as usize;
            if last != raw_len {
                return Err(Error::InvalidFormat(format!(
                    "final doc_offset ({last}) does not match raw_docs_len ({raw_len})"
                )));
            }
            let mut prev = 0usize;
            for (i, &c) in chunks.iter().enumerate().skip(1) {
                let off = u32::from_le_bytes(c) as usize;
                if off < prev || off > raw_len || !raw_docs.is_char_boundary(off) {
                    return Err(Error::InvalidFormat(format!(
                        "invalid doc_offset at index {i}: {off} (prev={prev}, raw_docs_len={raw_len})"
                    )));
                }
                prev = off;
            }
            Ok(padded)
        }
        DocSpansMode::ContiguousU64 => {
            let count_plus_1 = doc_count
                .checked_add(1)
                .ok_or_else(|| Error::InvalidFormat("doc_count overflow".to_string()))?;
            let raw_arr_len = count_plus_1
                .checked_mul(8)
                .ok_or_else(|| Error::InvalidFormat("doc_offsets byte length overflow".to_string()))?;
            if raw_arr_len > header.field_dir_off {
                return Err(Error::InvalidFormat(format!(
                    "doc_offsets ({raw_arr_len} bytes) extends past field_dir_off ({})",
                    header.field_dir_off
                )));
            }
            let (chunks, _) = tables_body[..raw_arr_len].as_chunks::<8>();
            let first = u64::from_le_bytes(chunks[0]);
            if first != 0 {
                return Err(Error::InvalidFormat(format!(
                    "first doc_offset must be 0, found {first}"
                )));
            }
            let last = u64::from_le_bytes(chunks[doc_count]);
            if last != raw_len as u64 {
                return Err(Error::InvalidFormat(format!(
                    "final doc_offset ({last}) does not match raw_docs_len ({raw_len})"
                )));
            }
            let mut prev = 0usize;
            for (i, &c) in chunks.iter().enumerate().skip(1) {
                let off = usize::try_from(u64::from_le_bytes(c)).map_err(|_| {
                    Error::InvalidFormat(format!("doc_offset at index {i} overflows usize"))
                })?;
                if off < prev || off > raw_len || !raw_docs.is_char_boundary(off) {
                    return Err(Error::InvalidFormat(format!(
                        "invalid doc_offset at index {i}: {off} (prev={prev}, raw_docs_len={raw_len})"
                    )));
                }
                prev = off;
            }
            Ok(raw_arr_len)
        }
        DocSpansMode::SpansU32 => {
            let raw_arr_len = doc_count
                .checked_mul(8)
                .ok_or_else(|| Error::InvalidFormat("doc_spans byte length overflow".to_string()))?;
            if raw_arr_len > header.field_dir_off {
                return Err(Error::InvalidFormat(format!(
                    "doc_spans ({raw_arr_len} bytes) extends past field_dir_off ({})",
                    header.field_dir_off
                )));
            }
            let (chunks, _) = tables_body[..raw_arr_len].as_chunks::<8>();
            for (i, &c) in chunks.iter().enumerate() {
                let start = u32::from_le_bytes([c[0], c[1], c[2], c[3]]) as usize;
                let len = u32::from_le_bytes([c[4], c[5], c[6], c[7]]) as usize;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| Error::InvalidFormat(format!("doc_span {i} end overflow")))?;
                if end > raw_len
                    || !raw_docs.is_char_boundary(start)
                    || !raw_docs.is_char_boundary(end)
                {
                    return Err(Error::InvalidFormat(format!(
                        "invalid doc_span {i}: ({start}..{end}) for raw_docs_len {raw_len}"
                    )));
                }
            }
            Ok(raw_arr_len)
        }
        DocSpansMode::SpansU64 => {
            let raw_arr_len = doc_count
                .checked_mul(16)
                .ok_or_else(|| Error::InvalidFormat("doc_spans byte length overflow".to_string()))?;
            if raw_arr_len > header.field_dir_off {
                return Err(Error::InvalidFormat(format!(
                    "doc_spans ({raw_arr_len} bytes) extends past field_dir_off ({})",
                    header.field_dir_off
                )));
            }
            let (chunks, _) = tables_body[..raw_arr_len].as_chunks::<16>();
            for (i, &c) in chunks.iter().enumerate() {
                let start = usize::try_from(u64::from_le_bytes([
                    c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7],
                ]))
                .map_err(|_| Error::InvalidFormat(format!("doc_span {i} start overflows usize")))?;
                let len = usize::try_from(u64::from_le_bytes([
                    c[8], c[9], c[10], c[11], c[12], c[13], c[14], c[15],
                ]))
                .map_err(|_| Error::InvalidFormat(format!("doc_span {i} len overflows usize")))?;
                let end = start
                    .checked_add(len)
                    .ok_or_else(|| Error::InvalidFormat(format!("doc_span {i} end overflow")))?;
                if end > raw_len
                    || !raw_docs.is_char_boundary(start)
                    || !raw_docs.is_char_boundary(end)
                {
                    return Err(Error::InvalidFormat(format!(
                        "invalid doc_span {i}: ({start}..{end}) for raw_docs_len {raw_len}"
                    )));
                }
            }
            Ok(raw_arr_len)
        }
    }
}

/// Validates that a field or composite table lies within `min_off..max_end` and is 8-byte aligned.
pub(crate) fn checked_table_slice<'a>(
    tables_body: &'a [u8],
    min_off: usize,
    max_end: usize,
    off: u64,
    len: u64,
    label: &str,
) -> Result<&'a [u8]> {
    if !off.is_multiple_of(8) {
        return Err(Error::InvalidFormat(format!(
            "table '{label}' offset {off} is not 8-byte aligned"
        )));
    }
    if !len.is_multiple_of(8) {
        return Err(Error::InvalidFormat(format!(
            "table '{label}' length {len} is not 8-byte aligned"
        )));
    }
    let start = usize::try_from(off)
        .map_err(|_| Error::InvalidFormat(format!("table '{label}' offset overflows usize")))?;
    if start < min_off {
        return Err(Error::InvalidFormat(format!(
            "table '{label}' offset {start} overlaps document locations (ends at {min_off})"
        )));
    }
    let length = usize::try_from(len)
        .map_err(|_| Error::InvalidFormat(format!("table '{label}' length overflows usize")))?;
    let end = start
        .checked_add(length)
        .ok_or_else(|| Error::InvalidFormat(format!("table '{label}' end offset overflow")))?;
    if end > max_end || end > tables_body.len() {
        return Err(Error::InvalidFormat(format!(
            "table '{label}' ({start}..{end}) extends past tables region (end {max_end})"
        )));
    }
    Ok(&tables_body[start..end])
}

/// Parses optional trailing `present_bitmap` and `null_bitmap` slices at `tail_off`
/// and verifies that they fill `table_bytes` to its exact length.
fn parse_presence_tail<'a>(
    encoding: u8,
    doc_count: usize,
    table_bytes: &'a [u8],
    tail_off: usize,
    name: &str,
) -> Result<PresenceView<'a>> {
    let is_multivalue = (encoding & FLAG_MULTIVALUE) != 0;
    let has_null = (encoding & FLAG_HAS_NULL_BITMAP) != 0;
    let has_present = (encoding & FLAG_HAS_PRESENT_BITMAP) != 0;
    let all_present = (encoding & FLAG_ALL_PRESENT) != 0;

    if all_present && (has_present || has_null) {
        return Err(Error::InvalidFormat(format!(
            "conflicting presence flags 0x{encoding:02x} for field '{name}'"
        )));
    }
    let bm_len = bitmap_padded_len(doc_count)
        .ok_or_else(|| Error::InvalidFormat(format!("bitmap size overflow for field '{name}'")))?;

    let mut cursor = tail_off;
    let present = if all_present {
        PresentStorage::All
    } else if has_present {
        let end = cursor.checked_add(bm_len).ok_or_else(|| {
            Error::InvalidFormat(format!("present_bitmap end overflow for '{name}'"))
        })?;
        if end > table_bytes.len() {
            return Err(Error::InvalidFormat(format!(
                "table '{name}' truncated before present_bitmap end ({end} > {})",
                table_bytes.len()
            )));
        }
        let slice = &table_bytes[cursor..end];
        cursor = end;
        PresentStorage::Bitmap(slice)
    } else {
        PresentStorage::None
    };

    let null_bitmap = if has_null {
        let end = cursor.checked_add(bm_len).ok_or_else(|| {
            Error::InvalidFormat(format!("null_bitmap end overflow for '{name}'"))
        })?;
        if end > table_bytes.len() {
            return Err(Error::InvalidFormat(format!(
                "table '{name}' truncated before null_bitmap end ({end} > {})",
                table_bytes.len()
            )));
        }
        let slice = &table_bytes[cursor..end];
        cursor = end;
        Some(slice)
    } else {
        None
    };

    if cursor != table_bytes.len() {
        return Err(Error::InvalidFormat(format!(
            "table '{name}' length mismatch: got {}, expected {cursor}",
            table_bytes.len()
        )));
    }

    Ok(PresenceView::new(
        doc_count as u32,
        present,
        null_bitmap,
        is_multivalue,
    ))
}

/// Parses an optional trailing `RankIndex` at `rank_off` and returns `(RankIndex, tail_off)`.
fn parse_rank_slice<'a>(
    rank_flag: u8,
    doc_count: usize,
    table_bytes: &'a [u8],
    rank_off: usize,
    name: &str,
) -> Result<(RankIndex<'a>, usize)> {
    let rank_len = rank_array_byte_len(rank_flag, doc_count).ok_or_else(|| {
        Error::InvalidFormat(format!(
            "invalid rank flags 0x{rank_flag:02x} for field '{name}'"
        ))
    })?;
    let rank_end = rank_off
        .checked_add(rank_len)
        .ok_or_else(|| Error::InvalidFormat(format!("rank end overflow on '{name}'")))?;
    let tail_off = align8_checked(rank_end)
        .ok_or_else(|| Error::InvalidFormat(format!("rank tail align overflow on '{name}'")))?;
    if tail_off > table_bytes.len() {
        return Err(Error::InvalidFormat(format!(
            "table '{name}' truncated before rank array end"
        )));
    }
    let ranks = RankIndex::from_flag(rank_flag, &table_bytes[rank_off..rank_end])
        .ok_or_else(|| Error::InvalidFormat(format!("invalid rank flag on '{name}'")))?;
    Ok((ranks, tail_off))
}

/// Validates internal array bounds, rank index, and presence bitmaps for a field table.
pub(crate) fn parse_field_table<'a>(
    field_type: FieldType,
    encoding: u8,
    entry_count: u32,
    doc_count: usize,
    table_bytes: &'a [u8],
    raw_docs: &'a str,
    name: &str,
) -> Result<FieldTable<'a>> {
    let n = entry_count as usize;
    let key_enc = encoding & KEY_ENC_MASK;
    let rank_flag = encoding & RANK_FLAGS_MASK;
    let is_multivalue = (encoding & FLAG_MULTIVALUE) != 0;

    if is_multivalue && rank_flag != 0 {
        return Err(Error::InvalidFormat(format!(
            "multivalue field '{name}' cannot carry a scalar rank index"
        )));
    }

    match field_type {
        FieldType::Int => {
            let (keys, doc_ids, int_enc, rank_off) = match key_enc {
                ENCODING_DEFAULT => {
                    let keys_len = n
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("int64 keys overflow".to_string()))?;
                    let doc_ids_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("int64 doc_ids overflow".to_string()))?;
                    let raw_len = keys_len
                        .checked_add(doc_ids_len)
                        .ok_or_else(|| Error::InvalidFormat("int64 table overflow".to_string()))?;
                    let rank_off = align8_checked(raw_len)
                        .ok_or_else(|| Error::InvalidFormat("int64 rank alignment overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!("int64 table '{name}' truncated")));
                    }
                    (
                        &table_bytes[0..keys_len],
                        DocIds::from_bytes(&table_bytes[keys_len..raw_len]),
                        IntEncoding::Int64,
                        rank_off,
                    )
                }
                ENCODING_INT32 => {
                    let keys_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("int32 keys overflow".to_string()))?;
                    let doc_ids_off = align8_checked(keys_len)
                        .ok_or_else(|| Error::InvalidFormat("int32 align overflow".to_string()))?;
                    let doc_ids_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("int32 doc_ids overflow".to_string()))?;
                    let raw_len = doc_ids_off
                        .checked_add(doc_ids_len)
                        .ok_or_else(|| Error::InvalidFormat("int32 table overflow".to_string()))?;
                    let rank_off = align8_checked(raw_len)
                        .ok_or_else(|| Error::InvalidFormat("int32 rank align overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!("int32 table '{name}' truncated")));
                    }
                    (
                        &table_bytes[0..keys_len],
                        DocIds::from_bytes(&table_bytes[doc_ids_off..raw_len]),
                        IntEncoding::Int32,
                        rank_off,
                    )
                }
                other => {
                    return Err(Error::InvalidFormat(format!(
                        "unknown physical encoding {other} for Int field '{name}'"
                    )));
                }
            };
            let (ranks, tail_off) = parse_rank_slice(rank_flag, doc_count, table_bytes, rank_off, name)?;
            let presence = parse_presence_tail(encoding, doc_count, table_bytes, tail_off, name)?;
            Ok(FieldTable::Int(IntTable {
                keys,
                doc_ids,
                encoding: int_enc,
                ranks,
                presence,
            }))
        }
        FieldType::Float => {
            let (storage, doc_ids, rank_off) = match key_enc {
                ENCODING_DEFAULT => {
                    let keys_len = n
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("float keys overflow".to_string()))?;
                    let doc_ids_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("float doc_ids overflow".to_string()))?;
                    let raw_len = keys_len
                        .checked_add(doc_ids_len)
                        .ok_or_else(|| Error::InvalidFormat("float table overflow".to_string()))?;
                    let rank_off = align8_checked(raw_len)
                        .ok_or_else(|| Error::InvalidFormat("float rank align overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!("float table '{name}' truncated")));
                    }
                    (
                        FloatStorage::Float64 {
                            keys: &table_bytes[0..keys_len],
                        },
                        DocIds::from_bytes(&table_bytes[keys_len..raw_len]),
                        rank_off,
                    )
                }
                ENCODING_MIXED_NUMBER => {
                    let payloads_off = align8_checked(n)
                        .ok_or_else(|| Error::InvalidFormat("mixed tags align overflow".to_string()))?;
                    let payloads_len = n
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("mixed payloads overflow".to_string()))?;
                    let doc_ids_off = payloads_off
                        .checked_add(payloads_len)
                        .ok_or_else(|| Error::InvalidFormat("mixed doc_ids off overflow".to_string()))?;
                    let doc_ids_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("mixed doc_ids overflow".to_string()))?;
                    let raw_len = doc_ids_off
                        .checked_add(doc_ids_len)
                        .ok_or_else(|| Error::InvalidFormat("mixed raw end overflow".to_string()))?;
                    let rank_off = align8_checked(raw_len)
                        .ok_or_else(|| Error::InvalidFormat("mixed rank align overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!(
                            "mixed number table '{name}' truncated"
                        )));
                    }
                    let tags = &table_bytes[0..n];
                    if tags.iter().any(|&t| t > 1) {
                        return Err(Error::InvalidFormat(format!(
                            "invalid mixed number type tag in field '{name}'"
                        )));
                    }
                    (
                        FloatStorage::MixedNumber {
                            tags,
                            payloads: &table_bytes[payloads_off..doc_ids_off],
                        },
                        DocIds::from_bytes(&table_bytes[doc_ids_off..raw_len]),
                        rank_off,
                    )
                }
                other => {
                    return Err(Error::InvalidFormat(format!(
                        "unknown physical encoding {other} for Float field '{name}'"
                    )));
                }
            };
            let (ranks, tail_off) = parse_rank_slice(rank_flag, doc_count, table_bytes, rank_off, name)?;
            let presence = parse_presence_tail(encoding, doc_count, table_bytes, tail_off, name)?;
            Ok(FieldTable::Float(FloatTable {
                storage,
                doc_ids,
                ranks,
                presence,
            }))
        }
        FieldType::Bool => {
            if key_enc != ENCODING_DEFAULT {
                return Err(Error::InvalidFormat(format!(
                    "unknown physical encoding 0x{encoding:02x} for Bool field '{name}'"
                )));
            }
            let doc_ids_off = align8_checked(n)
                .ok_or_else(|| Error::InvalidFormat("bool align overflow".to_string()))?;
            let doc_ids_len = n
                .checked_mul(4)
                .ok_or_else(|| Error::InvalidFormat("bool doc_ids overflow".to_string()))?;
            let raw_len = doc_ids_off
                .checked_add(doc_ids_len)
                .ok_or_else(|| Error::InvalidFormat("bool table overflow".to_string()))?;
            let rank_off = align8_checked(raw_len)
                .ok_or_else(|| Error::InvalidFormat("bool rank align overflow".to_string()))?;
            if rank_off > table_bytes.len() {
                return Err(Error::InvalidFormat(format!("bool table '{name}' truncated")));
            }
            let (ranks, tail_off) = parse_rank_slice(rank_flag, doc_count, table_bytes, rank_off, name)?;
            let presence = parse_presence_tail(encoding, doc_count, table_bytes, tail_off, name)?;
            Ok(FieldTable::Bool(BoolTable {
                keys: &table_bytes[0..n],
                doc_ids: DocIds::from_bytes(&table_bytes[doc_ids_off..raw_len]),
                ranks,
                presence,
            }))
        }
        FieldType::String => {
            let (data, doc_ids, rank_off) = match key_enc {
                ENCODING_DEFAULT => {
                    let prefix8_len = n
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("string prefix8 overflow".to_string()))?;
                    let str_offsets_len = n
                        .checked_add(1)
                        .and_then(|c| c.checked_mul(4))
                        .ok_or_else(|| Error::InvalidFormat("string offsets overflow".to_string()))?;
                    let str_offsets_end = prefix8_len
                        .checked_add(str_offsets_len)
                        .ok_or_else(|| Error::InvalidFormat("string offsets end overflow".to_string()))?;
                    let doc_ids_off = align8_checked(str_offsets_end)
                        .ok_or_else(|| Error::InvalidFormat("string doc_ids align overflow".to_string()))?;
                    let doc_ids_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("string doc_ids overflow".to_string()))?;
                    let doc_ids_end = doc_ids_off
                        .checked_add(doc_ids_len)
                        .ok_or_else(|| Error::InvalidFormat("string doc_ids end overflow".to_string()))?;
                    let blob_off = align8_checked(doc_ids_end)
                        .ok_or_else(|| Error::InvalidFormat("string blob align overflow".to_string()))?;
                    if blob_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!(
                            "string table '{name}' truncated"
                        )));
                    }
                    let str_offsets = &table_bytes[prefix8_len..str_offsets_end];
                    if read_u32_le(str_offsets, 0) != 0 {
                        return Err(Error::InvalidFormat(format!(
                            "string table '{name}' first str_offset must be 0"
                        )));
                    }
                    let blob_len = read_u32_le(str_offsets, n * 4) as usize;
                    let blob_end = blob_off
                        .checked_add(blob_len)
                        .ok_or_else(|| Error::InvalidFormat("string blob end overflow".to_string()))?;
                    let rank_off = align8_checked(blob_end)
                        .ok_or_else(|| Error::InvalidFormat("string rank align overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!(
                            "string table '{name}' blob extends past table"
                        )));
                    }
                    (
                        StringData::Blob {
                            prefix8s: &table_bytes[0..prefix8_len],
                            str_offsets,
                            blob: &table_bytes[blob_off..blob_end],
                        },
                        DocIds::from_bytes(&table_bytes[doc_ids_off..doc_ids_end]),
                        rank_off,
                    )
                }
                ENCODING_STRING_INLINE_SHORT => {
                    let inline8_len = n
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("inline8 overflow".to_string()))?;
                    let lens_end = inline8_len
                        .checked_add(n)
                        .ok_or_else(|| Error::InvalidFormat("inline lens overflow".to_string()))?;
                    let doc_ids_off = align8_checked(lens_end)
                        .ok_or_else(|| Error::InvalidFormat("inline doc_ids align overflow".to_string()))?;
                    let doc_ids_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("inline doc_ids overflow".to_string()))?;
                    let doc_ids_end = doc_ids_off
                        .checked_add(doc_ids_len)
                        .ok_or_else(|| Error::InvalidFormat("inline doc_ids end overflow".to_string()))?;
                    let rank_off = align8_checked(doc_ids_end)
                        .ok_or_else(|| Error::InvalidFormat("inline rank align overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!(
                            "inline string table '{name}' truncated"
                        )));
                    }
                    (
                        StringData::InlineShort {
                            inline8: &table_bytes[0..inline8_len],
                            lens: &table_bytes[inline8_len..lens_end],
                        },
                        DocIds::from_bytes(&table_bytes[doc_ids_off..doc_ids_end]),
                        rank_off,
                    )
                }
                ENCODING_STRING_RAW_REF => {
                    let prefix8_len = n
                        .checked_mul(8)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref prefix8 overflow".to_string()))?;
                    let off_len = n
                        .checked_mul(4)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref off overflow".to_string()))?;
                    let off_end = prefix8_len
                        .checked_add(off_len)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref off end overflow".to_string()))?;
                    let len_array_off = align8_checked(off_end)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref len align overflow".to_string()))?;
                    let len_array_end = len_array_off
                        .checked_add(off_len)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref len end overflow".to_string()))?;
                    let doc_ids_off = align8_checked(len_array_end)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref doc align overflow".to_string()))?;
                    let doc_ids_end = doc_ids_off
                        .checked_add(off_len)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref doc end overflow".to_string()))?;
                    let esc_hdr_off = align8_checked(doc_ids_end)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref esc hdr align overflow".to_string()))?;
                    let esc_blob_off = esc_hdr_off
                        .checked_add(8)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref esc blob off overflow".to_string()))?;
                    if esc_blob_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!(
                            "raw_ref table '{name}' truncated"
                        )));
                    }
                    let esc_len = usize::try_from(read_u64_le(table_bytes, esc_hdr_off))
                        .map_err(|_| Error::InvalidFormat("raw_ref esc_len overflow".to_string()))?;
                    let esc_blob_end = esc_blob_off
                        .checked_add(esc_len)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref esc end overflow".to_string()))?;
                    let rank_off = align8_checked(esc_blob_end)
                        .ok_or_else(|| Error::InvalidFormat("raw_ref rank align overflow".to_string()))?;
                    if rank_off > table_bytes.len() {
                        return Err(Error::InvalidFormat(format!(
                            "raw_ref table '{name}' escaped_blob extends past table"
                        )));
                    }
                    (
                        StringData::RawRef {
                            prefix8s: &table_bytes[0..prefix8_len],
                            offsets: &table_bytes[prefix8_len..off_end],
                            lens_and_flags: &table_bytes[len_array_off..len_array_end],
                            raw_docs,
                            escaped_blob: &table_bytes[esc_blob_off..esc_blob_end],
                        },
                        DocIds::from_bytes(&table_bytes[doc_ids_off..doc_ids_end]),
                        rank_off,
                    )
                }
                other => {
                    return Err(Error::InvalidFormat(format!(
                        "unknown physical encoding {other} for String field '{name}'"
                    )));
                }
            };
            let (ranks, tail_off) = parse_rank_slice(rank_flag, doc_count, table_bytes, rank_off, name)?;
            let presence = parse_presence_tail(encoding, doc_count, table_bytes, tail_off, name)?;
            Ok(FieldTable::String(StringTable {
                data,
                doc_ids,
                ranks,
                presence,
            }))
        }
    }
}
