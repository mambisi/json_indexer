//! `JIDX0005` trailing extensions directory encoding, decoding, and validation
//! for embedded composite multi-column tables and full-text inverted index blobs.

use crate::ds::FlatSet;
use crate::error::{Error, Result};

use super::composite::CompositeTable;
use super::encoding::{align8_checked, read_u16_le, read_u32_le, read_u64_le};
use super::layout::PlannedExtensions;
use super::validate::checked_table_slice;
use super::HeaderInfo;

/// Fixed byte size of the extensions directory header (`composite_count: u32`, `fulltext_count: u32`).
pub(crate) const EXT_DIR_HEADER_SIZE: usize = 8;

/// Fixed byte size of each composite or full-text entry in the extensions directory before its UTF-8 name.
pub(crate) const EXT_DIR_ENTRY_FIXED_SIZE: usize = 24;

/// Parsed directory record for an embedded composite table or full-text blob.
#[derive(Debug, Clone, Copy)]
pub(crate) struct ExtEntry<'a> {
    pub(crate) name: &'a str,
    pub(crate) data_off: usize,
    pub(crate) data_len: usize,
}

/// Validates the trailing `JIDX0005` extensions directory (composite tables + full-text blobs).
pub(crate) fn validate_extensions_dir(
    tables_body: &[u8],
    min_off: usize,
    max_data_end: usize,
    ext_dir_off: usize,
    ext_dir_end: usize,
) -> Result<()> {
    let ext_dir = &tables_body[ext_dir_off..ext_dir_end];
    if ext_dir.len() < EXT_DIR_HEADER_SIZE {
        return Err(Error::InvalidFormat(
            "extensions directory truncated before header".to_string(),
        ));
    }
    let comp_count = read_u32_le(ext_dir, 0) as usize;
    let ft_count = read_u32_le(ext_dir, 4) as usize;
    let mut cursor = EXT_DIR_HEADER_SIZE;

    let mut seen_comp = FlatSet::with_capacity(comp_count);
    for idx in 0..comp_count {
        let (entry, next_cur) = parse_ext_entry(ext_dir, cursor, "composite", idx)?;
        cursor = next_cur;
        if !seen_comp.insert(entry.name) {
            return Err(Error::InvalidSchema(format!(
                "duplicate composite index name '{}' in extensions directory",
                entry.name
            )));
        }
        let slice = checked_table_slice(
            tables_body,
            min_off,
            max_data_end,
            entry.data_off as u64,
            entry.data_len as u64,
            entry.name,
        )?;
        let _ = CompositeTable::parse(entry.name, slice)?;
    }

    let mut seen_ft = FlatSet::with_capacity(ft_count);
    for idx in 0..ft_count {
        let (entry, next_cur) = parse_ext_entry(ext_dir, cursor, "fulltext", idx)?;
        cursor = next_cur;
        if !seen_ft.insert(entry.name) {
            return Err(Error::InvalidSchema(format!(
                "duplicate full-text field name '{}' in extensions directory",
                entry.name
            )));
        }
        if !entry.data_off.is_multiple_of(8) || entry.data_off < min_off {
            return Err(Error::InvalidFormat(format!(
                "full-text blob '{}' offset {} is unaligned or overlaps doc locations",
                entry.name, entry.data_off
            )));
        }
        let end = entry.data_off.checked_add(entry.data_len).ok_or_else(|| {
            Error::InvalidFormat(format!("full-text blob '{}' end overflow", entry.name))
        })?;
        let padded_end = align8_checked(end).ok_or_else(|| {
            Error::InvalidFormat(format!("full-text blob '{}' pad overflow", entry.name))
        })?;
        if padded_end > max_data_end || end > tables_body.len() {
            return Err(Error::InvalidFormat(format!(
                "full-text blob '{}' ({}..{end}) extends past data region ({max_data_end})",
                entry.name, entry.data_off
            )));
        }
    }

    if cursor != ext_dir.len() {
        return Err(Error::InvalidFormat(format!(
            "trailing bytes in extensions directory: parsed {cursor} of {} bytes",
            ext_dir.len()
        )));
    }
    Ok(())
}

/// Parses one entry from `ext_dir` at `cursor`, returning `(ExtEntry, next_cursor)`.
pub(crate) fn parse_ext_entry<'a>(
    ext_dir: &'a [u8],
    cursor: usize,
    kind: &str,
    idx: usize,
) -> Result<(ExtEntry<'a>, usize)> {
    let fixed_end = cursor
        .checked_add(EXT_DIR_ENTRY_FIXED_SIZE)
        .ok_or_else(|| Error::InvalidFormat(format!("{kind} ext_dir cursor overflow")))?;
    if fixed_end > ext_dir.len() {
        return Err(Error::InvalidFormat(format!(
            "truncated {kind} extension directory entry {idx}"
        )));
    }
    let name_len = read_u16_le(ext_dir, cursor) as usize;
    let data_off_u64 = read_u64_le(ext_dir, cursor + 8);
    let data_len_u64 = read_u64_le(ext_dir, cursor + 16);
    let name_end = fixed_end
        .checked_add(name_len)
        .ok_or_else(|| Error::InvalidFormat(format!("{kind} ext_dir name overflow")))?;
    if name_end > ext_dir.len() {
        return Err(Error::InvalidFormat(format!(
            "{kind} extension entry {idx} name extends past ext_dir"
        )));
    }
    let name = std::str::from_utf8(&ext_dir[fixed_end..name_end]).map_err(|e| {
        Error::InvalidFormat(format!("invalid UTF-8 in {kind} extension name {idx}: {e}"))
    })?;
    let next_cursor = align8_checked(name_end)
        .ok_or_else(|| Error::InvalidFormat(format!("{kind} ext_dir align overflow")))?;
    if next_cursor > ext_dir.len() {
        return Err(Error::InvalidFormat(format!(
            "{kind} extension entry {idx} padding extends past ext_dir"
        )));
    }
    let data_off = usize::try_from(data_off_u64)
        .map_err(|_| Error::InvalidFormat(format!("{kind} '{name}' offset overflows usize")))?;
    let data_len = usize::try_from(data_len_u64)
        .map_err(|_| Error::InvalidFormat(format!("{kind} '{name}' length overflows usize")))?;
    Ok((
        ExtEntry {
            name,
            data_off,
            data_len,
        },
        next_cursor,
    ))
}

/// Returns `(ext_dir_slice, composite_count, fulltext_count)` for a validated `SstableView`.
#[inline]
pub(crate) fn ext_dir_slice(
    tables: &[u8],
    header: HeaderInfo,
) -> Option<(&[u8], usize, usize)> {
    if !header.has_extensions || header.tables_len < 8 || header.tables_len > tables.len() {
        return None;
    }
    let ext_dir_off = usize::try_from(read_u64_le(tables, header.tables_len - 8)).ok()?;
    let ext_dir_end = header.tables_len - 8;
    let ext_dir = tables.get(ext_dir_off..ext_dir_end)?;
    if ext_dir.len() < EXT_DIR_HEADER_SIZE {
        return None;
    }
    let comp_count = read_u32_le(ext_dir, 0) as usize;
    let ft_count = read_u32_le(ext_dir, 4) as usize;
    Some((ext_dir, comp_count, ft_count))
}

/// Writes the `JIDX0005` extensions directory plus its trailing 8-byte `ext_dir_off` trailer.
pub(crate) fn write_ext_dir_slice(
    ext: &PlannedExtensions<'_>,
    ext_dir_off: usize,
    dst: &mut [u8],
) {
    if !ext.has_extensions {
        return;
    }
    dst[0..4].copy_from_slice(&(ext.composites.len() as u32).to_le_bytes());
    dst[4..8].copy_from_slice(&(ext.fulltexts.len() as u32).to_le_bytes());
    let mut cursor = EXT_DIR_HEADER_SIZE;

    for c in &ext.composites {
        let nb = c.name.as_bytes();
        dst[cursor..cursor + 2].copy_from_slice(&(nb.len() as u16).to_le_bytes());
        dst[cursor + 2..cursor + 4].copy_from_slice(&c.num_cols.to_le_bytes());
        dst[cursor + 4..cursor + 8].copy_from_slice(&c.num_rows.to_le_bytes());
        dst[cursor + 8..cursor + 16].copy_from_slice(&(c.table_off as u64).to_le_bytes());
        dst[cursor + 16..cursor + 24].copy_from_slice(&(c.layout.total_len as u64).to_le_bytes());
        let name_end = cursor + EXT_DIR_ENTRY_FIXED_SIZE + nb.len();
        dst[cursor + EXT_DIR_ENTRY_FIXED_SIZE..name_end].copy_from_slice(nb);
        cursor = align8_checked(name_end).expect("ext_dir comp cursor");
    }

    for f in &ext.fulltexts {
        let nb = f.field.as_bytes();
        dst[cursor..cursor + 2].copy_from_slice(&(nb.len() as u16).to_le_bytes());
        dst[cursor + 2..cursor + 8].fill(0);
        dst[cursor + 8..cursor + 16].copy_from_slice(&(f.blob_off as u64).to_le_bytes());
        dst[cursor + 16..cursor + 24].copy_from_slice(&(f.blob_len as u64).to_le_bytes());
        let name_end = cursor + EXT_DIR_ENTRY_FIXED_SIZE + nb.len();
        dst[cursor + EXT_DIR_ENTRY_FIXED_SIZE..name_end].copy_from_slice(nb);
        cursor = align8_checked(name_end).expect("ext_dir ft cursor");
    }

    dst[cursor..cursor + 8].copy_from_slice(&(ext_dir_off as u64).to_le_bytes());
}
