//! Zero-copy `JIDX0005` SSTable reader ([`SstableView`]) and zero-leak
//! [`split_unified_bytes`] opener.

use crate::error::{Error, Result};

use super::composite::CompositeTable;
use super::encoding::{
    CHECKSUM_BLOCK_SIZE, CS_PRIME5, checksum64, cs_avalanche, cs_combine_block, hash_split_block,
    parse_footer, read_u32_le, read_u64_le,
};
use super::ext_dir::{EXT_DIR_HEADER_SIZE, ext_dir_slice, parse_ext_entry};
use super::tables::FieldTable;
use super::validate::{parse_field_table, validate_tables_with_header};
use super::{DocSpansMode, FOOTER_SIZE, FieldId, FieldMeta, FieldRecord, FieldType, HeaderInfo};

/// Backing storage for validated field directory records inside an [`SstableView`].
#[derive(Debug, Clone)]
enum FieldRecords<'a> {
    Borrowed(&'a [FieldRecord]),
    Owned(Vec<FieldRecord>),
}

impl FieldRecords<'_> {
    #[inline]
    fn as_slice(&self) -> &[FieldRecord] {
        match self {
            Self::Borrowed(slice) => slice,
            Self::Owned(vec) => vec.as_slice(),
        }
    }
}

/// Zero-copy read-only view over a `JIDX0004` flat SSTable (`raw_docs: &'a str` + `tables: &'a [u8]`).
#[derive(Debug, Clone)]
pub struct SstableView<'a> {
    pub(crate) tables: &'a [u8],
    pub(crate) raw_docs: &'a str,
    pub(crate) header: HeaderInfo,
    records: FieldRecords<'a>,
}

/// Validates a unified `JIDX0004` file buffer's length, trailing 64-byte footer,
/// section geometry, and zero alignment padding (without running the checksum).
fn validate_unified_footer_and_geometry(bytes: &[u8]) -> Result<HeaderInfo> {
    if bytes.len() < FOOTER_SIZE {
        return Err(Error::InvalidFormat(format!(
            "SSTable buffer too short for footer: {} bytes (need at least {FOOTER_SIZE})",
            bytes.len()
        )));
    }
    if !bytes.len().is_multiple_of(8) {
        return Err(Error::InvalidFormat(format!(
            "SSTable file length {} is not 8-byte aligned",
            bytes.len()
        )));
    }

    let footer_start = bytes.len() - FOOTER_SIZE;
    let header = parse_footer(&bytes[footer_start..])?;

    let expected_total = header
        .tables_off
        .checked_add(header.tables_len)
        .and_then(|v| v.checked_add(FOOTER_SIZE))
        .ok_or_else(|| Error::InvalidFormat("SSTable total length overflow".to_string()))?;
    if expected_total != bytes.len() {
        return Err(Error::InvalidFormat(format!(
            "SSTable length mismatch: footer expects {expected_total} bytes, buffer has {}",
            bytes.len()
        )));
    }

    if bytes[header.raw_docs_len..header.tables_off]
        .iter()
        .any(|&b| b != 0)
    {
        return Err(Error::InvalidFormat(
            "non-zero alignment padding bytes between raw_docs and tables".to_string(),
        ));
    }

    Ok(header)
}

/// Validates a unified `JIDX0004` file envelope including its 64-bit checksum.
fn validate_unified_envelope(bytes: &[u8]) -> Result<HeaderInfo> {
    let header = validate_unified_footer_and_geometry(bytes)?;
    let computed = checksum64(&bytes[..bytes.len() - 8]);
    if computed != header.checksum {
        return Err(Error::CorruptedChecksum {
            expected: header.checksum,
            actual: computed,
        });
    }
    Ok(header)
}

/// Opens a unified `JIDX0004` SSTable `Vec<u8>` into `(String, Vec<u8>, HeaderInfo, Vec<FieldRecord>)`
/// with **zero copy of `raw_docs`**, full-file 64-bit checksum verification, and
/// in-place UTF-8 validation.
///
/// On files `>= 1 MiB`, overlaps the parallel 64-bit full-file integrity checksum
/// with full document offset/span, UTF-8 boundary, field directory, and table
/// validation inside a single [`std::thread::scope`].
pub fn split_unified_bytes(
    mut bytes: Vec<u8>,
) -> Result<(String, Vec<u8>, HeaderInfo, Vec<FieldRecord>)> {
    let total_hashed_len = bytes.len().saturating_sub(8);
    let header = validate_unified_footer_and_geometry(&bytes)?;
    let n_blocks = total_hashed_len.div_ceil(CHECKSUM_BLOCK_SIZE);

    if n_blocks < 4 {
        let computed = checksum64(&bytes[..total_hashed_len]);
        if computed != header.checksum {
            return Err(Error::CorruptedChecksum {
                expected: header.checksum,
                actual: computed,
            });
        }
        let tables = bytes.split_off(header.tables_off);
        bytes.truncate(header.raw_docs_len);
        bytes.shrink_to_fit();
        let raw_docs = String::from_utf8(bytes)
            .map_err(|e| Error::InvalidJson(format!("SSTable raw_docs is not valid UTF-8: {e}")))?;
        let records = validate_tables_with_header(&raw_docs, &tables, header)?;
        return Ok((raw_docs, tables, header, records));
    }

    let tables = bytes.split_off(header.tables_off);
    bytes.truncate(header.raw_docs_len);
    bytes.shrink_to_fit();
    let raw_docs = String::from_utf8(bytes)
        .map_err(|e| Error::InvalidJson(format!("SSTable raw_docs is not valid UTF-8: {e}")))?;

    let raw_bytes = raw_docs.as_bytes();
    let tables_prefix = &tables[..tables.len() - 8];
    let tables_off = header.tables_off;
    let max_threads = if total_hashed_len < 16 * 1024 * 1024 {
        4
    } else {
        8
    };
    let cs_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1)
        .min(max_threads)
        .min(n_blocks)
        .max(1);

    let mut block_hashes = vec![0u64; n_blocks];
    let blocks_per_thread = n_blocks.div_ceil(cs_threads);
    let mut records_res: Result<Vec<FieldRecord>> = Ok(Vec::new());

    std::thread::scope(|scope| {
        let mut rem_hashes = block_hashes.as_mut_slice();
        let mut t = 0usize;
        while t + 1 < cs_threads && t * blocks_per_thread < n_blocks {
            let b_start = t * blocks_per_thread;
            let b_end = (b_start + blocks_per_thread).min(n_blocks);
            let (out_slice, next_rem) = rem_hashes.split_at_mut(b_end - b_start);
            rem_hashes = next_rem;
            scope.spawn(move || {
                for (i, dst) in out_slice.iter_mut().enumerate() {
                    *dst = hash_split_block(
                        raw_bytes,
                        tables_off,
                        tables_prefix,
                        total_hashed_len,
                        b_start + i,
                    );
                }
            });
            t += 1;
        }

        let b_start = t * blocks_per_thread;
        for (i, dst) in rem_hashes.iter_mut().enumerate() {
            *dst = hash_split_block(
                raw_bytes,
                tables_off,
                tables_prefix,
                total_hashed_len,
                b_start + i,
            );
        }
        records_res = validate_tables_with_header(&raw_docs, &tables, header);
    });

    let mut acc = CS_PRIME5;
    for (idx, bh) in block_hashes.into_iter().enumerate() {
        acc = cs_combine_block(acc, bh, idx as u64);
    }
    let computed = cs_avalanche(acc ^ (total_hashed_len as u64));
    if computed != header.checksum {
        return Err(Error::CorruptedChecksum {
            expected: header.checksum,
            actual: computed,
        });
    }

    let records = records_res?;
    Ok((raw_docs, tables, header, records))
}

impl<'a> SstableView<'a> {
    /// Parses and validates a unified `JIDX0004` SSTable byte slice once
    /// (verifying footer, 64-bit checksum, UTF-8 `raw_docs`, offsets/spans,
    /// field directory, and tables), returning `(HeaderInfo, Vec<FieldRecord>)`.
    pub fn parse_metadata(bytes: &[u8]) -> Result<(HeaderInfo, Vec<FieldRecord>)> {
        let header = validate_unified_envelope(bytes)?;
        let raw_docs = std::str::from_utf8(&bytes[..header.raw_docs_len])
            .map_err(|e| Error::InvalidJson(format!("SSTable raw_docs is not valid UTF-8: {e}")))?;
        let tables = &bytes[header.tables_off..];
        let records = validate_tables_with_header(raw_docs, tables, header)?;
        Ok((header, records))
    }

    /// Parses and validates a `(raw_docs: &str, tables: &[u8])` SSTable pair.
    pub fn parse_split_metadata(
        raw_docs: &str,
        tables: &[u8],
    ) -> Result<(HeaderInfo, Vec<FieldRecord>)> {
        if tables.len() < FOOTER_SIZE {
            return Err(Error::InvalidFormat(format!(
                "tables buffer too short for footer: {} bytes (need at least {FOOTER_SIZE})",
                tables.len()
            )));
        }
        let footer_start = tables.len() - FOOTER_SIZE;
        let header = parse_footer(&tables[footer_start..])?;
        let records = validate_tables_with_header(raw_docs, tables, header)?;
        Ok((header, records))
    }

    /// Constructs a zero-copy [`SstableView`] from pre-validated `raw_docs`,
    /// `tables`, [`HeaderInfo`], and [`FieldRecord`] slices with zero heap
    /// allocation, zero re-parsing, and zero UTF-8 re-checking.
    #[inline]
    pub const fn from_validated(
        raw_docs: &'a str,
        tables: &'a [u8],
        header: HeaderInfo,
        records: &'a [FieldRecord],
    ) -> Self {
        Self {
            tables,
            raw_docs,
            header,
            records: FieldRecords::Borrowed(records),
        }
    }

    /// Alias for [`SstableView::from_validated`].
    #[inline]
    pub const fn from_validated_split(
        raw_docs: &'a str,
        tables: &'a [u8],
        header: HeaderInfo,
        records: &'a [FieldRecord],
    ) -> Self {
        Self::from_validated(raw_docs, tables, header, records)
    }

    /// Parses and validates a unified `JIDX0004` SSTable byte buffer.
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        let header = validate_unified_envelope(bytes)?;
        let raw_docs = std::str::from_utf8(&bytes[..header.raw_docs_len])
            .map_err(|e| Error::InvalidJson(format!("SSTable raw_docs is not valid UTF-8: {e}")))?;
        let tables = &bytes[header.tables_off..];
        let records = validate_tables_with_header(raw_docs, tables, header)?;
        Ok(Self {
            tables,
            raw_docs,
            header,
            records: FieldRecords::Owned(records),
        })
    }

    /// Parses and validates a `(raw_docs: &'a str, tables: &'a [u8])` SSTable.
    pub fn parse_split(raw_docs: &'a str, tables: &'a [u8]) -> Result<Self> {
        let (header, records) = Self::parse_split_metadata(raw_docs, tables)?;
        Ok(Self {
            tables,
            raw_docs,
            header,
            records: FieldRecords::Owned(records),
        })
    }

    /// Returns the pre-validated UTF-8 `raw_docs` backing slice.
    #[inline]
    pub const fn raw_docs(&self) -> &'a str {
        self.raw_docs
    }

    /// Returns the backing `tables` byte slice (including trailing 64-byte footer).
    #[inline]
    pub const fn tables_bytes(&self) -> &'a [u8] {
        self.tables
    }

    /// Returns the validated [`HeaderInfo`] for this view.
    #[inline]
    pub const fn header(&self) -> HeaderInfo {
        self.header
    }

    /// Returns the [`DocSpansMode`] describing how document ranges are encoded.
    #[inline]
    pub const fn doc_spans_mode(&self) -> DocSpansMode {
        self.header.doc_spans_mode
    }

    /// Returns `true` if this view encodes document locations as `(start, len)` spans.
    #[inline]
    pub const fn is_split(&self) -> bool {
        self.header.doc_spans_mode.is_split()
    }

    /// Returns the total number of documents stored in this SSTable.
    #[inline]
    pub const fn doc_count(&self) -> u32 {
        self.header.doc_count
    }

    /// Returns the raw JSON UTF-8 string slice of `doc_id` in $O(1)$ time with
    /// zero copying and zero UTF-8 re-checking.
    #[inline]
    pub fn doc_str(&self, doc_id: u32) -> Option<&'a str> {
        if doc_id >= self.header.doc_count {
            return None;
        }
        let idx = doc_id as usize;
        match self.header.doc_spans_mode {
            DocSpansMode::ContiguousU32 => {
                let off_pos = idx.checked_mul(4)?;
                if off_pos.checked_add(8)? > self.tables.len() {
                    return None;
                }
                let start = read_u32_le(self.tables, off_pos) as usize;
                let end = read_u32_le(self.tables, off_pos + 4) as usize;
                self.raw_docs.get(start..end)
            }
            DocSpansMode::ContiguousU64 => {
                let off_pos = idx.checked_mul(8)?;
                if off_pos.checked_add(16)? > self.tables.len() {
                    return None;
                }
                let start = usize::try_from(read_u64_le(self.tables, off_pos)).ok()?;
                let end = usize::try_from(read_u64_le(self.tables, off_pos + 8)).ok()?;
                self.raw_docs.get(start..end)
            }
            DocSpansMode::SpansU32 => {
                let off_pos = idx.checked_mul(8)?;
                if off_pos.checked_add(8)? > self.tables.len() {
                    return None;
                }
                let start = read_u32_le(self.tables, off_pos) as usize;
                let len = read_u32_le(self.tables, off_pos + 4) as usize;
                let end = start.checked_add(len)?;
                self.raw_docs.get(start..end)
            }
            DocSpansMode::SpansU64 => {
                let off_pos = idx.checked_mul(16)?;
                if off_pos.checked_add(16)? > self.tables.len() {
                    return None;
                }
                let start = usize::try_from(read_u64_le(self.tables, off_pos)).ok()?;
                let len = usize::try_from(read_u64_le(self.tables, off_pos + 8)).ok()?;
                let end = start.checked_add(len)?;
                self.raw_docs.get(start..end)
            }
        }
    }

    /// Returns the raw JSON bytes of `doc_id` in $O(1)$ time with zero copying.
    #[inline]
    pub fn doc_bytes(&self, doc_id: u32) -> Option<&'a [u8]> {
        self.doc_str(doc_id).map(str::as_bytes)
    }

    /// Returns the number of indexed fields in this SSTable.
    #[inline]
    pub fn field_count(&self) -> usize {
        self.records.as_slice().len()
    }

    /// Returns an iterator over all indexed field names in directory order.
    #[inline]
    pub fn field_names(&self) -> impl ExactSizeIterator<Item = &'a str> + '_ {
        self.records.as_slice().iter().map(|rec| {
            rec.name_off
                .checked_add(rec.name_len)
                .and_then(|end| self.tables.get(rec.name_off..end))
                .and_then(|slice| std::str::from_utf8(slice).ok())
                .unwrap_or("")
        })
    }

    /// Resolves a field `name` to its opaque [`FieldId`] handle.
    #[inline]
    pub fn field_id(&self, name: &str) -> Option<FieldId> {
        let target = name.as_bytes();
        for (idx, rec) in self.records.as_slice().iter().enumerate() {
            if rec.name_len != target.len() {
                continue;
            }
            let Some(end) = rec.name_off.checked_add(rec.name_len) else {
                continue;
            };
            if self.tables.get(rec.name_off..end) == Some(target) {
                return Some(FieldId::new(idx));
            }
        }
        None
    }

    /// Returns the field name for `id` in $O(1)$ time.
    #[inline]
    pub fn field_name_by_id(&self, id: FieldId) -> Option<&'a str> {
        let rec = self.records.as_slice().get(id.index())?;
        let end = rec.name_off.checked_add(rec.name_len)?;
        let slice = self.tables.get(rec.name_off..end)?;
        std::str::from_utf8(slice).ok()
    }

    /// Returns the [`FieldType`] for `id` in $O(1)$ time.
    #[inline]
    pub fn field_type_by_id(&self, id: FieldId) -> Option<FieldType> {
        self.records
            .as_slice()
            .get(id.index())
            .map(|rec| rec.field_type)
    }

    /// Returns `true` if the field identified by `id` is multi-valued.
    #[inline]
    pub fn field_is_multivalue_by_id(&self, id: FieldId) -> Option<bool> {
        self.records
            .as_slice()
            .get(id.index())
            .map(FieldRecord::is_multivalue)
    }

    /// Returns the directory [`FieldMeta`] for `id` in $O(1)$ time.
    #[inline]
    pub fn field_meta_by_id(&self, id: FieldId) -> Option<FieldMeta<'a>> {
        let rec = self.records.as_slice().get(id.index())?;
        let name = self.field_name_by_id(id)?;
        Some(FieldMeta {
            name,
            field_type: rec.field_type,
            is_multivalue: rec.is_multivalue(),
            table_off: rec.table_off as u64,
            table_len: rec.table_len as u64,
            entry_count: rec.entry_count,
        })
    }

    /// Returns the typed zero-copy [`FieldTable`] for `id` in $O(1)$ time.
    #[inline]
    pub fn field_table_by_id(&self, id: FieldId) -> Option<FieldTable<'a>> {
        let rec = self.records.as_slice().get(id.index())?;
        let table_end = rec.table_off.checked_add(rec.table_len)?;
        let table_bytes = self.tables.get(rec.table_off..table_end)?;
        parse_field_table(
            rec.field_type,
            rec.encoding,
            rec.entry_count,
            self.header.doc_count as usize,
            table_bytes,
            self.raw_docs,
            "",
        )
        .ok()
    }

    /// Returns the directory metadata for `name`, if indexed.
    #[inline]
    pub fn field_meta(&self, name: &str) -> Option<FieldMeta<'a>> {
        let id = self.field_id(name)?;
        self.field_meta_by_id(id)
    }

    /// Returns the [`FieldType`] of `name`, if indexed.
    #[inline]
    pub fn field_type(&self, name: &str) -> Option<FieldType> {
        let id = self.field_id(name)?;
        self.field_type_by_id(id)
    }

    /// Returns the typed zero-copy SSTable for `name`, if indexed.
    #[inline]
    pub fn field_table(&self, name: &str) -> Option<FieldTable<'a>> {
        let id = self.field_id(name)?;
        self.field_table_by_id(id)
    }

    // ------------------------------------------------------------------------
    // JIDX0005 Extensions: Composite Multi-Column Indexes & Full-Text Blobs
    // ------------------------------------------------------------------------

    /// Returns the number of embedded composite multi-column indexes.
    #[inline]
    pub fn composite_count(&self) -> usize {
        ext_dir_slice(self.tables, self.header)
            .map(|(_, comp_count, _)| comp_count)
            .unwrap_or(0)
    }

    /// Returns the names of all embedded composite multi-column indexes in directory order.
    pub fn composite_names(&self) -> Vec<&'a str> {
        let Some((ext_dir, comp_count, _)) = ext_dir_slice(self.tables, self.header) else {
            return Vec::new();
        };
        let mut names = Vec::with_capacity(comp_count);
        let mut cursor = EXT_DIR_HEADER_SIZE;
        for idx in 0..comp_count {
            let Ok((entry, next)) = parse_ext_entry(ext_dir, cursor, "composite", idx) else {
                break;
            };
            names.push(entry.name);
            cursor = next;
        }
        names
    }

    /// Looks up a zero-copy [`CompositeTable`] by its unique `name`.
    pub fn composite_table(&self, name: &str) -> Option<CompositeTable<'a>> {
        let (ext_dir, comp_count, _) = ext_dir_slice(self.tables, self.header)?;
        let mut cursor = EXT_DIR_HEADER_SIZE;
        for idx in 0..comp_count {
            let (entry, next) = parse_ext_entry(ext_dir, cursor, "composite", idx).ok()?;
            cursor = next;
            if entry.name == name {
                let end = entry.data_off.checked_add(entry.data_len)?;
                let slice = self.tables.get(entry.data_off..end)?;
                return CompositeTable::parse(entry.name, slice).ok();
            }
        }
        None
    }

    /// Returns the zero-copy [`CompositeTable`] at 0-based directory slot `idx`.
    pub fn composite_table_by_idx(&self, idx: usize) -> Option<CompositeTable<'a>> {
        let (ext_dir, comp_count, _) = ext_dir_slice(self.tables, self.header)?;
        if idx >= comp_count {
            return None;
        }
        let mut cursor = EXT_DIR_HEADER_SIZE;
        for i in 0..=idx {
            let (entry, next) = parse_ext_entry(ext_dir, cursor, "composite", i).ok()?;
            cursor = next;
            if i == idx {
                let end = entry.data_off.checked_add(entry.data_len)?;
                let slice = self.tables.get(entry.data_off..end)?;
                return CompositeTable::parse(entry.name, slice).ok();
            }
        }
        None
    }

    /// Returns the number of embedded full-text inverted index blobs.
    #[inline]
    pub fn fulltext_count(&self) -> usize {
        ext_dir_slice(self.tables, self.header)
            .map(|(_, _, ft_count)| ft_count)
            .unwrap_or(0)
    }

    /// Returns the field names of all embedded full-text blobs in directory order.
    pub fn fulltext_fields(&self) -> Vec<&'a str> {
        let Some((ext_dir, comp_count, ft_count)) = ext_dir_slice(self.tables, self.header) else {
            return Vec::new();
        };
        let mut cursor = EXT_DIR_HEADER_SIZE;
        for idx in 0..comp_count {
            let Ok((_, next)) = parse_ext_entry(ext_dir, cursor, "composite", idx) else {
                return Vec::new();
            };
            cursor = next;
        }
        let mut names = Vec::with_capacity(ft_count);
        for idx in 0..ft_count {
            let Ok((entry, next)) = parse_ext_entry(ext_dir, cursor, "fulltext", idx) else {
                break;
            };
            names.push(entry.name);
            cursor = next;
        }
        names
    }

    /// Returns the zero-copy embedded full-text binary blob for `field`, if present.
    pub fn fulltext_bytes(&self, field: &str) -> Option<&'a [u8]> {
        let (ext_dir, comp_count, ft_count) = ext_dir_slice(self.tables, self.header)?;
        let mut cursor = EXT_DIR_HEADER_SIZE;
        for idx in 0..comp_count {
            let (_, next) = parse_ext_entry(ext_dir, cursor, "composite", idx).ok()?;
            cursor = next;
        }
        for idx in 0..ft_count {
            let (entry, next) = parse_ext_entry(ext_dir, cursor, "fulltext", idx).ok()?;
            cursor = next;
            if entry.name == field {
                let end = entry.data_off.checked_add(entry.data_len)?;
                return self.tables.get(entry.data_off..end);
            }
        }
        None
    }
}

