//! Serial SSTable builder ([`SstableWriter`]) and zero-relocation streaming
//! saver ([`stream_unified_sstable`], [`stream_unified_parts`]) for `JIDX0005`.

use std::cmp::Ordering;
use std::io::Write;

use crate::ds::FlatSet;
use crate::error::{Error, Result};
use crate::num::{NumberKey, encode_f64};

use super::composite::CompositeColumn;
use super::encoding::{
    Checksum64, bitmap_padded_len, checksum64, encode_footer_prefix, pad_to_8, prefix8,
    read_u64_le, set_bitmap_bit,
};
use super::layout::{copy_masked_bitmap, plan_presence_flags};
use super::reader::SstableView;
use super::{
    ColumnFlags, DocSpansMode, ENCODING_DEFAULT, ENCODING_INT32, ENCODING_MIXED_NUMBER,
    ENCODING_STRING_INLINE_SHORT, FLAG_HAS_NULL_BITMAP, FLAG_HAS_PRESENT_BITMAP, FOOTER_SIZE,
    FieldType, MAGIC, RANK_FLAG_U16, RANK_FLAG_U32, choose_rank_flag,
};

// ============================================================================
// SstableWriter
// ============================================================================

#[derive(Debug, Clone)]
struct PendingFieldMeta {
    name: String,
    field_type: FieldType,
    encoding: u8,
    table_off: u64,
    table_len: u64,
    entry_count: u32,
}

#[derive(Debug, Clone)]
struct PendingCompositeMeta {
    name: String,
    num_cols: u16,
    num_rows: u32,
    table_off: u64,
    table_len: u64,
}

#[derive(Debug, Clone)]
struct PendingFullTextMeta {
    field: String,
    blob_off: u64,
    blob_len: u64,
}

/// Serializes raw UTF-8 JSON documents, pre-sorted per-field tables, optional
/// composite multi-column tables, and optional full-text blobs into a single
/// 8-byte aligned, little-endian `JIDX0005` SSTable `Vec<u8>`.
#[derive(Debug)]
pub struct SstableWriter {
    buf: Vec<u8>,
    doc_offsets: Vec<u64>,
    raw_docs_len: u64,
    tables_off: Option<usize>,
    fields: Vec<PendingFieldMeta>,
    field_names: FlatSet<String>,
    composites: Vec<PendingCompositeMeta>,
    composite_names: FlatSet<String>,
    fulltexts: Vec<PendingFullTextMeta>,
    fulltext_names: FlatSet<String>,
}

impl Default for SstableWriter {
    fn default() -> Self {
        Self::new()
    }
}

impl SstableWriter {
    /// Creates a new empty `SstableWriter`.
    pub fn new() -> Self {
        Self::with_capacity(1024)
    }

    /// Creates a new `SstableWriter` pre-allocating approximately `bytes_hint` bytes.
    pub fn with_capacity(bytes_hint: usize) -> Self {
        Self {
            buf: Vec::with_capacity(bytes_hint.max(FOOTER_SIZE)),
            doc_offsets: vec![0u64],
            raw_docs_len: 0,
            tables_off: None,
            fields: Vec::new(),
            field_names: FlatSet::new(),
            composites: Vec::new(),
            composite_names: FlatSet::new(),
            fulltexts: Vec::new(),
            fulltext_names: FlatSet::new(),
        }
    }

    /// Returns the number of documents added so far.
    #[inline]
    pub fn doc_count(&self) -> u32 {
        (self.doc_offsets.len() - 1) as u32
    }

    /// Appends a single raw UTF-8 document byte slice and returns its `doc_id`.
    pub fn add_doc(&mut self, doc: &[u8]) -> Result<u32> {
        if self.tables_off.is_some() {
            return Err(Error::InvalidFormat(
                "cannot add documents after field tables have been written".to_string(),
            ));
        }
        std::str::from_utf8(doc)
            .map_err(|e| Error::InvalidJson(format!("document bytes are not valid UTF-8: {e}")))?;
        let doc_id = self.doc_offsets.len() - 1;
        if doc_id >= u32::MAX as usize {
            return Err(Error::CapacityExceeded(
                "document count exceeds u32::MAX".to_string(),
            ));
        }
        self.buf.extend_from_slice(doc);
        self.raw_docs_len = self
            .raw_docs_len
            .checked_add(doc.len() as u64)
            .ok_or_else(|| Error::CapacityExceeded("raw_docs length overflow".to_string()))?;
        self.doc_offsets.push(self.raw_docs_len);
        Ok(doc_id as u32)
    }

    /// Appends a sequence of raw document slices.
    pub fn add_docs<'a, I>(&mut self, docs: I) -> Result<()>
    where
        I: IntoIterator<Item = &'a [u8]>,
    {
        let iter = docs.into_iter();
        let (lower, _) = iter.size_hint();
        self.doc_offsets.reserve(lower);
        for doc in iter {
            self.add_doc(doc)?;
        }
        Ok(())
    }

    /// Appends raw documents described by `(start, end)` byte spans into `source`.
    pub fn add_docs_from_spans(&mut self, source: &[u8], spans: &[(usize, usize)]) -> Result<()> {
        if self.tables_off.is_some() {
            return Err(Error::InvalidFormat(
                "cannot add documents after field tables have been written".to_string(),
            ));
        }
        let total_bytes: usize = spans.iter().try_fold(0usize, |acc, &(s, e)| {
            if s > e || e > source.len() {
                return Err(Error::InvalidFormat(format!(
                    "document span ({s}, {e}) out of bounds for source length {}",
                    source.len()
                )));
            }
            acc.checked_add(e - s)
                .ok_or_else(|| Error::CapacityExceeded("total document size overflow".to_string()))
        })?;
        self.buf.reserve(total_bytes);
        self.doc_offsets.reserve(spans.len());
        for &(s, e) in spans {
            self.add_doc(&source[s..e])?;
        }
        Ok(())
    }

    fn seal_docs(&mut self) -> usize {
        if let Some(off) = self.tables_off {
            return off;
        }
        pad_to_8(&mut self.buf);
        let tables_off = self.buf.len();
        if self.raw_docs_len <= u32::MAX as u64 {
            self.buf.reserve(self.doc_offsets.len() * 4 + 8);
            for &doc_off in &self.doc_offsets {
                self.buf.extend_from_slice(&(doc_off as u32).to_le_bytes());
            }
            pad_to_8(&mut self.buf);
        } else {
            self.buf.reserve(self.doc_offsets.len() * 8);
            for &doc_off in &self.doc_offsets {
                self.buf.extend_from_slice(&doc_off.to_le_bytes());
            }
        }
        self.tables_off = Some(tables_off);
        tables_off
    }

    fn prepare_field(&mut self, name: String, entry_count: usize) -> Result<(String, u32, usize)> {
        if name.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema(format!(
                "field name '{name}' exceeds maximum length of {} bytes",
                u16::MAX
            )));
        }
        if !self.field_names.insert(name.clone()) {
            return Err(Error::InvalidSchema(format!(
                "duplicate indexed field name '{name}'"
            )));
        }
        let count_u32 = u32::try_from(entry_count).map_err(|_| {
            Error::CapacityExceeded(format!("field '{name}' entry count exceeds u32::MAX"))
        })?;
        let tables_off = self.seal_docs();
        pad_to_8(&mut self.buf);
        Ok((name, count_u32, tables_off))
    }

    fn append_rank_array_from_doc_ids(
        &mut self,
        doc_ids: impl Iterator<Item = u32>,
        rank_flag: u8,
    ) {
        let doc_count = self.doc_count() as usize;
        match rank_flag {
            RANK_FLAG_U16 => {
                let mut ranks = vec![u16::MAX; doc_count];
                for (rank, doc_id) in doc_ids.enumerate() {
                    if let Some(slot) = ranks.get_mut(doc_id as usize) {
                        *slot = rank as u16;
                    }
                }
                self.buf.reserve(doc_count * 2 + 8);
                for r in ranks {
                    self.buf.extend_from_slice(&r.to_le_bytes());
                }
                pad_to_8(&mut self.buf);
            }
            RANK_FLAG_U32 => {
                let mut ranks = vec![u32::MAX; doc_count];
                for (rank, doc_id) in doc_ids.enumerate() {
                    if let Some(slot) = ranks.get_mut(doc_id as usize) {
                        *slot = rank as u32;
                    }
                }
                self.buf.reserve(doc_count * 4 + 8);
                for r in ranks {
                    self.buf.extend_from_slice(&r.to_le_bytes());
                }
                pad_to_8(&mut self.buf);
            }
            _ => {}
        }
    }

    fn append_presence_tail(
        &mut self,
        presence_bits: u8,
        flags: ColumnFlags<'_>,
        doc_ids_iter: impl Iterator<Item = u32>,
    ) {
        let doc_count = self.doc_count() as usize;
        let padded_bm = bitmap_padded_len(doc_count).expect("bitmap padded len");

        if (presence_bits & FLAG_HAS_PRESENT_BITMAP) != 0 {
            let start = self.buf.len();
            self.buf.resize(start + padded_bm, 0);
            let dst = &mut self.buf[start..start + padded_bm];
            if let Some(pb) = flags.present_bitmap {
                copy_masked_bitmap(pb, doc_count, dst);
            } else {
                for id in doc_ids_iter {
                    set_bitmap_bit(dst, id);
                }
            }
        }
        if (presence_bits & FLAG_HAS_NULL_BITMAP) != 0
            && let Some(nb) = flags.null_bitmap
        {
            let start = self.buf.len();
            self.buf.resize(start + padded_bm, 0);
            copy_masked_bitmap(nb, doc_count, &mut self.buf[start..start + padded_bm]);
        }
    }

    /// Writes a pre-sorted scalar `Int` (`i64`) field table with inferred presence.
    pub fn add_int_field(
        &mut self,
        name: impl Into<String>,
        entries: &[(i64, u32)],
    ) -> Result<()> {
        self.add_int_field_with_flags(name, entries, ColumnFlags::default())
    }

    /// Writes a pre-sorted `Int` (`i64`) field table with explicit [`ColumnFlags`].
    pub fn add_int_field_with_flags(
        &mut self,
        name: impl Into<String>,
        entries: &[(i64, u32)],
        flags: ColumnFlags<'_>,
    ) -> Result<()> {
        let (name, entry_count, tables_off) = self.prepare_field(name.into(), entries.len())?;
        for pair in entries.windows(2) {
            if pair[0] > pair[1] {
                return Err(Error::InvalidFormat(format!(
                    "int field '{name}' entries are not sorted"
                )));
            }
        }
        let doc_count = self.doc_count() as usize;
        let (presence_bits, _) = plan_presence_flags(&name, flags, doc_count, entries.len())?;
        let use_int32 = !entries.is_empty()
            && entries[0].0 >= i32::MIN as i64
            && entries[entries.len() - 1].0 <= i32::MAX as i64;
        let rank_flag = choose_rank_flag(doc_count, entries.len(), flags.is_multivalue);

        let abs_start = self.buf.len();
        let key_enc = if use_int32 {
            self.buf.reserve(entries.len() * 8 + 16);
            for &(k, _) in entries {
                self.buf.extend_from_slice(&(k as i32).to_le_bytes());
            }
            pad_to_8(&mut self.buf);
            for &(_, doc_id) in entries {
                self.buf.extend_from_slice(&doc_id.to_le_bytes());
            }
            pad_to_8(&mut self.buf);
            ENCODING_INT32
        } else {
            self.buf.reserve(entries.len() * 12 + 8);
            for &(k, _) in entries {
                self.buf.extend_from_slice(&k.to_le_bytes());
            }
            for &(_, doc_id) in entries {
                self.buf.extend_from_slice(&doc_id.to_le_bytes());
            }
            pad_to_8(&mut self.buf);
            ENCODING_DEFAULT
        };
        self.append_rank_array_from_doc_ids(entries.iter().map(|&(_, id)| id), rank_flag);
        self.append_presence_tail(presence_bits, flags, entries.iter().map(|&(_, id)| id));

        self.fields.push(PendingFieldMeta {
            name,
            field_type: FieldType::Int,
            encoding: key_enc | rank_flag | presence_bits,
            table_off: (abs_start - tables_off) as u64,
            table_len: (self.buf.len() - abs_start) as u64,
            entry_count,
        });
        Ok(())
    }

    /// Writes a pre-sorted scalar `Float` (`f64`) field table with inferred presence.
    pub fn add_float_field(
        &mut self,
        name: impl Into<String>,
        entries: &[(f64, u32)],
    ) -> Result<()> {
        self.add_float_field_with_flags(name, entries, ColumnFlags::default())
    }

    /// Writes a pre-sorted `Float` (`f64`) field table with explicit [`ColumnFlags`].
    pub fn add_float_field_with_flags(
        &mut self,
        name: impl Into<String>,
        entries: &[(f64, u32)],
        flags: ColumnFlags<'_>,
    ) -> Result<()> {
        let (name, entry_count, tables_off) = self.prepare_field(name.into(), entries.len())?;
        let mut prev: Option<(u64, u32)> = None;
        for &(k, doc_id) in entries {
            let enc = encode_f64(k);
            if let Some(p) = prev
                && p > (enc, doc_id)
            {
                return Err(Error::InvalidFormat(format!(
                    "float field '{name}' entries are not sorted"
                )));
            }
            prev = Some((enc, doc_id));
        }
        let doc_count = self.doc_count() as usize;
        let (presence_bits, _) = plan_presence_flags(&name, flags, doc_count, entries.len())?;
        let rank_flag = choose_rank_flag(doc_count, entries.len(), flags.is_multivalue);
        let abs_start = self.buf.len();
        self.buf.reserve(entries.len() * 12 + 8);
        for &(k, _) in entries {
            self.buf.extend_from_slice(&encode_f64(k).to_le_bytes());
        }
        for &(_, doc_id) in entries {
            self.buf.extend_from_slice(&doc_id.to_le_bytes());
        }
        pad_to_8(&mut self.buf);
        self.append_rank_array_from_doc_ids(entries.iter().map(|&(_, id)| id), rank_flag);
        self.append_presence_tail(presence_bits, flags, entries.iter().map(|&(_, id)| id));

        self.fields.push(PendingFieldMeta {
            name,
            field_type: FieldType::Float,
            encoding: ENCODING_DEFAULT | rank_flag | presence_bits,
            table_off: (abs_start - tables_off) as u64,
            table_len: (self.buf.len() - abs_start) as u64,
            entry_count,
        });
        Ok(())
    }

    /// Writes a pre-sorted `Float` table whose keys are already encoded with [`encode_f64`].
    pub fn add_encoded_float_field(
        &mut self,
        name: impl Into<String>,
        entries: &[(u64, u32)],
    ) -> Result<()> {
        self.add_encoded_float_field_with_flags(name, entries, ColumnFlags::default())
    }

    /// Writes a pre-encoded `Float` field table with explicit [`ColumnFlags`].
    pub fn add_encoded_float_field_with_flags(
        &mut self,
        name: impl Into<String>,
        entries: &[(u64, u32)],
        flags: ColumnFlags<'_>,
    ) -> Result<()> {
        let (name, entry_count, tables_off) = self.prepare_field(name.into(), entries.len())?;
        for pair in entries.windows(2) {
            if pair[0] > pair[1] {
                return Err(Error::InvalidFormat(format!(
                    "float field '{name}' entries are not sorted"
                )));
            }
        }
        let doc_count = self.doc_count() as usize;
        let (presence_bits, _) = plan_presence_flags(&name, flags, doc_count, entries.len())?;
        let rank_flag = choose_rank_flag(doc_count, entries.len(), flags.is_multivalue);
        let abs_start = self.buf.len();
        self.buf.reserve(entries.len() * 12 + 8);
        for &(enc, _) in entries {
            self.buf.extend_from_slice(&enc.to_le_bytes());
        }
        for &(_, doc_id) in entries {
            self.buf.extend_from_slice(&doc_id.to_le_bytes());
        }
        pad_to_8(&mut self.buf);
        self.append_rank_array_from_doc_ids(entries.iter().map(|&(_, id)| id), rank_flag);
        self.append_presence_tail(presence_bits, flags, entries.iter().map(|&(_, id)| id));

        self.fields.push(PendingFieldMeta {
            name,
            field_type: FieldType::Float,
            encoding: ENCODING_DEFAULT | rank_flag | presence_bits,
            table_off: (abs_start - tables_off) as u64,
            table_len: (self.buf.len() - abs_start) as u64,
            entry_count,
        });
        Ok(())
    }

    /// Writes a pre-sorted lossless mixed numeric (`Int(i64) + Float(f64)`) field table.
    pub fn add_mixed_number_field(
        &mut self,
        name: impl Into<String>,
        entries: &[(NumberKey, u32)],
    ) -> Result<()> {
        self.add_mixed_number_field_with_flags(name, entries, ColumnFlags::default())
    }

    /// Writes a pre-sorted lossless mixed numeric field table with explicit [`ColumnFlags`].
    pub fn add_mixed_number_field_with_flags(
        &mut self,
        name: impl Into<String>,
        entries: &[(NumberKey, u32)],
        flags: ColumnFlags<'_>,
    ) -> Result<()> {
        let (name, entry_count, tables_off) = self.prepare_field(name.into(), entries.len())?;
        for pair in entries.windows(2) {
            if pair[0]
                .0
                .cmp_total(&pair[1].0)
                .then_with(|| pair[0].1.cmp(&pair[1].1))
                == Ordering::Greater
            {
                return Err(Error::InvalidFormat(format!(
                    "mixed number field '{name}' entries are not sorted"
                )));
            }
        }
        let doc_count = self.doc_count() as usize;
        let (presence_bits, _) = plan_presence_flags(&name, flags, doc_count, entries.len())?;
        let rank_flag = choose_rank_flag(doc_count, entries.len(), flags.is_multivalue);
        let abs_start = self.buf.len();
        self.buf.reserve(entries.len() * 13 + 24);
        for &(k, _) in entries {
            self.buf.push(match k {
                NumberKey::Int(_) => 0,
                NumberKey::Float(_) => 1,
            });
        }
        pad_to_8(&mut self.buf);
        for &(k, _) in entries {
            match k {
                NumberKey::Int(i) => self.buf.extend_from_slice(&i.to_le_bytes()),
                NumberKey::Float(f) => self.buf.extend_from_slice(&encode_f64(f).to_le_bytes()),
            }
        }
        for &(_, doc_id) in entries {
            self.buf.extend_from_slice(&doc_id.to_le_bytes());
        }
        pad_to_8(&mut self.buf);
        self.append_rank_array_from_doc_ids(entries.iter().map(|&(_, id)| id), rank_flag);
        self.append_presence_tail(presence_bits, flags, entries.iter().map(|&(_, id)| id));

        self.fields.push(PendingFieldMeta {
            name,
            field_type: FieldType::Float,
            encoding: ENCODING_MIXED_NUMBER | rank_flag | presence_bits,
            table_off: (abs_start - tables_off) as u64,
            table_len: (self.buf.len() - abs_start) as u64,
            entry_count,
        });
        Ok(())
    }

    /// Writes a pre-sorted scalar `Bool` field table with inferred presence.
    pub fn add_bool_field(
        &mut self,
        name: impl Into<String>,
        entries: &[(bool, u32)],
    ) -> Result<()> {
        self.add_bool_field_with_flags(name, entries, ColumnFlags::default())
    }

    /// Writes a pre-sorted `Bool` field table with explicit [`ColumnFlags`].
    pub fn add_bool_field_with_flags(
        &mut self,
        name: impl Into<String>,
        entries: &[(bool, u32)],
        flags: ColumnFlags<'_>,
    ) -> Result<()> {
        let (name, entry_count, tables_off) = self.prepare_field(name.into(), entries.len())?;
        for pair in entries.windows(2) {
            if pair[0] > pair[1] {
                return Err(Error::InvalidFormat(format!(
                    "bool field '{name}' entries are not sorted"
                )));
            }
        }
        let doc_count = self.doc_count() as usize;
        let (presence_bits, _) = plan_presence_flags(&name, flags, doc_count, entries.len())?;
        let rank_flag = choose_rank_flag(doc_count, entries.len(), flags.is_multivalue);
        let abs_start = self.buf.len();
        self.buf.reserve(entries.len() * 5 + 16);
        for &(k, _) in entries {
            self.buf.push(u8::from(k));
        }
        pad_to_8(&mut self.buf);
        for &(_, doc_id) in entries {
            self.buf.extend_from_slice(&doc_id.to_le_bytes());
        }
        pad_to_8(&mut self.buf);
        self.append_rank_array_from_doc_ids(entries.iter().map(|&(_, id)| id), rank_flag);
        self.append_presence_tail(presence_bits, flags, entries.iter().map(|&(_, id)| id));

        self.fields.push(PendingFieldMeta {
            name,
            field_type: FieldType::Bool,
            encoding: ENCODING_DEFAULT | rank_flag | presence_bits,
            table_off: (abs_start - tables_off) as u64,
            table_len: (self.buf.len() - abs_start) as u64,
            entry_count,
        });
        Ok(())
    }

    /// Writes a pre-sorted scalar `String` field table with inferred presence.
    pub fn add_string_field<S: AsRef<str>>(
        &mut self,
        name: impl Into<String>,
        entries: &[(S, u32)],
    ) -> Result<()> {
        self.add_string_field_with_flags(name, entries, ColumnFlags::default())
    }

    /// Writes a pre-sorted `String` field table with explicit [`ColumnFlags`].
    pub fn add_string_field_with_flags<S: AsRef<str>>(
        &mut self,
        name: impl Into<String>,
        entries: &[(S, u32)],
        flags: ColumnFlags<'_>,
    ) -> Result<()> {
        self.write_string_table(
            name.into(),
            entries.len(),
            entries.iter().map(|(s, id)| (s.as_ref(), *id)),
            flags,
        )
    }

    /// Writes a pre-sorted `String` field table from `(prefix8, str, doc_id)` tuples.
    pub fn add_prefixed_string_field<S: AsRef<str>>(
        &mut self,
        name: impl Into<String>,
        entries: &[(u64, S, u32)],
    ) -> Result<()> {
        self.write_string_table(
            name.into(),
            entries.len(),
            entries.iter().map(|(_, s, id)| (s.as_ref(), *id)),
            ColumnFlags::default(),
        )
    }

    fn write_string_table<'s, I>(
        &mut self,
        name: String,
        entry_len: usize,
        entries: I,
        flags: ColumnFlags<'_>,
    ) -> Result<()>
    where
        I: Iterator<Item = (&'s str, u32)> + Clone,
    {
        let (name, entry_count, tables_off) = self.prepare_field(name, entry_len)?;
        let mut total_blob_bytes: u64 = 0;
        let mut max_str_len: usize = 0;
        let mut prev: Option<(&str, u32)> = None;
        for (s, doc_id) in entries.clone() {
            if let Some((ps, pid)) = prev
                && (ps.as_bytes(), pid) > (s.as_bytes(), doc_id)
            {
                return Err(Error::InvalidFormat(format!(
                    "string field '{name}' entries are not sorted"
                )));
            }
            prev = Some((s, doc_id));
            max_str_len = max_str_len.max(s.len());
            total_blob_bytes = total_blob_bytes.checked_add(s.len() as u64).ok_or_else(|| {
                Error::CapacityExceeded(format!("string field '{name}' blob overflow"))
            })?;
            if total_blob_bytes > u32::MAX as u64 {
                return Err(Error::CapacityExceeded(format!(
                    "string field '{name}' blob exceeds u32::MAX bytes"
                )));
            }
        }
        let doc_count = self.doc_count() as usize;
        let (presence_bits, _) = plan_presence_flags(&name, flags, doc_count, entry_len)?;
        let rank_flag = choose_rank_flag(doc_count, entry_len, flags.is_multivalue);

        let abs_start = self.buf.len();
        let key_enc = if entry_len > 0 && max_str_len <= 8 {
            self.buf.reserve(entry_len * 13 + 24);
            for (s, _) in entries.clone() {
                let mut slot = [0u8; 8];
                slot[..s.len()].copy_from_slice(s.as_bytes());
                self.buf.extend_from_slice(&slot);
            }
            for (s, _) in entries.clone() {
                self.buf.push(s.len() as u8);
            }
            pad_to_8(&mut self.buf);
            for (_, doc_id) in entries.clone() {
                self.buf.extend_from_slice(&doc_id.to_le_bytes());
            }
            pad_to_8(&mut self.buf);
            ENCODING_STRING_INLINE_SHORT
        } else {
            self.buf.reserve(entry_len * 16 + total_blob_bytes as usize + 32);
            for (s, _) in entries.clone() {
                self.buf
                    .extend_from_slice(&prefix8(s.as_bytes()).to_le_bytes());
            }
            let mut cursor: u32 = 0;
            self.buf.extend_from_slice(&cursor.to_le_bytes());
            for (s, _) in entries.clone() {
                cursor += s.len() as u32;
                self.buf.extend_from_slice(&cursor.to_le_bytes());
            }
            pad_to_8(&mut self.buf);
            for (_, doc_id) in entries.clone() {
                self.buf.extend_from_slice(&doc_id.to_le_bytes());
            }
            pad_to_8(&mut self.buf);
            for (s, _) in entries.clone() {
                self.buf.extend_from_slice(s.as_bytes());
            }
            pad_to_8(&mut self.buf);
            ENCODING_DEFAULT
        };
        self.append_rank_array_from_doc_ids(entries.clone().map(|(_, id)| id), rank_flag);
        self.append_presence_tail(presence_bits, flags, entries.map(|(_, id)| id));

        self.fields.push(PendingFieldMeta {
            name,
            field_type: FieldType::String,
            encoding: key_enc | rank_flag | presence_bits,
            table_off: (abs_start - tables_off) as u64,
            table_len: (self.buf.len() - abs_start) as u64,
            entry_count,
        });
        Ok(())
    }

    /// Appends a pre-sorted multi-column [`CompositeColumn`] table to this `JIDX0005` SSTable.
    pub fn add_composite_index(&mut self, col: &CompositeColumn<'_>) -> Result<()> {
        let layout = col.measure_layout()?;
        if !self.composite_names.insert(col.name.to_owned()) {
            return Err(Error::InvalidSchema(format!(
                "duplicate composite index name '{}'",
                col.name
            )));
        }
        let tables_off = self.seal_docs();
        pad_to_8(&mut self.buf);
        let abs_start = self.buf.len();
        self.buf.resize(abs_start + layout.total_len, 0);
        col.write_into(&layout, &mut self.buf[abs_start..abs_start + layout.total_len])?;
        self.composites.push(PendingCompositeMeta {
            name: col.name.to_owned(),
            num_cols: col.fields.len() as u16,
            num_rows: col.doc_ids.len() as u32,
            table_off: (abs_start - tables_off) as u64,
            table_len: layout.total_len as u64,
        });
        Ok(())
    }

    /// Appends an opaque full-text inverted index binary blob for `field` to this `JIDX0005` SSTable.
    pub fn add_fulltext_blob(&mut self, field: impl Into<String>, blob: &[u8]) -> Result<()> {
        let field = field.into();
        if field.is_empty() || field.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema(format!(
                "full-text field name '{field}' has invalid length"
            )));
        }
        if !self.fulltext_names.insert(field.clone()) {
            return Err(Error::InvalidSchema(format!(
                "duplicate full-text field name '{field}'"
            )));
        }
        let tables_off = self.seal_docs();
        pad_to_8(&mut self.buf);
        let abs_start = self.buf.len();
        self.buf.extend_from_slice(blob);
        pad_to_8(&mut self.buf);
        self.fulltexts.push(PendingFullTextMeta {
            field,
            blob_off: (abs_start - tables_off) as u64,
            blob_len: blob.len() as u64,
        });
        Ok(())
    }

    /// Finalizes the SSTable, writing the field directory, optional extensions
    /// directory, and trailing 64-byte checksummed `JIDX0005` footer.
    pub fn finish(mut self) -> Vec<u8> {
        let tables_off = self.seal_docs();
        pad_to_8(&mut self.buf);

        let field_dir_off = (self.buf.len() - tables_off) as u64;
        for f in &self.fields {
            let name_bytes = f.name.as_bytes();
            let name_len = name_bytes.len() as u16;
            self.buf.push(f.field_type.as_u8());
            self.buf.push(f.encoding);
            self.buf.extend_from_slice(&name_len.to_le_bytes());
            self.buf.extend_from_slice(&f.entry_count.to_le_bytes());
            self.buf.extend_from_slice(&f.table_off.to_le_bytes());
            self.buf.extend_from_slice(&f.table_len.to_le_bytes());
            self.buf.extend_from_slice(name_bytes);
            pad_to_8(&mut self.buf);
        }

        let has_extensions = !self.composites.is_empty() || !self.fulltexts.is_empty();
        if has_extensions {
            let ext_dir_off = (self.buf.len() - tables_off) as u64;
            self.buf
                .extend_from_slice(&(self.composites.len() as u32).to_le_bytes());
            self.buf
                .extend_from_slice(&(self.fulltexts.len() as u32).to_le_bytes());
            for c in &self.composites {
                let nb = c.name.as_bytes();
                self.buf.extend_from_slice(&(nb.len() as u16).to_le_bytes());
                self.buf.extend_from_slice(&c.num_cols.to_le_bytes());
                self.buf.extend_from_slice(&c.num_rows.to_le_bytes());
                self.buf.extend_from_slice(&c.table_off.to_le_bytes());
                self.buf.extend_from_slice(&c.table_len.to_le_bytes());
                self.buf.extend_from_slice(nb);
                pad_to_8(&mut self.buf);
            }
            for f in &self.fulltexts {
                let nb = f.field.as_bytes();
                self.buf.extend_from_slice(&(nb.len() as u16).to_le_bytes());
                self.buf.extend_from_slice(&[0u8; 6]);
                self.buf.extend_from_slice(&f.blob_off.to_le_bytes());
                self.buf.extend_from_slice(&f.blob_len.to_le_bytes());
                self.buf.extend_from_slice(nb);
                pad_to_8(&mut self.buf);
            }
            self.buf.extend_from_slice(&ext_dir_off.to_le_bytes());
        }

        let tables_len = (self.buf.len() - tables_off) as u64;
        let mode = if self.raw_docs_len <= u32::MAX as u64 {
            DocSpansMode::ContiguousU32
        } else {
            DocSpansMode::ContiguousU64
        };
        let footer_prefix = encode_footer_prefix(
            self.doc_count(),
            self.fields.len() as u32,
            mode,
            has_extensions,
            self.raw_docs_len,
            tables_off as u64,
            tables_len,
            field_dir_off,
        );
        self.buf.reserve(FOOTER_SIZE);
        self.buf.extend_from_slice(&footer_prefix);
        let checksum = checksum64(&self.buf);
        self.buf.extend_from_slice(&checksum.to_le_bytes());
        self.buf
    }
}

// ============================================================================
// Zero-Relocation Streaming Unified Saver
// ============================================================================

/// Streams `(raw_docs, tables)` directly into `w` as a single 8-byte aligned
/// unified `JIDX0005` SSTable file with a trailing 64-byte checksummed footer.
pub fn stream_unified_parts(raw_docs: &str, tables: &[u8], w: &mut impl Write) -> Result<()> {
    if tables.len() < FOOTER_SIZE {
        return Err(Error::InvalidFormat(
            "tables buffer too short for 64-byte footer".to_string(),
        ));
    }
    let tables_len = tables.len() - FOOTER_SIZE;
    let footer = &tables[tables_len..];
    if &footer[0..8] != MAGIC {
        return Err(Error::InvalidFormat("invalid SSTable footer magic".to_string()));
    }
    let stored_raw_len = read_u64_le(footer, 24);
    if stored_raw_len != raw_docs.len() as u64 {
        return Err(Error::InvalidFormat(format!(
            "raw_docs length mismatch: footer expects {stored_raw_len}, got {}",
            raw_docs.len()
        )));
    }
    let stored_tables_len = read_u64_le(footer, 40);
    if stored_tables_len != tables_len as u64 {
        return Err(Error::InvalidFormat(format!(
            "tables_len mismatch: footer expects {stored_tables_len}, got {tables_len}"
        )));
    }

    let raw_bytes = raw_docs.as_bytes();
    let pad = (8 - (raw_bytes.len() & 7)) & 7;
    let tables_off = (raw_bytes.len() as u64)
        .checked_add(pad as u64)
        .ok_or_else(|| Error::CapacityExceeded("tables_off overflow".to_string()))?;
    let zeros = [0u8; 8];
    let tables_body = &tables[..tables_len];

    let mut footer_prefix = [0u8; 56];
    footer_prefix.copy_from_slice(&footer[0..56]);
    footer_prefix[32..40].copy_from_slice(&tables_off.to_le_bytes());

    let mut hasher = Checksum64::new();
    hasher.update(raw_bytes);
    w.write_all(raw_bytes)?;

    if pad > 0 {
        hasher.update(&zeros[..pad]);
        w.write_all(&zeros[..pad])?;
    }

    hasher.update(tables_body);
    w.write_all(tables_body)?;

    hasher.update(&footer_prefix);
    w.write_all(&footer_prefix)?;

    let checksum = hasher.finish();
    w.write_all(&checksum.to_le_bytes())?;
    Ok(())
}

/// Streams any [`SstableView`] directly into `w` as a unified `JIDX0005` file.
pub fn stream_unified_sstable(view: &SstableView<'_>, w: &mut impl Write) -> Result<()> {
    stream_unified_parts(view.raw_docs, view.tables, w)
}
