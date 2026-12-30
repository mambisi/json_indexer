//! Live lock-free-readable [`MemTable`] supporting strict RFC 8259 ingest,
//! atomic batch insertion, 3-state presence, multi-valued array indexing, and
//! $O(N)$ `JIDX0004` level-0 SSTable flushes.

use std::sync::Mutex;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};

use crate::error::{Error, Result};
use crate::extract::{
    ExtractedValue, PathTrie, extract_fields, validate_field_path, validate_json_object,
};
use crate::format::{
    ColumnFlags, FieldType, SstableWriter, bitmap_byte_len, encode_f64, set_bitmap_bit,
};
use crate::fulltext::LiveFullText;
use crate::num::NumberKey;
use crate::query::{Op, QueryValue};

use super::composite::{CompositeIndexSpec, CompositeKey, CompositeKeyVal, CompositeMemIndex};
use super::skiplist::{SKIPLIST_MAX_NODES, SkipListIter};
use super::store::{
    FieldColumn, KIND_BOOL, KIND_FLOAT, KIND_INT, KIND_STRING, MemTableFieldSpec,
    PagedAtomicBitmap, PagedDocStore,
};

/// Live, lock-free-readable, arena-backed SkipList **MemTable** for JSON documents.
///
/// Supports concurrent inserts from multiple writer threads (serialized via an
/// internal write mutex), lock-free atomic deletes via an **MVCC tombstone**
/// bitmap, explicit 3-state presence (`EXISTS` / `IS_NULL` / `IS_MISSING`),
/// deduplicated multi-valued array indexing, multi-column composite SkipLists,
/// live full-text inverted indexes, **unlimited lock-free concurrent readers**,
/// and **$O(N)$ level-0 `JIDX0005` SSTable flushing** without re-sorting.
#[derive(Debug)]
pub struct MemTable {
    trie: PathTrie,
    pub(super) columns: Vec<FieldColumn>,
    composites: Vec<CompositeMemIndex>,
    fulltexts: Vec<(String, usize, LiveFullText)>,
    docs: PagedDocStore,
    pub(super) tombstones: PagedAtomicBitmap,
    doc_count: AtomicU32,
    deleted_count: AtomicU32,
    approx_bytes: AtomicUsize,
    write_lock: Mutex<u32>,
}

impl MemTable {
    /// Creates a new empty [`MemTable`] indexing the specified field paths.
    ///
    /// # Errors
    /// Returns [`Error::InvalidSchema`] if any field path is empty, contains empty
    /// dot segments, or is duplicated.
    pub fn new(specs: Vec<MemTableFieldSpec>) -> Result<Self> {
        Self::with_extras(specs, Vec::new(), Vec::new())
    }

    /// Creates a new empty [`MemTable`] with optional multi-column composite
    /// indexes and live full-text inverted indexes.
    ///
    /// # Errors
    /// Returns [`Error::InvalidSchema`] if any field path, composite index name,
    /// or full-text field path is invalid or duplicated.
    pub fn with_extras(
        specs: Vec<MemTableFieldSpec>,
        composite_specs: Vec<CompositeIndexSpec>,
        fulltext_fields: Vec<String>,
    ) -> Result<Self> {
        let mut trie_paths: Vec<String> = Vec::with_capacity(specs.len());
        for spec in &specs {
            validate_field_path(&spec.path)?;
            if trie_paths.iter().any(|p| p == &spec.path) {
                return Err(Error::InvalidSchema(format!(
                    "duplicate indexed field '{}'",
                    spec.path
                )));
            }
            trie_paths.push(spec.path.clone());
        }

        let mut composites = Vec::with_capacity(composite_specs.len());
        for cspec in composite_specs {
            if cspec.name.is_empty() {
                return Err(Error::InvalidSchema(
                    "composite index name cannot be empty".to_string(),
                ));
            }
            if cspec.fields.is_empty() {
                return Err(Error::InvalidSchema(format!(
                    "composite index '{}' must specify at least one field",
                    cspec.name
                )));
            }
            if composites.iter().any(|c: &CompositeMemIndex| c.name == cspec.name) {
                return Err(Error::InvalidSchema(format!(
                    "duplicate composite index '{}'",
                    cspec.name
                )));
            }
            let mut col_indices = Vec::with_capacity(cspec.fields.len());
            for field in &cspec.fields {
                validate_field_path(field)?;
                let idx = if let Some(pos) = trie_paths.iter().position(|p| p == field) {
                    pos
                } else {
                    let pos = trie_paths.len();
                    trie_paths.push(field.clone());
                    pos
                };
                col_indices.push(idx);
            }
            composites.push(CompositeMemIndex::new(cspec.name, cspec.fields, col_indices));
        }

        let mut fulltexts: Vec<(String, usize, LiveFullText)> =
            Vec::with_capacity(fulltext_fields.len());
        for ft_field in fulltext_fields {
            validate_field_path(&ft_field)?;
            if fulltexts.iter().any(|(f, _, _)| f == &ft_field) {
                return Err(Error::InvalidSchema(format!(
                    "duplicate full-text field '{ft_field}'"
                )));
            }
            let idx = if let Some(pos) = trie_paths.iter().position(|p| p == &ft_field) {
                pos
            } else {
                let pos = trie_paths.len();
                trie_paths.push(ft_field.clone());
                pos
            };
            fulltexts.push((ft_field, idx, LiveFullText::new()));
        }

        let trie = PathTrie::try_new(&trie_paths)?;
        let columns = specs.into_iter().map(FieldColumn::new).collect();

        Ok(Self {
            trie,
            columns,
            composites,
            fulltexts,
            docs: PagedDocStore::new(),
            tombstones: PagedAtomicBitmap::new(),
            doc_count: AtomicU32::new(0),
            deleted_count: AtomicU32::new(0),
            approx_bytes: AtomicUsize::new(0),
            write_lock: Mutex::new(0),
        })
    }

    /// Convenience constructor registering all `paths` with automatic type inference
    /// (including lock-free `Int -> Float` promotion).
    #[cfg(test)]
    pub fn from_field_names<I, S>(paths: I) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let specs = paths.into_iter().map(MemTableFieldSpec::auto).collect();
        Self::new(specs)
    }

    // ------------------------------------------------------------------------
    // Stats, Schema & Document Access (Lock-Free)
    // ------------------------------------------------------------------------

    /// Returns the total number of local document IDs allocated (including tombstones).
    #[inline]
    pub fn doc_count(&self) -> u32 {
        self.doc_count.load(Ordering::Acquire)
    }

    /// Returns the number of tombstoned (deleted) documents.
    #[inline]
    pub fn deleted_count(&self) -> u32 {
        self.deleted_count.load(Ordering::Acquire)
    }

    /// Returns the approximate number of currently live (non-tombstoned) documents.
    #[inline]
    pub fn live_doc_count(&self) -> u32 {
        self.doc_count().saturating_sub(self.deleted_count())
    }

    /// Returns the approximate memory footprint in bytes (for flush thresholds).
    #[inline]
    pub fn approx_bytes(&self) -> usize {
        self.approx_bytes.load(Ordering::Relaxed)
    }

    /// Resolves a field name to its internal column index, if registered.
    #[inline]
    pub fn field_index(&self, field: &str) -> Option<usize> {
        self.columns.iter().position(|c| c.path == field)
    }

    /// Returns the current active/inferred [`FieldType`] of `field`, or `None`
    /// if unregistered or untyped so far.
    #[inline]
    pub fn field_type(&self, field: &str) -> Option<FieldType> {
        let idx = self.field_index(field)?;
        self.columns[idx].current_type()
    }

    /// Returns `true` if `field` has observed any multi-valued JSON array document.
    #[inline]
    pub fn field_is_multivalue(&self, field: &str) -> bool {
        self.field_index(field)
            .is_some_and(|idx| self.columns[idx].is_multivalue())
    }

    /// Lock-free read of the raw JSON bytes for `local_id`, returning `None` if
    /// missing or tombstoned.
    #[cfg(test)]
    #[inline]
    pub fn doc_raw(&self, local_id: u32) -> Option<&[u8]> {
        if self.tombstones.is_set(local_id) {
            return None;
        }
        self.docs.get(local_id)
    }

    /// Lock-free read of the raw JSON bytes for `local_id`, even if tombstoned
    /// (for MVCC snapshots taken prior to a concurrent delete).
    #[inline]
    pub fn doc_raw_including_deleted(&self, local_id: u32) -> Option<&[u8]> {
        self.docs.get(local_id)
    }

    /// Lock-free read of the pre-validated UTF-8 JSON string for `local_id`, even
    /// if tombstoned, with zero UTF-8 re-validation overhead.
    #[inline]
    pub fn doc_str_including_deleted(&self, local_id: u32) -> Option<&str> {
        self.docs.get_str(local_id)
    }

    /// Extracts the current value of `field` for `local_id` directly from its
    /// stored raw JSON bytes (fast-pathing `Null` and `Missing` via 3-state bitmaps).
    ///
    /// Works even if `local_id` is tombstoned so MVCC snapshots can resolve
    /// values consistently for cursors and aggregations.
    #[cfg(test)]
    pub fn value_for_doc(&self, field: &str, local_id: u32) -> Option<ExtractedValue<'_>> {
        let idx = self.field_index(field)?;
        let col = &self.columns[idx];
        if col.null_bitmap.is_set(local_id) {
            return Some(ExtractedValue::Null);
        }
        if !col.present_bitmap.is_set(local_id) {
            return None;
        }
        let raw = self.docs.get(local_id)?;
        let mut slots = vec![None; self.trie.field_count()];
        extract_fields(raw, &self.trie, &mut slots).ok()?;
        slots[idx].take()
    }

    /// Returns the registered composite index names on this `MemTable`.
    #[allow(dead_code)]
    pub fn composite_index_names(&self) -> Vec<&str> {
        self.composites.iter().map(|c| c.name.as_str()).collect()
    }

    /// Lock-free composite prefix equality query (`c0 == v0 AND ...`).
    #[allow(dead_code)]
    pub fn composite_prefix_eq(&self, name: &str, prefix: &[QueryValue<'_>]) -> Vec<u32> {
        let Some(comp) = self.composites.iter().find(|c| c.name == name) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        comp.for_each_prefix_eq(prefix, &self.tombstones, |id| out.push(id));
        out
    }

    /// Lock-free composite fused `EQ prefix + range` query on column `eq_prefix.len()`.
    #[allow(dead_code)]
    pub fn composite_prefix_eq_and_range(
        &self,
        name: &str,
        eq_prefix: &[QueryValue<'_>],
        op: Op,
        bound: QueryValue<'_>,
    ) -> Vec<u32> {
        let Some(comp) = self.composites.iter().find(|c| c.name == name) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        comp.for_each_prefix_eq_and_range(eq_prefix, op, &bound, &self.tombstones, |id| {
            out.push(id);
        });
        out
    }

    /// Lock-free composite fused `EQ prefix + inclusive BETWEEN` query.
    #[allow(dead_code)]
    pub fn composite_prefix_eq_and_between(
        &self,
        name: &str,
        eq_prefix: &[QueryValue<'_>],
        low: QueryValue<'_>,
        high: QueryValue<'_>,
    ) -> Vec<u32> {
        let Some(comp) = self.composites.iter().find(|c| c.name == name) else {
            return Vec::new();
        };
        let mut out = Vec::new();
        comp.for_each_prefix_eq_and_between(eq_prefix, &low, &high, &self.tombstones, |id| {
            out.push(id);
        });
        out
    }

    /// Lock-free sorted iterator over `(CompositeKey, local_id)` entries for `name`.
    #[allow(dead_code)]
    pub fn iter_composite_entries(&self, name: &str) -> Option<SkipListIter<'_, CompositeKey>> {
        self.composites
            .iter()
            .find(|c| c.name == name)
            .map(|c| c.list.iter())
    }

    /// Returns a reference to the live full-text inverted index for `field`, if configured.
    #[allow(dead_code)]
    pub fn fulltext(&self, field: &str) -> Option<&LiveFullText> {
        self.fulltexts
            .iter()
            .find(|(f, _, _)| f == field)
            .map(|(_, _, ft)| ft)
    }

    /// Returns the registered full-text field names on this `MemTable`.
    #[allow(dead_code)]
    pub fn fulltext_fields(&self) -> Vec<&str> {
        self.fulltexts.iter().map(|(f, _, _)| f.as_str()).collect()
    }

    // ------------------------------------------------------------------------
    // Mutations (Strict RFC 8259, Atomic Single & Batch Insert, MVCC Delete)
    // ------------------------------------------------------------------------

    /// Validates that `doc_bytes` is valid UTF-8, strict RFC 8259 JSON, and
    /// schema-compatible with this `MemTable`'s current column types **without**
    /// mutating any document slot, SkipList, or inferred field type.
    ///
    /// Intended for `ConcurrentIndex::update_raw` to validate a replacement
    /// document before claiming the old document's tombstone slot.
    pub fn validate_insert_raw(&self, doc_bytes: &[u8]) -> Result<()> {
        let _ = std::str::from_utf8(doc_bytes)
            .map_err(|_| Error::InvalidJson("invalid UTF-8 in JSON input".to_string()))?;
        let trie_count = self.trie.field_count();
        if trie_count == 0 {
            return validate_json_object(doc_bytes);
        }
        let mut slots = vec![None; trie_count];
        extract_fields(doc_bytes, &self.trie, &mut slots)?;
        let preview_id = self.doc_count();
        for (col, slot) in self.columns.iter().zip(slots.iter()) {
            if let Some(val) = slot {
                let kind = col.kind.load(Ordering::Acquire);
                col.validate_and_advance_kind(kind, preview_id, val)?;
            }
        }
        Ok(())
    }

    fn index_extras_for_doc(
        &self,
        local_id: u32,
        slots: &[Option<ExtractedValue<'_>>],
    ) -> Result<usize> {
        let mut added = 0usize;
        for comp in &self.composites {
            let mut tuple = Vec::with_capacity(comp.col_indices.len());
            let mut all_scalar = true;
            for &ci in &comp.col_indices {
                let val = CompositeKeyVal::from_extracted(slots[ci].as_ref());
                if val.to_composite_val().is_none() {
                    all_scalar = false;
                    break;
                }
                tuple.push(val);
            }
            if all_scalar {
                let key = CompositeKey {
                    values: tuple.into_boxed_slice(),
                };
                if comp.list.insert(key, local_id)? {
                    added += 64 + comp.col_indices.len() * 24;
                }
            }
        }
        for (_, trie_slot, ft) in &self.fulltexts {
            if let Some(ExtractedValue::Str(s)) = &slots[*trie_slot] {
                ft.insert(local_id, s.as_ref());
                added += s.len();
            }
        }
        Ok(added)
    }

    /// Inserts a single raw JSON object byte slice, strictly validating UTF-8 and
    /// RFC 8259 (even with 0 indexed fields) before mutating any state.
    pub fn insert_raw(&self, doc_bytes: &[u8]) -> Result<u32> {
        let doc_str = std::str::from_utf8(doc_bytes)
            .map_err(|_| Error::InvalidJson("invalid UTF-8 in JSON input".to_string()))?;
        let trie_count = self.trie.field_count();
        let mut extracted: Vec<Option<ExtractedValue<'_>>> = if trie_count == 0 {
            validate_json_object(doc_bytes)?;
            Vec::new()
        } else {
            let mut slots = vec![None; trie_count];
            extract_fields(doc_bytes, &self.trie, &mut slots)?;
            slots
        };

        let mut next_doc_id = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let local_id = *next_doc_id;
        if (local_id as usize) >= SKIPLIST_MAX_NODES {
            return Err(Error::CapacityExceeded(format!(
                "MemTable capacity exceeded ({SKIPLIST_MAX_NODES} documents)"
            )));
        }

        for (col, slot) in self.columns.iter().zip(extracted.iter()) {
            if let Some(val) = slot {
                col.validate_value(local_id, val)?;
            }
        }

        self.docs.insert(local_id, doc_str);

        let mut added_bytes = doc_bytes.len();
        if !self.composites.is_empty() || !self.fulltexts.is_empty() {
            added_bytes += self.index_extras_for_doc(local_id, &extracted)?;
        }
        for (col, slot) in self.columns.iter().zip(extracted.drain(..)) {
            if let Some(val) = slot {
                added_bytes += col.insert_validated(local_id, val)?;
            }
        }

        *next_doc_id = local_id + 1;
        self.approx_bytes.fetch_add(added_bytes, Ordering::Relaxed);
        self.doc_count.store(local_id + 1, Ordering::Release);
        Ok(local_id)
    }

    /// Convenience wrapper around [`MemTable::insert_raw`] accepting a `&str`.
    #[cfg(test)]
    #[inline]
    pub fn insert_str(&self, json: &str) -> Result<u32> {
        self.insert_raw(json.as_bytes())
    }

    /// Atomically validates and inserts a batch of raw JSON objects.
    ///
    /// Pre-validates strict UTF-8 + RFC 8259 syntax, arena capacity, and full
    /// intra-batch schema evolution (including `Int -> Float` promotion and array
    /// element type compatibility) BEFORE mutating any slot. On any error, **zero**
    /// documents are committed and no field types change.
    pub fn insert_batch_raw_atomic(&self, docs: &[&[u8]]) -> Result<Vec<u32>> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }

        let trie_count = self.trie.field_count();
        let mut doc_strs = Vec::with_capacity(docs.len());
        let mut extracted_rows: Vec<Vec<Option<ExtractedValue<'_>>>> = if trie_count == 0 {
            for &doc_bytes in docs {
                let s = std::str::from_utf8(doc_bytes)
                    .map_err(|_| Error::InvalidJson("invalid UTF-8 in JSON input".to_string()))?;
                validate_json_object(doc_bytes)?;
                doc_strs.push(s);
            }
            Vec::new()
        } else {
            let mut rows = Vec::with_capacity(docs.len());
            for &doc_bytes in docs {
                let s = std::str::from_utf8(doc_bytes)
                    .map_err(|_| Error::InvalidJson("invalid UTF-8 in JSON input".to_string()))?;
                let mut slots = vec![None; trie_count];
                extract_fields(doc_bytes, &self.trie, &mut slots)?;
                doc_strs.push(s);
                rows.push(slots);
            }
            rows
        };

        let mut next_doc_id = self.write_lock.lock().unwrap_or_else(|e| e.into_inner());
        let base_id = *next_doc_id;
        let end_id = (base_id as usize)
            .checked_add(docs.len())
            .filter(|&end| end <= SKIPLIST_MAX_NODES)
            .ok_or_else(|| {
                Error::CapacityExceeded(format!(
                    "MemTable capacity exceeded ({SKIPLIST_MAX_NODES} documents)"
                ))
            })?;

        if !self.columns.is_empty() {
            let mut sim_kinds: Vec<u8> = self
                .columns
                .iter()
                .map(|c| c.kind.load(Ordering::Relaxed))
                .collect();
            for (offset, row) in extracted_rows.iter().enumerate() {
                let doc_id = base_id + offset as u32;
                for ((col, sim_kind), slot) in self
                    .columns
                    .iter()
                    .zip(sim_kinds.iter_mut())
                    .zip(row.iter())
                {
                    if let Some(val) = slot {
                        *sim_kind = col.validate_and_advance_kind(*sim_kind, doc_id, val)?;
                    }
                }
            }
        }

        let mut ids = Vec::with_capacity(docs.len());
        let mut total_added_bytes = 0usize;
        if trie_count == 0 {
            for (offset, &doc_str) in doc_strs.iter().enumerate() {
                let local_id = base_id + offset as u32;
                self.docs.insert(local_id, doc_str);
                total_added_bytes += doc_str.len();
                ids.push(local_id);
            }
        } else {
            let has_extras = !self.composites.is_empty() || !self.fulltexts.is_empty();
            for (offset, (&doc_str, mut row)) in
                doc_strs.iter().zip(extracted_rows.drain(..)).enumerate()
            {
                let local_id = base_id + offset as u32;
                self.docs.insert(local_id, doc_str);
                total_added_bytes += doc_str.len();
                if has_extras {
                    total_added_bytes += self.index_extras_for_doc(local_id, &row)?;
                }
                for (col, slot) in self.columns.iter().zip(row.drain(..)) {
                    if let Some(val) = slot {
                        total_added_bytes += col.insert_validated(local_id, val)?;
                    }
                }
                ids.push(local_id);
            }
        }

        *next_doc_id = end_id as u32;
        self.approx_bytes
            .fetch_add(total_added_bytes, Ordering::Relaxed);
        self.doc_count.store(end_id as u32, Ordering::Release);
        Ok(ids)
    }

    /// Lock-free **MVCC tombstone** deletion for `local_id`.
    #[cfg(test)]
    pub fn delete(&self, local_id: u32) -> bool {
        if local_id >= self.doc_count.load(Ordering::Acquire) {
            return false;
        }
        if self.tombstones.set(local_id) {
            self.deleted_count.fetch_add(1, Ordering::Release);
            true
        } else {
            false
        }
    }

    // ------------------------------------------------------------------------
    // Lock-Free 3-State Presence Queries (EXISTS / IS_NULL / IS_MISSING)
    // ------------------------------------------------------------------------

    /// Returns `true` if `local_id` has a present non-null value (or array, incl. `[]`) for `field`.
    #[cfg(test)]
    #[inline]
    pub fn doc_is_present(&self, field: &str, local_id: u32) -> bool {
        self.field_index(field)
            .is_some_and(|idx| self.columns[idx].present_bitmap.is_set(local_id))
    }

    /// Returns `true` if `local_id` has an explicit JSON `null` for `field`.
    #[cfg(test)]
    #[inline]
    pub fn doc_is_null(&self, field: &str, local_id: u32) -> bool {
        self.field_index(field)
            .is_some_and(|idx| self.columns[idx].null_bitmap.is_set(local_id))
    }

    /// Returns `true` if `local_id` is allocated and omits `field` (neither present nor `null`).
    #[cfg(test)]
    #[inline]
    pub fn doc_is_missing(&self, field: &str, local_id: u32) -> bool {
        if local_id >= self.doc_count() {
            return false;
        }
        let Some(idx) = self.field_index(field) else {
            return true;
        };
        let col = &self.columns[idx];
        !col.present_bitmap.is_set(local_id) && !col.null_bitmap.is_set(local_id)
    }

    /// Lock-free visitor invoking `f(local_id)` for every live doc with a present non-null value.
    pub fn for_each_present(&self, field: &str, mut f: impl FnMut(u32)) {
        let Some(idx) = self.field_index(field) else {
            return;
        };
        let col = &self.columns[idx];
        if !col.present_bitmap.has_any() {
            return;
        }
        let n = self.doc_count();
        for id in 0..n {
            if !self.tombstones.is_set(id) && col.present_bitmap.is_set(id) {
                f(id);
            }
        }
    }

    /// Lock-free visitor invoking `f(local_id)` for every live doc with explicit JSON `null`.
    pub fn for_each_null(&self, field: &str, mut f: impl FnMut(u32)) {
        let Some(idx) = self.field_index(field) else {
            return;
        };
        let col = &self.columns[idx];
        if !col.null_bitmap.has_any() {
            return;
        }
        let n = self.doc_count();
        for id in 0..n {
            if !self.tombstones.is_set(id) && col.null_bitmap.is_set(id) {
                f(id);
            }
        }
    }

    /// Lock-free visitor invoking `f(local_id)` for every live doc missing `field`.
    pub fn for_each_missing(&self, field: &str, mut f: impl FnMut(u32)) {
        let n = self.doc_count();
        let Some(idx) = self.field_index(field) else {
            for id in 0..n {
                if !self.tombstones.is_set(id) {
                    f(id);
                }
            }
            return;
        };
        let col = &self.columns[idx];
        for id in 0..n {
            if !self.tombstones.is_set(id)
                && !col.present_bitmap.is_set(id)
                && !col.null_bitmap.is_set(id)
            {
                f(id);
            }
        }
    }

    /// Returns all live `local_id`s where `field` is present and non-null (`EXISTS`).
    pub fn exists(&self, field: &str) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_present(field, |id| out.push(id));
        out
    }

    /// Returns all live `local_id`s where `field` is explicitly JSON `null` (`IS_NULL`).
    #[cfg(test)]
    pub fn is_null(&self, field: &str) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_null(field, |id| out.push(id));
        out
    }

    /// Returns all live `local_id`s where `field` is absent (`IS_MISSING`).
    #[cfg(test)]
    pub fn is_missing(&self, field: &str) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_missing(field, |id| out.push(id));
        out
    }

    // ------------------------------------------------------------------------
    // O(N) Level-0 JIDX0004 SSTable Flush
    // ------------------------------------------------------------------------

    /// Flushes this `MemTable` into an immutable `JIDX0004` flat SSTable in $O(N)$
    /// time without re-sorting, preserving `is_multivalue`, `null_bitmap`, and
    /// `present_bitmap` for every field.
    #[cfg(test)]
    pub fn flush_to_sstable(&self, field_names: &[String]) -> Result<Vec<u8>> {
        let (bytes, _) = self.flush_to_sstable_with_filter(field_names, |_| false)?;
        Ok(bytes)
    }

    /// Convenience wrapper flushing all registered fields in registration order.
    #[cfg(test)]
    pub fn flush_all_to_sstable(&self) -> Result<Vec<u8>> {
        let names: Vec<String> = self.columns.iter().map(|c| c.path.clone()).collect();
        self.flush_to_sstable(&names)
    }

    /// Flushes this `MemTable` in $O(N)$ time, also returning `surviving_local_ids`
    /// where `surviving_local_ids[new_sstable_doc_id] == old_local_id`.
    #[cfg(test)]
    pub fn flush_to_sstable_with_mapping(
        &self,
        field_names: &[String],
    ) -> Result<(Vec<u8>, Vec<u32>)> {
        self.flush_to_sstable_with_filter(field_names, |_| false)
    }

    /// Flushes this `MemTable` in $O(N)$ time while excluding internally tombstoned
    /// IDs and any `local_id` where `is_excluded(local_id)` returns `true`.
    ///
    /// Emits `JIDX0004` [`ColumnFlags`] (`is_multivalue`, `null_bitmap`,
    /// `present_bitmap`) so flushed SSTables preserve 3-state presence and array
    /// metadata faithfully.
    pub fn flush_to_sstable_with_filter(
        &self,
        field_names: &[String],
        is_excluded: impl Fn(u32) -> bool,
    ) -> Result<(Vec<u8>, Vec<u32>)> {
        let total_docs = self.doc_count.load(Ordering::Acquire);
        let mut writer = SstableWriter::with_capacity(self.approx_bytes().max(1024));

        let mut remap = vec![u32::MAX; total_docs as usize];
        let mut surviving_local_ids = Vec::with_capacity(self.live_doc_count() as usize);

        for local_id in 0..total_docs {
            if self.tombstones.is_set(local_id) || is_excluded(local_id) {
                continue;
            }
            let raw = self.docs.get(local_id).ok_or_else(|| {
                Error::InvalidFormat(format!(
                    "missing raw document bytes for local_id {local_id} during flush"
                ))
            })?;
            let new_id = writer.add_doc(raw)?;
            remap[local_id as usize] = new_id;
            surviving_local_ids.push(local_id);
        }

        let live_count = surviving_local_ids.len();
        let bm_len = bitmap_byte_len(live_count);

        for name in field_names {
            let idx = self
                .field_index(name)
                .ok_or_else(|| Error::UnknownField(name.clone()))?;
            let col = &self.columns[idx];
            let kind = col.kind.load(Ordering::Acquire);

            let mut null_bits = if col.null_bitmap.has_any() && live_count > 0 {
                vec![0u8; bm_len]
            } else {
                Vec::new()
            };
            let mut has_live_nulls = false;
            let mut present_bits = if live_count > 0 {
                vec![0u8; bm_len]
            } else {
                Vec::new()
            };

            for (new_id, &old_id) in surviving_local_ids.iter().enumerate() {
                let new_u32 = new_id as u32;
                if !null_bits.is_empty() && col.null_bitmap.is_set(old_id) {
                    set_bitmap_bit(&mut null_bits, new_u32);
                    has_live_nulls = true;
                }
                if col.present_bitmap.is_set(old_id) {
                    set_bitmap_bit(&mut present_bits, new_u32);
                }
            }

            let flags = ColumnFlags {
                is_multivalue: col.is_multivalue(),
                null_bitmap: if has_live_nulls {
                    Some(&null_bits)
                } else {
                    None
                },
                present_bitmap: if live_count > 0 {
                    Some(&present_bits)
                } else {
                    None
                },
            };

            match kind {
                KIND_INT => {
                    let list = col.int_list.get().expect("int_list initialized");
                    let mut entries = Vec::with_capacity(live_count.min(list.len()));
                    for (&key, old_id) in list.iter() {
                        if let Some(&new_id) = remap.get(old_id as usize)
                            && new_id != u32::MAX
                        {
                            entries.push((key, new_id));
                        }
                    }
                    writer.add_int_field_with_flags(name.as_str(), &entries, flags)?;
                }
                KIND_FLOAT => {
                    let list = col.float_list.get().expect("float_list initialized");
                    let mut live_nums: Vec<(NumberKey, u32)> =
                        Vec::with_capacity(live_count.min(list.len()));
                    let mut has_int = false;
                    let mut has_float = false;
                    for (&num_key, old_id) in list.iter() {
                        if let Some(&new_id) = remap.get(old_id as usize)
                            && new_id != u32::MAX
                        {
                            match num_key.0 {
                                NumberKey::Int(_) => has_int = true,
                                NumberKey::Float(_) => has_float = true,
                            }
                            live_nums.push((num_key.0, new_id));
                        }
                    }
                    if has_int && !has_float && col.explicit_type != Some(FieldType::Float) {
                        let int_entries: Vec<(i64, u32)> = live_nums
                            .iter()
                            .map(|&(k, id)| match k {
                                NumberKey::Int(i) => (i, id),
                                NumberKey::Float(_) => unreachable!("checked !has_float"),
                            })
                            .collect();
                        writer.add_int_field_with_flags(name.as_str(), &int_entries, flags)?;
                    } else if has_int {
                        // Mixed Int + Float (or Int in explicit Float): emit lossless MixedNumber!
                        writer.add_mixed_number_field_with_flags(
                            name.as_str(),
                            &live_nums,
                            flags,
                        )?;
                    } else {
                        let enc_entries: Vec<(u64, u32)> = live_nums
                            .iter()
                            .map(|&(k, id)| match k {
                                NumberKey::Float(f) => (encode_f64(f), id),
                                NumberKey::Int(_) => unreachable!("checked !has_int"),
                            })
                            .collect();
                        writer.add_encoded_float_field_with_flags(
                            name.as_str(),
                            &enc_entries,
                            flags,
                        )?;
                    }
                }
                KIND_BOOL => {
                    let list = col.bool_list.get().expect("bool_list initialized");
                    let mut entries = Vec::with_capacity(live_count.min(list.len()));
                    for (&b, old_id) in list.iter() {
                        if let Some(&new_id) = remap.get(old_id as usize)
                            && new_id != u32::MAX
                        {
                            entries.push((b != 0, new_id));
                        }
                    }
                    writer.add_bool_field_with_flags(name.as_str(), &entries, flags)?;
                }
                KIND_STRING => {
                    let list = col.string_list.get().expect("string_list initialized");
                    let mut entries: Vec<(&str, u32)> =
                        Vec::with_capacity(live_count.min(list.len()));
                    for (key, old_id) in list.iter() {
                        if let Some(&new_id) = remap.get(old_id as usize)
                            && new_id != u32::MAX
                        {
                            entries.push((key.as_str(), new_id));
                        }
                    }
                    writer.add_string_field_with_flags(name.as_str(), &entries, flags)?;
                }
                _ => {
                    writer.add_string_field_with_flags::<&str>(name.as_str(), &[], flags)?;
                }
            }
        }

        for comp in &self.composites {
            comp.flush_to_writer(&mut writer, &remap)?;
        }

        for (ft_field, _, ft) in &self.fulltexts {
            let blob = ft.flush_to_bytes(
                |old_id| {
                    remap
                        .get(old_id as usize)
                        .copied()
                        .filter(|&new_id| new_id != u32::MAX)
                },
                live_count as u32,
            )?;
            writer.add_fulltext_blob(ft_field.as_str(), &blob)?;
        }

        Ok((writer.finish(), surviving_local_ids))
    }
}
