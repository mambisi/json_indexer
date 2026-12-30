//! Parallel $O(N)$ `MemTable` flushing and zero-reparse k-way `JIDX0004` SSTable
//! compaction preserving multi-valued arrays and 3-state presence bitmaps.

use std::cmp::Ordering;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::Arc;

use crate::ds::MinHeap;
use crate::error::Result;
use crate::format::{
    ColumnData, ColumnFlags, CompositeColumn, CompositeVal, DocInput, FieldColumn, FieldTable,
    FieldType, bitmap_byte_len, set_bitmap_bit, write_sstable_parallel, write_sstable_parallel_v5,
};
use crate::memtable::{CompositeIndexSpec, MemTableFieldSpec};
use crate::num::{NumberKey, TotalNumber};
use crate::Index;

use super::composite::merge_composite_tables;
use super::fulltext::merge_fulltext_blobs;
use super::mvcc::{
    ACTIVE_SHARDS, AUTO_COMPACT_L0_THRESHOLD, ActiveStripes, DELETE_PENDING, IdMap, MemSegment,
    MvccTables, SstSegment, UNBORN_SEQ, Version, pack_route,
};
use super::store::ConcurrentIndex;

/// Flushes a single frozen `MemSegment` into an immutable `JIDX0004` SSTable
/// segment in $O(N)$ level-0 SkipList order (zero re-sorting), physically
/// dropping documents deleted at or before `flush_cutoff`.
pub(super) fn flush_one_mem_segment(
    mem: &MemSegment,
    field_names: &[String],
    mvcc: &MvccTables,
    flush_cutoff: u64,
) -> Result<Option<SstSegment>> {
    let (bytes, surviving_locals) = mem.table.flush_to_sstable_with_filter(field_names, |lid| {
        match mem.local_to_global(lid) {
            Some(gid) => !mvcc.is_visible_at(gid, flush_cutoff),
            None => true,
        }
    })?;
    if surviving_locals.is_empty() {
        return Ok(None);
    }
    let index = Index::from_bytes(bytes)?;
    let mut gids = Vec::with_capacity(surviving_locals.len());
    for lid in surviving_locals {
        if let Some(gid) = mem.local_to_global(lid) {
            gids.push(gid);
        }
    }
    Ok(Some(SstSegment {
        seg_id: mem.seg_id,
        index: Arc::new(index),
        id_map: IdMap::Explicit(gids),
        max_birth_seq: flush_cutoff,
    }))
}

/// Zero-reparse k-way compaction merging multiple immutable `JIDX0004` SSTable
/// segments into one unified `SstSegment`, dropping documents tombstoned at or
/// before `compact_cutoff` while preserving `is_multivalue`, `null_bitmap`, and
/// `present_bitmap` across all segments.
pub(super) fn compact_sstables_to_segment(
    segments: &[SstSegment],
    field_specs: &[MemTableFieldSpec],
    composite_specs: &[CompositeIndexSpec],
    fulltext_fields: &[String],
    next_seg_id: u64,
    mvcc: &MvccTables,
    compact_cutoff: u64,
) -> Result<Option<SstSegment>> {
    if segments.is_empty() {
        return Ok(None);
    }

    // 1. Collect all surviving `(global_id, seg_idx, old_local_id)` in ascending global_id order.
    let mut surviving: Vec<(u64, usize, u32)> = Vec::new();
    for (seg_idx, seg) in segments.iter().enumerate() {
        let count = seg.index.doc_count();
        for local_id in 0..count {
            if let Some(gid) = seg.local_to_global(local_id)
                && mvcc.is_visible_at(gid, compact_cutoff)
            {
                surviving.push((gid, seg_idx, local_id));
            }
        }
    }
    if surviving.is_empty() {
        return Ok(None);
    }

    // Sort by global_id so the compacted segment's `IdMap::Explicit` is strictly ascending.
    surviving.sort_unstable_by_key(|&(gid, _, _)| gid);

    let total_live = surviving.len();
    let mut remaps: Vec<Vec<u32>> = segments
        .iter()
        .map(|seg| vec![u32::MAX; seg.index.doc_count() as usize])
        .collect();
    let mut doc_slices: Vec<&[u8]> = Vec::with_capacity(total_live);
    let mut global_ids: Vec<u64> = Vec::with_capacity(total_live);

    for (new_id, &(gid, seg_idx, old_local_id)) in surviving.iter().enumerate() {
        remaps[seg_idx][old_local_id as usize] = new_id as u32;
        if let Some(raw) = segments[seg_idx].index.doc_raw(old_local_id) {
            doc_slices.push(raw);
            global_ids.push(gid);
        }
    }

    // 2. K-way merge each indexed field table in parallel (zero JSON re-parsing).
    let merged_cols: Vec<MergedFieldColumn<'_>> = std::thread::scope(|scope| {
        let mut handles = Vec::with_capacity(field_specs.len());
        for spec in field_specs {
            let remaps_ref = &remaps;
            let surviving_ref = &surviving;
            let handle = scope.spawn(move || {
                merge_single_field(
                    segments,
                    remaps_ref,
                    surviving_ref,
                    spec,
                    total_live,
                )
            });
            handles.push(handle);
        }
        handles
            .into_iter()
            .map(|h| h.join().expect("compaction field merge thread panicked"))
            .collect()
    });

    // 3. Serialize the unified SSTable in parallel (JIDX0005 with extensions when configured).
    let field_columns: Vec<FieldColumn<'_>> = merged_cols
        .iter()
        .map(MergedFieldColumn::as_field_column)
        .collect();
    let bytes = if composite_specs.is_empty() && fulltext_fields.is_empty() {
        write_sstable_parallel(DocInput::Slices(&doc_slices), &field_columns)?
    } else {
        let merged_comps = merge_composite_tables(segments, &remaps, composite_specs);
        let merged_fts = merge_fulltext_blobs(&doc_slices, fulltext_fields)?;
        let field_ref_vecs: Vec<Vec<&str>> = merged_comps
            .iter()
            .map(|c| c.fields.iter().map(String::as_str).collect())
            .collect();
        let val_ref_vecs: Vec<Vec<CompositeVal<'_>>> = merged_comps
            .iter()
            .map(|c| c.values.iter().map(|v| v.as_ref()).collect())
            .collect();
        let comp_cols: Vec<CompositeColumn<'_>> = merged_comps
            .iter()
            .enumerate()
            .map(|(i, c)| c.as_column(&field_ref_vecs[i], &val_ref_vecs[i]))
            .collect();
        let ft_refs: Vec<(&str, &[u8])> = merged_fts
            .iter()
            .map(|(name, blob)| (name.as_str(), blob.as_slice()))
            .collect();
        write_sstable_parallel_v5(
            DocInput::Slices(&doc_slices),
            &field_columns,
            &comp_cols,
            &ft_refs,
        )?
    };
    let index = Index::from_bytes(bytes)?;

    Ok(Some(SstSegment {
        seg_id: next_seg_id,
        index: Arc::new(index),
        id_map: IdMap::Explicit(global_ids),
        max_birth_seq: compact_cutoff,
    }))
}

enum MergedColumnData<'a> {
    Int(Vec<(i64, u32)>),
    EncodedFloat(Vec<(u64, u32)>),
    MixedNumber(Vec<(NumberKey, u32)>),
    Bool(Vec<(bool, u32)>),
    String(Vec<(&'a str, u32)>),
}

struct MergedFieldColumn<'a> {
    name: &'a str,
    data: MergedColumnData<'a>,
    is_multivalue: bool,
    null_bitmap: Option<Vec<u8>>,
    present_bitmap: Option<Vec<u8>>,
}

impl<'a> MergedFieldColumn<'a> {
    fn as_field_column(&self) -> FieldColumn<'_> {
        let data = match &self.data {
            MergedColumnData::Int(v) => ColumnData::Int(v),
            MergedColumnData::EncodedFloat(v) => ColumnData::EncodedFloat(v),
            MergedColumnData::MixedNumber(v) => ColumnData::MixedNumber(v),
            MergedColumnData::Bool(v) => ColumnData::Bool(v),
            MergedColumnData::String(v) => ColumnData::String(v),
        };
        FieldColumn {
            name: self.name,
            data,
            flags: ColumnFlags {
                is_multivalue: self.is_multivalue,
                null_bitmap: self.null_bitmap.as_deref(),
                present_bitmap: self.present_bitmap.as_deref(),
            },
        }
    }
}

/// Determines the unified [`FieldType`] for a field across segments (promoting
/// `Int` + `Float` to `Float` cleanly and skipping empty default `String` tables).
fn resolve_merged_field_type(segments: &[SstSegment], spec: &MemTableFieldSpec) -> FieldType {
    if let Some(ft) = spec.explicit_type {
        return ft;
    }
    let mut resolved: Option<FieldType> = None;
    for seg in segments {
        let view = seg.index.view();
        if let Some(table) = view.field_table(&spec.path) {
            if table.is_empty() {
                continue;
            }
            let ft = table.field_type();
            resolved = match (resolved, ft) {
                (None, f) => Some(f),
                (Some(FieldType::Int), FieldType::Float)
                | (Some(FieldType::Float), FieldType::Int) => Some(FieldType::Float),
                (Some(prev), _) => Some(prev),
            };
        }
    }
    if let Some(ft) = resolved {
        return ft;
    }
    for seg in segments {
        if let Some(ft) = seg.index.field_type(&spec.path) {
            return ft;
        }
    }
    FieldType::String
}

/// K-way merges one field across all `segments` without re-parsing JSON,
/// preserving `is_multivalue`, `null_bitmap`, and `present_bitmap`.
fn merge_single_field<'a>(
    segments: &'a [SstSegment],
    remaps: &[Vec<u32>],
    surviving: &[(u64, usize, u32)],
    spec: &'a MemTableFieldSpec,
    total_live: usize,
) -> MergedFieldColumn<'a> {
    let field_name = spec.path.as_str();
    let target_type = resolve_merged_field_type(segments, spec);

    // Collect views & preserve `is_multivalue` + 3-state presence bitmaps.
    let tables: Vec<Option<FieldTable<'a>>> = segments
        .iter()
        .map(|seg| seg.index.view().field_table(field_name))
        .collect();

    let is_multivalue = tables
        .iter()
        .flatten()
        .any(|t| t.is_multivalue());

    let any_nulls = tables.iter().flatten().any(|t| t.has_nulls());
    let bm_len = bitmap_byte_len(total_live);
    let mut null_bits = if any_nulls && total_live > 0 {
        vec![0u8; bm_len]
    } else {
        Vec::new()
    };
    let mut has_live_nulls = false;
    let mut present_bits = if total_live > 0 {
        vec![0u8; bm_len]
    } else {
        Vec::new()
    };

    for (new_id, &(_, seg_idx, old_local_id)) in surviving.iter().enumerate() {
        let new_u32 = new_id as u32;
        if let Some(table) = tables[seg_idx] {
            if !null_bits.is_empty() && table.is_null(old_local_id) {
                set_bitmap_bit(&mut null_bits, new_u32);
                has_live_nulls = true;
            }
            if table.is_present(old_local_id) {
                set_bitmap_bit(&mut present_bits, new_u32);
            }
        }
    }

    let data = match target_type {
        FieldType::Int => MergedColumnData::Int(kway_merge_int(&tables, remaps)),
        FieldType::Float => {
            let needs_mixed = tables.iter().flatten().any(|t| match t {
                FieldTable::Int(_) => true,
                FieldTable::Float(ft) => ft.is_mixed(),
                _ => false,
            });
            if needs_mixed {
                MergedColumnData::MixedNumber(kway_merge_mixed_number(&tables, remaps))
            } else {
                MergedColumnData::EncodedFloat(kway_merge_float(&tables, remaps))
            }
        }
        FieldType::Bool => MergedColumnData::Bool(kway_merge_bool(&tables, remaps)),
        FieldType::String => MergedColumnData::String(kway_merge_string(&tables, remaps)),
    };

    MergedFieldColumn {
        name: field_name,
        data,
        is_multivalue,
        null_bitmap: if has_live_nulls {
            Some(null_bits)
        } else {
            None
        },
        present_bitmap: if total_live > 0 {
            Some(present_bits)
        } else {
            None
        },
    }
}

// ============================================================================
// Typed Flat-Heap K-Way Merges (using crate::ds::MinHeap)
// ============================================================================

#[derive(Debug, Clone, Copy, Eq, PartialEq)]
struct MergeItem<K> {
    key: K,
    new_doc_id: u32,
    seg_idx: usize,
    pos: usize,
}

impl<K: Ord> Ord for MergeItem<K> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.key
            .cmp(&other.key)
            .then_with(|| self.new_doc_id.cmp(&other.new_doc_id))
            .then_with(|| self.seg_idx.cmp(&other.seg_idx))
    }
}

impl<K: Ord> PartialOrd for MergeItem<K> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn kway_merge_int(tables: &[Option<FieldTable<'_>>], remaps: &[Vec<u32>]) -> Vec<(i64, u32)> {
    let mut heap: MinHeap<MergeItem<i64>> = MinHeap::with_capacity(tables.len());
    let mut total_cap = 0usize;

    for (seg_idx, table_opt) in tables.iter().enumerate() {
        let Some(FieldTable::Int(t)) = table_opt else {
            continue;
        };
        total_cap += t.len();
        let remap = &remaps[seg_idx];
        for pos in 0..t.len() {
            if let Some(old_id) = t.doc_id_at(pos)
                && let Some(&new_id) = remap.get(old_id as usize)
                && new_id != u32::MAX
            {
                heap.push(MergeItem {
                    key: t.key_at(pos).unwrap_or(0),
                    new_doc_id: new_id,
                    seg_idx,
                    pos,
                });
                break;
            }
        }
    }

    let mut out = Vec::with_capacity(total_cap);
    while let Some(item) = heap.pop() {
        out.push((item.key, item.new_doc_id));
        if let Some(FieldTable::Int(t)) = tables[item.seg_idx] {
            let remap = &remaps[item.seg_idx];
            for pos in (item.pos + 1)..t.len() {
                if let Some(old_id) = t.doc_id_at(pos)
                    && let Some(&new_id) = remap.get(old_id as usize)
                    && new_id != u32::MAX
                {
                    heap.push(MergeItem {
                        key: t.key_at(pos).unwrap_or(0),
                        new_doc_id: new_id,
                        seg_idx: item.seg_idx,
                        pos,
                    });
                    break;
                }
            }
        }
    }
    out
}

fn kway_merge_float(tables: &[Option<FieldTable<'_>>], remaps: &[Vec<u32>]) -> Vec<(u64, u32)> {
    let mut heap: MinHeap<MergeItem<u64>> = MinHeap::with_capacity(tables.len());
    let mut total_cap = 0usize;

    for (seg_idx, table_opt) in tables.iter().enumerate() {
        let Some(FieldTable::Float(t)) = *table_opt else {
            continue;
        };
        total_cap += t.len();
        let remap = &remaps[seg_idx];
        for pos in 0..t.len() {
            if let (Some(enc), Some(old_id)) = (t.encoded_key_at(pos), t.doc_id_at(pos))
                && let Some(&new_id) = remap.get(old_id as usize)
                && new_id != u32::MAX
            {
                heap.push(MergeItem {
                    key: enc,
                    new_doc_id: new_id,
                    seg_idx,
                    pos,
                });
                break;
            }
        }
    }

    let mut out = Vec::with_capacity(total_cap);
    while let Some(item) = heap.pop() {
        out.push((item.key, item.new_doc_id));
        if let Some(FieldTable::Float(t)) = tables[item.seg_idx] {
            let remap = &remaps[item.seg_idx];
            for pos in (item.pos + 1)..t.len() {
                if let (Some(enc), Some(old_id)) = (t.encoded_key_at(pos), t.doc_id_at(pos))
                    && let Some(&new_id) = remap.get(old_id as usize)
                    && new_id != u32::MAX
                {
                    heap.push(MergeItem {
                        key: enc,
                        new_doc_id: new_id,
                        seg_idx: item.seg_idx,
                        pos,
                    });
                    break;
                }
            }
        }
    }
    out
}

/// Lossless k-way merge across mixed `Int` + `Float` / `MixedNumber` tables
/// preserving exact `i64` precision (`2^53 + 1 != 2^53`) via [`TotalNumber`].
fn kway_merge_mixed_number(
    tables: &[Option<FieldTable<'_>>],
    remaps: &[Vec<u32>],
) -> Vec<(NumberKey, u32)> {
    let mut heap: MinHeap<MergeItem<TotalNumber>> = MinHeap::with_capacity(tables.len());
    let mut total_cap = 0usize;

    let read_num = |table: FieldTable<'_>, pos: usize| -> Option<(NumberKey, u32)> {
        match table {
            FieldTable::Float(t) => Some((t.key_number_at(pos)?, t.doc_id_at(pos)?)),
            FieldTable::Int(t) => Some((NumberKey::Int(t.key_at(pos)?), t.doc_id_at(pos)?)),
            _ => None,
        }
    };

    for (seg_idx, table_opt) in tables.iter().enumerate() {
        let Some(table) = *table_opt else {
            continue;
        };
        if !matches!(table, FieldTable::Float(_) | FieldTable::Int(_)) {
            continue;
        }
        total_cap += table.len();
        let remap = &remaps[seg_idx];
        for pos in 0..table.len() {
            if let Some((nk, old_id)) = read_num(table, pos)
                && let Some(&new_id) = remap.get(old_id as usize)
                && new_id != u32::MAX
            {
                heap.push(MergeItem {
                    key: TotalNumber(nk),
                    new_doc_id: new_id,
                    seg_idx,
                    pos,
                });
                break;
            }
        }
    }

    let mut out = Vec::with_capacity(total_cap);
    while let Some(item) = heap.pop() {
        out.push((item.key.0, item.new_doc_id));
        if let Some(table) = tables[item.seg_idx] {
            let remap = &remaps[item.seg_idx];
            for pos in (item.pos + 1)..table.len() {
                if let Some((nk, old_id)) = read_num(table, pos)
                    && let Some(&new_id) = remap.get(old_id as usize)
                    && new_id != u32::MAX
                {
                    heap.push(MergeItem {
                        key: TotalNumber(nk),
                        new_doc_id: new_id,
                        seg_idx: item.seg_idx,
                        pos,
                    });
                    break;
                }
            }
        }
    }
    out
}

fn kway_merge_bool(tables: &[Option<FieldTable<'_>>], remaps: &[Vec<u32>]) -> Vec<(bool, u32)> {
    let mut heap: MinHeap<MergeItem<bool>> = MinHeap::with_capacity(tables.len());
    let mut total_cap = 0usize;

    for (seg_idx, table_opt) in tables.iter().enumerate() {
        let Some(FieldTable::Bool(t)) = table_opt else {
            continue;
        };
        total_cap += t.len();
        let remap = &remaps[seg_idx];
        for pos in 0..t.len() {
            if let Some(old_id) = t.doc_id_at(pos)
                && let Some(&new_id) = remap.get(old_id as usize)
                && new_id != u32::MAX
            {
                heap.push(MergeItem {
                    key: t.key_at(pos).unwrap_or(false),
                    new_doc_id: new_id,
                    seg_idx,
                    pos,
                });
                break;
            }
        }
    }

    let mut out = Vec::with_capacity(total_cap);
    while let Some(item) = heap.pop() {
        out.push((item.key, item.new_doc_id));
        if let Some(FieldTable::Bool(t)) = tables[item.seg_idx] {
            let remap = &remaps[item.seg_idx];
            for pos in (item.pos + 1)..t.len() {
                if let Some(old_id) = t.doc_id_at(pos)
                    && let Some(&new_id) = remap.get(old_id as usize)
                    && new_id != u32::MAX
                {
                    heap.push(MergeItem {
                        key: t.key_at(pos).unwrap_or(false),
                        new_doc_id: new_id,
                        seg_idx: item.seg_idx,
                        pos,
                    });
                    break;
                }
            }
        }
    }
    out
}

fn kway_merge_string<'a>(
    tables: &[Option<FieldTable<'a>>],
    remaps: &[Vec<u32>],
) -> Vec<(&'a str, u32)> {
    let mut heap: MinHeap<MergeItem<&'a str>> = MinHeap::with_capacity(tables.len());
    let mut total_cap = 0usize;

    for (seg_idx, table_opt) in tables.iter().enumerate() {
        let Some(FieldTable::String(t)) = table_opt else {
            continue;
        };
        total_cap += t.len();
        let remap = &remaps[seg_idx];
        for pos in 0..t.len() {
            if let Some(old_id) = t.doc_id_at(pos)
                && let Some(&new_id) = remap.get(old_id as usize)
                && new_id != u32::MAX
            {
                heap.push(MergeItem {
                    key: t.str_at(pos).unwrap_or(""),
                    new_doc_id: new_id,
                    seg_idx,
                    pos,
                });
                break;
            }
        }
    }

    let mut out = Vec::with_capacity(total_cap);
    while let Some(item) = heap.pop() {
        out.push((item.key, item.new_doc_id));
        if let Some(FieldTable::String(t)) = tables[item.seg_idx] {
            let remap = &remaps[item.seg_idx];
            for pos in (item.pos + 1)..t.len() {
                if let Some(old_id) = t.doc_id_at(pos)
                    && let Some(&new_id) = remap.get(old_id as usize)
                    && new_id != u32::MAX
                {
                    heap.push(MergeItem {
                        key: t.str_at(pos).unwrap_or(""),
                        new_doc_id: new_id,
                        seg_idx: item.seg_idx,
                        pos,
                    });
                    break;
                }
            }
        }
    }
    out
}

impl ConcurrentIndex {
    // ------------------------------------------------------------------------
    // Parallel Flush, Auto-Compaction, Full MemTable+SSTable Compact & Reclamation
    // ------------------------------------------------------------------------

    #[inline]
    pub(super) fn should_auto_flush_sampled(
        &self,
        ver: &Version,
        local_seg: &MemSegment,
        local_id: u32,
    ) -> bool {
        let local_docs = local_id as usize + 1;
        if (local_docs & 63) != 0
            && local_docs < self.flush_threshold_docs
            && local_seg.table.approx_bytes() < self.flush_threshold_bytes
        {
            return false;
        }
        self.should_auto_flush(ver)
    }

    #[inline]
    fn should_auto_flush(&self, ver: &Version) -> bool {
        let mut docs = 0usize;
        let mut bytes = 0usize;
        ver.active.for_each_non_empty(|_, seg| {
            docs += seg.table.doc_count() as usize;
            bytes += seg.table.approx_bytes();
        });
        docs >= self.flush_threshold_docs || bytes >= self.flush_threshold_bytes
    }

    pub(super) fn try_auto_flush(&self) {
        if self
            .flush_in_progress
            .compare_exchange(false, true, AtomicOrdering::AcqRel, AtomicOrdering::Acquire)
            .is_ok()
        {
            let _ = self.flush();
            self.flush_in_progress.store(false, AtomicOrdering::Release);
        }
    }

    /// Freezes all non-empty active `MemTable` stripes, flushes them in parallel
    /// into an L0 SSTable, and automatically triggers L0 compaction whenever L0
    /// count reaches `AUTO_COMPACT_L0_THRESHOLD` (4) or tombstones exceed 35%.
    pub fn flush(&self) -> Result<()> {
        let _struct_guard = self
            .structural_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.flush_locked(true)
    }

    /// Flushes active + frozen `MemTable`s under `structural_mu`. When
    /// `allow_auto_compact` is `true`, merges accumulated L0 SSTables automatically.
    fn flush_locked(&self, allow_auto_compact: bool) -> Result<()> {
        let old_ver = self.clone_current_version();

        let mut any_active = false;
        old_ver.active.for_each_non_empty(|_, seg| {
            if seg.table.doc_count() > 0 {
                any_active = true;
            }
        });
        if !any_active && old_ver.frozen.is_empty() {
            return Ok(());
        }

        // Phase 1: briefly lock all 16 stripes, freeze non-empty ones, swap in fresh stripes.
        let mut frozen_to_flush: Vec<Arc<MemSegment>> = old_ver.frozen.clone();
        let new_active = Arc::new(ActiveStripes::with_extras(
            &self.field_specs,
            &self.composite_specs,
            &self.fulltext_fields,
            &mut || self.alloc_seg_id(),
        )?);

        {
            let mut guards = Vec::with_capacity(ACTIVE_SHARDS);
            for stripe in self.write_stripes.iter() {
                guards.push(stripe.lock.lock().unwrap_or_else(|e| e.into_inner()));
            }
            for seg in &old_ver.active.stripes {
                let n = seg.table.doc_count();
                seg.frozen_doc_count.store(n, AtomicOrdering::Release);
                if n > 0 {
                    frozen_to_flush.push(Arc::clone(seg));
                }
            }
            self.publish_version(Version {
                active: Arc::clone(&new_active),
                frozen: frozen_to_flush.clone(),
                sstables: old_ver.sstables.clone(),
                mvcc: Arc::clone(&old_ver.mvcc),
                field_specs: Arc::clone(&self.field_specs),
                field_names: Arc::clone(&self.field_names),
                composite_specs: Arc::clone(&self.composite_specs),
                fulltext_fields: Arc::clone(&self.fulltext_fields),
            });
            drop(guards);
        }

        if frozen_to_flush.is_empty() {
            return Ok(());
        }

        // Phase 2: flush all frozen stripes in parallel (writers are completely unblocked!).
        let flush_cutoff = self.visible_seq.0.load(AtomicOrdering::Acquire);
        let field_names = &self.field_names;
        let mvcc_ref = &old_ver.mvcc;

        let flushed_results: Vec<Result<Option<SstSegment>>> = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(frozen_to_flush.len());
            for seg in &frozen_to_flush {
                let h = scope.spawn(move || {
                    flush_one_mem_segment(seg, field_names, mvcc_ref, flush_cutoff)
                });
                handles.push(h);
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("flush thread panicked"))
                .collect()
        });

        let mut new_ssts = Vec::new();
        for res in flushed_results {
            if let Some(sst) = res? {
                new_ssts.push(sst);
            }
        }

        let final_l0: Option<SstSegment> = if new_ssts.len() > 1 {
            let seg_id = self.alloc_seg_id();
            compact_sstables_to_segment(
                &new_ssts,
                &self.field_specs,
                &self.composite_specs,
                &self.fulltext_fields,
                seg_id,
                &old_ver.mvcc,
                flush_cutoff,
            )?
        } else {
            new_ssts.pop()
        };

        if let Some(ref sst) = final_l0 {
            for lid in 0..sst.index.doc_count() {
                if let Some(gid) = sst.local_to_global(lid) {
                    old_ver
                        .mvcc
                        .set_route(gid, pack_route(true, 0x7F, sst.seg_id, lid));
                }
            }
        }

        // Phase 3: atomically drop frozen list and append the flushed L0 SSTable.
        let cur = self.clone_current_version();
        let mut sstables = cur.sstables.clone();
        if let Some(sst) = final_l0 {
            sstables.push(sst);
        }
        self.publish_version(Version {
            active: Arc::clone(&cur.active),
            frozen: Vec::new(),
            sstables: sstables.clone(),
            mvcc: Arc::clone(&cur.mvcc),
            field_specs: Arc::clone(&self.field_specs),
            field_names: Arc::clone(&self.field_names),
            composite_specs: Arc::clone(&self.composite_specs),
            fulltext_fields: Arc::clone(&self.fulltext_fields),
        });

        // Auto-compact L0 SSTables whenever count >= 4 or tombstone ratio > 35%.
        if allow_auto_compact && should_auto_compact_l0(&sstables, cur.mvcc.deleted_count()) {
            self.compact_sstables_and_reclaim_locked(false)?;
        }

        Ok(())
    }

    /// Flushes all active and frozen `MemTable`s, compacts all immutable SSTable
    /// segments into **one** clean unified SSTable dropping every tombstoned doc,
    /// and reclaims all dead MVCC metadata (`MvccTables` epoch swap) so dead
    /// mutations retain zero ongoing memory!
    pub fn compact(&self) -> Result<()> {
        let _struct_guard = self
            .structural_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        self.compact_sstables_and_reclaim_locked(true)
    }

    fn compact_sstables_and_reclaim_locked(&self, flush_memtables_first: bool) -> Result<()> {
        if flush_memtables_first {
            self.flush_locked(false)?;
        }

        let cur = self.clone_current_version();
        if cur.sstables.is_empty() && cur.mvcc.deleted_count() == 0 {
            return Ok(());
        }

        let compact_cutoff = self.visible_seq.0.load(AtomicOrdering::Acquire);
        let new_seg_id = self.alloc_seg_id();
        let merged = compact_sstables_to_segment(
            &cur.sstables,
            &self.field_specs,
            &self.composite_specs,
            &self.fulltext_fields,
            new_seg_id,
            &cur.mvcc,
            compact_cutoff,
        )?;

        // Phase 3: atomic epoch-scoped MVCC swap & dead-metadata reclamation.
        // Hold write stripes + `mvcc_swap_rw.write()` + `commit_mu` briefly (~50 µs)
        // so zero writes or deletes can straddle the old/new `MvccTables` boundary.
        let mut stripe_guards = Vec::with_capacity(ACTIVE_SHARDS);
        for stripe in self.write_stripes.iter() {
            stripe_guards.push(stripe.lock.lock().unwrap_or_else(|e| e.into_inner()));
        }
        let _swap_guard = self.mvcc_swap_rw.write().unwrap_or_else(|e| e.into_inner());
        let _commit_guard = self.commit_mu.0.lock().unwrap_or_else(|e| e.into_inner());

        let latest = self.clone_current_version();
        let old_mvcc = &latest.mvcc;

        // Compute `new_epoch_min_gid`: strictly above every doc compacted into `merged`,
        // and <= every doc currently in `latest.active` or `latest.frozen` (which arrived
        // concurrently during Phase 2!).
        let mut new_epoch_min_gid = self.next_doc_id.0.load(AtomicOrdering::Acquire);
        latest.active.for_each_non_empty(|_, seg| {
            let n = seg.effective_doc_count();
            if n > 0
                && let Some(first_gid) = seg.local_to_global(0)
            {
                new_epoch_min_gid = new_epoch_min_gid.min(first_gid);
            }
        });
        for seg in &latest.frozen {
            let n = seg.effective_doc_count();
            if n > 0
                && let Some(first_gid) = seg.local_to_global(0)
            {
                new_epoch_min_gid = new_epoch_min_gid.min(first_gid);
            }
        }
        if let Some(ref sst) = merged
            && let Some((_, max_base_gid)) = sst.gid_bounds()
        {
            new_epoch_min_gid = new_epoch_min_gid.max(max_base_gid + 1);
        }

        let (base_seg_id, base_id_map, base_len, new_sstables) = match merged {
            Some(sst) => {
                let len = sst.index.doc_count();
                let id_map = sst.id_map.clone();
                let seg_id = sst.seg_id;
                (seg_id, id_map, len, vec![sst])
            }
            None => (0, IdMap::Contiguous(0), 0, Vec::new()),
        };

        let new_mvcc = Arc::new(MvccTables::new_compacted(
            base_seg_id,
            base_id_map,
            base_len,
            new_epoch_min_gid,
        ));

        // Carry over any deletes that arrived during Phase 2 for surviving base docs!
        if let Some(sst) = new_sstables.first() {
            for lid in 0..sst.index.doc_count() {
                if let Some(gid) = sst.local_to_global(lid) {
                    let del = old_mvcc.delete_seq(gid);
                    if del != 0 && del != DELETE_PENDING {
                        new_mvcc.copy_base_delete(lid, del);
                    }
                }
            }
        }

        // Carry over any concurrent Phase-2 inserts/deletes in active/frozen stripes.
        let copy_mem_entries = |seg: &MemSegment, stripe_tag: u8| {
            let n = seg.effective_doc_count();
            for lid in 0..n {
                if let Some(gid) = seg.local_to_global(lid)
                    && gid >= new_epoch_min_gid
                {
                    let b = old_mvcc.birth_seq(gid);
                    if b != UNBORN_SEQ {
                        new_mvcc.set_birth_committed(gid, b);
                    }
                    let d = old_mvcc.delete_seq(gid);
                    if d != 0 && d != DELETE_PENDING {
                        new_mvcc.set_delete_committed(gid, d);
                    }
                    new_mvcc.set_route(gid, pack_route(false, stripe_tag, seg.seg_id, lid));
                }
            }
        };
        latest.active.for_each_non_empty(|stripe_idx, seg| {
            copy_mem_entries(seg, stripe_idx as u8);
        });
        for seg in &latest.frozen {
            copy_mem_entries(seg, 0x7F);
        }

        self.publish_version(Version {
            active: Arc::clone(&latest.active),
            frozen: latest.frozen.clone(),
            sstables: new_sstables,
            mvcc: new_mvcc,
            field_specs: Arc::clone(&self.field_specs),
            field_names: Arc::clone(&self.field_names),
            composite_specs: Arc::clone(&self.composite_specs),
            fulltext_fields: Arc::clone(&self.fulltext_fields),
        });

        drop(_commit_guard);
        drop(_swap_guard);
        drop(stripe_guards);
        Ok(())
    }

}

#[inline]
fn should_auto_compact_l0(sstables: &[SstSegment], deleted_count: u64) -> bool {
    if sstables.len() >= AUTO_COMPACT_L0_THRESHOLD {
        return true;
    }
    if sstables.is_empty() || deleted_count == 0 {
        return false;
    }
    let total_sst_docs: u64 = sstables.iter().map(|s| s.index.doc_count() as u64).sum();
    total_sst_docs > 0 && deleted_count.saturating_mul(100) >= total_sst_docs.saturating_mul(35)
}

