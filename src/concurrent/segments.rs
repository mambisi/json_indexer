//! LSM segment descriptors (`IdMap`, `SstSegment`, `MemSegment`, `ActiveStripes`),
//! immutable MVCC `Version`, and $O(1)$ point-get/visibility helpers.

use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, OnceLock};

use crate::error::Result;
use crate::format::{
    ColumnData, ColumnFlags, DocInput, FieldColumn, FieldType, write_sstable_parallel,
};
use crate::memtable::{CompositeIndexSpec, MemTable, MemTableFieldSpec};
use crate::Index;

use super::mvcc::{
    ACTIVE_SHARDS, MAX_PAGES, MvccTables, PAGE_MASK, PAGE_SHIFT, PAGE_SIZE, unpack_route,
};

// ============================================================================
// PagedGlobalIds (Active MemTable local_id -> global_id)
// ============================================================================

/// Lock-free lazy-paged `local_id: u32 -> global_id: u64` map for `MemSegment`.
#[derive(Debug)]
pub(super) struct PagedGlobalIds {
    pages: Box<[OnceLock<Box<[AtomicU64; PAGE_SIZE]>>]>,
}

impl PagedGlobalIds {
    pub(super) fn new() -> Self {
        let mut pages = Vec::with_capacity(MAX_PAGES);
        pages.resize_with(MAX_PAGES, OnceLock::new);
        Self {
            pages: pages.into_boxed_slice(),
        }
    }

    #[inline]
    pub(super) fn set(&self, local_id: u32, global_id: u64) {
        let idx = local_id as usize;
        let page_idx = idx >> PAGE_SHIFT;
        if let Some(cell) = self.pages.get(page_idx) {
            let page = cell.get_or_init(|| {
                let mut v = Vec::with_capacity(PAGE_SIZE);
                v.resize_with(PAGE_SIZE, || AtomicU64::new(u64::MAX));
                v.into_boxed_slice()
                    .try_into()
                    .expect("page length matches PAGE_SIZE")
            });
            page[idx & PAGE_MASK].store(global_id, AtomicOrdering::Release);
        }
    }

    #[inline]
    pub(super) fn get(&self, local_id: u32) -> Option<u64> {
        let idx = local_id as usize;
        let page = self.pages.get(idx >> PAGE_SHIFT)?.get()?;
        let val = page[idx & PAGE_MASK].load(AtomicOrdering::Acquire);
        if val == u64::MAX { None } else { Some(val) }
    }
}

// ============================================================================
// Segment Metadata & MVCC Version
// ============================================================================

/// Maps segment-local `u32` IDs to global `u64` document IDs.
#[derive(Debug, Clone)]
pub(super) enum IdMap {
    /// Contiguous range `[base, base + doc_count)`.
    Contiguous(u64),
    /// Strictly ascending list where `ids[local_id] == global_id`.
    Explicit(Vec<u64>),
}

impl IdMap {
    #[inline]
    pub(super) fn local_to_global(&self, local_id: u32) -> Option<u64> {
        match self {
            Self::Contiguous(base) => Some(base + local_id as u64),
            Self::Explicit(ids) => ids.get(local_id as usize).copied(),
        }
    }

    #[inline]
    pub(super) fn global_to_local(&self, global_id: u64, doc_count: u32) -> Option<u32> {
        match self {
            Self::Contiguous(base) => {
                if global_id >= *base && global_id < *base + doc_count as u64 {
                    Some((global_id - *base) as u32)
                } else {
                    None
                }
            }
            Self::Explicit(ids) => ids.binary_search(&global_id).ok().map(|i| i as u32),
        }
    }
}

/// An immutable flat `JIDX0004` SSTable segment paired with its ID map and
/// upper bound on contained document birth sequences (`max_birth_seq`).
#[derive(Debug, Clone)]
pub(super) struct SstSegment {
    pub(super) seg_id: u64,
    pub(super) index: Arc<Index>,
    pub(super) id_map: IdMap,
    pub(super) max_birth_seq: u64,
}

impl SstSegment {
    #[inline]
    pub(super) fn local_to_global(&self, local_id: u32) -> Option<u64> {
        self.id_map.local_to_global(local_id)
    }

    #[inline]
    pub(super) fn global_to_local(&self, global_id: u64) -> Option<u32> {
        self.id_map.global_to_local(global_id, self.index.doc_count())
    }

    #[inline]
    pub(super) fn gid_bounds(&self) -> Option<(u64, u64)> {
        let n = self.index.doc_count();
        if n == 0 {
            return None;
        }
        match &self.id_map {
            IdMap::Contiguous(base) => Some((*base, base + (n - 1) as u64)),
            IdMap::Explicit(ids) => Some((*ids.first()?, *ids.last()?)),
        }
    }
}

/// A live or frozen `MemTable` segment paired with its lock-free global ID map.
#[derive(Debug)]
pub(super) struct MemSegment {
    pub(super) seg_id: u64,
    pub(super) table: Arc<MemTable>,
    pub(super) global_ids: Arc<PagedGlobalIds>,
    pub(super) frozen_doc_count: AtomicU32,
}

impl MemSegment {
    pub(super) fn with_extras(
        seg_id: u64,
        specs: &[MemTableFieldSpec],
        composite_specs: &[CompositeIndexSpec],
        fulltext_fields: &[String],
    ) -> Result<Self> {
        let table = if composite_specs.is_empty() && fulltext_fields.is_empty() {
            MemTable::new(specs.to_vec())?
        } else {
            MemTable::with_extras(
                specs.to_vec(),
                composite_specs.to_vec(),
                fulltext_fields.to_vec(),
            )?
        };
        Ok(Self {
            seg_id,
            table: Arc::new(table),
            global_ids: Arc::new(PagedGlobalIds::new()),
            frozen_doc_count: AtomicU32::new(u32::MAX),
        })
    }

    #[inline]
    pub(super) fn effective_doc_count(&self) -> u32 {
        let f = self.frozen_doc_count.load(AtomicOrdering::Acquire);
        if f == u32::MAX {
            self.table.doc_count()
        } else {
            f
        }
    }

    #[inline]
    pub(super) fn local_to_global(&self, local_id: u32) -> Option<u64> {
        self.global_ids.get(local_id)
    }

    #[inline]
    pub(super) fn global_to_local(&self, global_id: u64, max_docs: u32) -> Option<u32> {
        let mut lo = 0u32;
        let mut hi = max_docs;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            match self.global_ids.get(mid) {
                Some(g) if g == global_id => return Some(mid),
                Some(g) if g < global_id => lo = mid + 1,
                Some(_) => hi = mid,
                None => hi = mid,
            }
        }
        None
    }
}

/// Collection of [`ACTIVE_SHARDS`] write-striped active `MemSegment`s.
#[derive(Debug)]
pub(super) struct ActiveStripes {
    pub(super) stripes: [Arc<MemSegment>; ACTIVE_SHARDS],
    pub(super) non_empty_mask: AtomicU32,
}

impl ActiveStripes {
    pub(super) fn with_extras(
        specs: &[MemTableFieldSpec],
        composite_specs: &[CompositeIndexSpec],
        fulltext_fields: &[String],
        alloc_seg_id: &mut impl FnMut() -> u64,
    ) -> Result<Self> {
        let mut vec = Vec::with_capacity(ACTIVE_SHARDS);
        for _ in 0..ACTIVE_SHARDS {
            vec.push(Arc::new(MemSegment::with_extras(
                alloc_seg_id(),
                specs,
                composite_specs,
                fulltext_fields,
            )?));
        }
        let stripes: [Arc<MemSegment>; ACTIVE_SHARDS] =
            vec.try_into().expect("ACTIVE_SHARDS exact length");
        Ok(Self {
            stripes,
            non_empty_mask: AtomicU32::new(0),
        })
    }

    #[inline]
    pub(super) fn mark_non_empty(&self, stripe_idx: usize) {
        let bit = 1u32 << stripe_idx;
        if (self.non_empty_mask.load(AtomicOrdering::Relaxed) & bit) == 0 {
            self.non_empty_mask.fetch_or(bit, AtomicOrdering::Release);
        }
    }

    #[inline]
    pub(super) fn is_non_empty(&self, stripe_idx: usize) -> bool {
        (self.non_empty_mask.load(AtomicOrdering::Acquire) & (1u32 << stripe_idx)) != 0
    }

    #[inline]
    pub(super) fn for_each_non_empty(&self, mut f: impl FnMut(usize, &Arc<MemSegment>)) {
        let mut mask = self.non_empty_mask.load(AtomicOrdering::Acquire);
        while mask != 0 {
            let idx = mask.trailing_zeros() as usize;
            mask &= mask - 1;
            if idx < ACTIVE_SHARDS {
                f(idx, &self.stripes[idx]);
            }
        }
    }
}

/// Immutable MVCC snapshot of the LSM-Tree structural state.
#[derive(Debug)]
pub(super) struct Version {
    pub(super) active: Arc<ActiveStripes>,
    pub(super) frozen: Vec<Arc<MemSegment>>,
    pub(super) sstables: Vec<SstSegment>,
    pub(super) mvcc: Arc<MvccTables>,
    pub(super) field_specs: Arc<Vec<MemTableFieldSpec>>,
    pub(super) field_names: Arc<Vec<String>>,
    pub(super) composite_specs: Arc<Vec<CompositeIndexSpec>>,
    pub(super) fulltext_fields: Arc<Vec<String>>,
}

impl Version {
    #[inline]
    pub(super) fn field_index(&self, field: &str) -> Option<usize> {
        self.field_names.iter().position(|n| n == field)
    }
}

// ============================================================================
// Visibility & O(1) Point-Get Helpers
// ============================================================================

/// Returns `true` iff `global_id` was committed at or before `snap_seq` and not
/// deleted at or before `snap_seq`.
#[inline]
pub(super) fn is_doc_visible_at(ver: &Version, global_id: u64, snap_seq: u64) -> bool {
    ver.mvcc.is_visible_at(global_id, snap_seq)
}

/// Resolves the raw JSON byte slice of `global_id` in `ver` via $O(1)$ routing.
pub(super) fn lookup_doc_raw_in_version(ver: &Version, global_id: u64) -> Option<&[u8]> {
    if let Some((is_sst, stripe, seg_id, local_id)) = unpack_route(ver.mvcc.get_route(global_id)) {
        if is_sst {
            for seg in ver.sstables.iter().rev() {
                if seg.seg_id == seg_id {
                    if let Some(raw) = seg.index.doc_raw(local_id) {
                        return Some(raw);
                    }
                    break;
                }
            }
        } else {
            let s_idx = stripe as usize;
            if s_idx < ACTIVE_SHARDS {
                let seg = &ver.active.stripes[s_idx];
                if seg.seg_id == seg_id
                    && let Some(raw) = seg.table.doc_raw_including_deleted(local_id)
                {
                    return Some(raw);
                }
            }
            for seg in ver.frozen.iter().rev() {
                if seg.seg_id == seg_id {
                    if let Some(raw) = seg.table.doc_raw_including_deleted(local_id) {
                        return Some(raw);
                    }
                    break;
                }
            }
        }
    }

    for seg in ver.active.stripes.iter() {
        let cap = seg.effective_doc_count();
        if cap == 0 {
            continue;
        }
        if let Some(local_id) = seg.global_to_local(global_id, cap)
            && let Some(raw) = seg.table.doc_raw_including_deleted(local_id)
        {
            return Some(raw);
        }
    }
    for seg in ver.frozen.iter().rev() {
        let cap = seg.effective_doc_count();
        if let Some(local_id) = seg.global_to_local(global_id, cap)
            && let Some(raw) = seg.table.doc_raw_including_deleted(local_id)
        {
            return Some(raw);
        }
    }
    for seg in ver.sstables.iter().rev() {
        if let Some(local_id) = seg.global_to_local(global_id)
            && let Some(raw) = seg.index.doc_raw(local_id)
        {
            return Some(raw);
        }
    }
    None
}

/// Zero-copy UTF-8 point lookup avoiding UTF-8 re-validation on immutable
/// SSTables and pre-validated `MemTable`s.
pub(super) fn lookup_doc_str_in_version(ver: &Version, global_id: u64) -> Option<&str> {
    if let Some((is_sst, stripe, seg_id, local_id)) = unpack_route(ver.mvcc.get_route(global_id)) {
        if is_sst {
            for seg in ver.sstables.iter().rev() {
                if seg.seg_id == seg_id {
                    if let Some(s) = seg.index.doc_str(local_id) {
                        return Some(s);
                    }
                    break;
                }
            }
        } else {
            let s_idx = stripe as usize;
            if s_idx < ACTIVE_SHARDS {
                let seg = &ver.active.stripes[s_idx];
                if seg.seg_id == seg_id
                    && let Some(s) = seg.table.doc_str_including_deleted(local_id)
                {
                    return Some(s);
                }
            }
            for seg in ver.frozen.iter().rev() {
                if seg.seg_id == seg_id {
                    if let Some(s) = seg.table.doc_str_including_deleted(local_id) {
                        return Some(s);
                    }
                    break;
                }
            }
        }
    }
    std::str::from_utf8(lookup_doc_raw_in_version(ver, global_id)?).ok()
}

/// Builds an empty `JIDX0004` SSTable `Index` with the given field schema.
pub(super) fn build_empty_index(field_specs: &[MemTableFieldSpec]) -> Result<Index> {
    let empty_slices: [&[u8]; 0] = [];
    let empty_ints: [(i64, u32); 0] = [];
    let empty_floats: [(u64, u32); 0] = [];
    let empty_bools: [(bool, u32); 0] = [];
    let empty_strs: [(&str, u32); 0] = [];

    let cols: Vec<FieldColumn<'_>> = field_specs
        .iter()
        .map(|spec| {
            let data = match spec.explicit_type {
                Some(FieldType::Int) => ColumnData::Int(&empty_ints),
                Some(FieldType::Float) => ColumnData::EncodedFloat(&empty_floats),
                Some(FieldType::Bool) => ColumnData::Bool(&empty_bools),
                Some(FieldType::String) | None => ColumnData::String(&empty_strs),
            };
            FieldColumn {
                name: spec.path.as_str(),
                data,
                flags: ColumnFlags::default(),
            }
        })
        .collect();
    let bytes = write_sstable_parallel(DocInput::Slices(&empty_slices), &cols)?;
    Index::from_bytes(bytes)
}

#[inline]
pub(super) fn field_type_from_atomic(v: &AtomicU8) -> Option<FieldType> {
    match v.load(AtomicOrdering::Acquire) {
        1 => Some(FieldType::Int),
        2 => Some(FieldType::Float),
        3 => Some(FieldType::String),
        4 => Some(FieldType::Bool),
        _ => None,
    }
}

#[inline]
pub(super) fn field_type_to_tag(ft: FieldType) -> u8 {
    match ft {
        FieldType::Int => 1,
        FieldType::Float => 2,
        FieldType::String => 3,
        FieldType::Bool => 4,
    }
}
