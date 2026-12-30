//! Epoch-scoped lock-free MVCC metadata (`MvccTables`), cache-line-padded
//! concurrency primitives, LSM segment descriptors, and visibility/routing helpers.
//!
//! # Epoch-Scoped MVCC Memory Reclamation
//! Every `Version` owns an `Arc<MvccTables>` storing:
//! - `base_seg_id`, `base_id_map`, `base_len`, and `base_deletes` sized strictly
//!   to the surviving compacted base SSTable (`0..base_len`), plus
//! - `epoch_min_gid` and dynamic `dyn_births` / `dyn_deletes` / `dyn_routes`
//!   indexed at `gid - epoch_min_gid` starting from `0`.
//!
//! On `compact()`, all active/frozen `MemTable`s and L0 SSTables are merged into
//! one clean base SSTable and a brand-new compact `Arc<MvccTables>` is published.
//! The previous epoch's `MvccTables` (along with all dead tombstones, births,
//! and routes) is freed immediately once older [`super::Snapshot`]s drop.

use std::sync::atomic::{AtomicBool, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, OnceLock, RwLock};

/// Default maximum documents across active MemTable stripes before `flush()`.
pub const DEFAULT_FLUSH_THRESHOLD_DOCS: usize = 65_536;

/// Default approximate memory bytes across active MemTable stripes before `flush()`.
pub const DEFAULT_FLUSH_THRESHOLD_BYTES: usize = 32 * 1024 * 1024;

/// Number of cache-line-padded active `MemTable` write stripes.
pub const ACTIVE_SHARDS: usize = 16;

/// Number of cache-line-padded MVCC reader version shards (power of 2).
pub(super) const VERSION_SHARDS: usize = 64;

/// Maximum number of L0 SSTables before `flush()` automatically compacts L0s.
pub(super) const AUTO_COMPACT_L0_THRESHOLD: usize = 4;

/// Sentinel stored in `dyn_births` for documents not yet committed.
pub(super) const UNBORN_SEQ: u64 = u64::MAX;

/// Sentinel stored in delete tables while a writer holds an uncommitted delete claim.
pub(super) const DELETE_PENDING: u64 = u64::MAX;

pub(super) const PAGE_SHIFT: usize = 12;
pub(super) const PAGE_SIZE: usize = 1 << PAGE_SHIFT; // 4,096 slots/page (32 KiB)
pub(super) const PAGE_MASK: usize = PAGE_SIZE - 1;
pub(super) const MAX_PAGES: usize = 4096; // 16,777,216 slots per epoch
const DIRTY_PAGE_WORDS: usize = MAX_PAGES / 64;

// ============================================================================
// Cache-Line Padded Atomics, Locks & Reader/Writer Shards
// ============================================================================

/// 128-byte aligned atomic counter preventing cross-core false sharing.
#[repr(align(128))]
#[derive(Debug)]
pub(super) struct PaddedAtomicU64(pub(super) AtomicU64);

impl PaddedAtomicU64 {
    #[inline]
    pub(super) const fn new(val: u64) -> Self {
        Self(AtomicU64::new(val))
    }
}

/// 128-byte aligned leaf mutex preventing false sharing with reader counters.
#[repr(align(128))]
#[derive(Debug)]
pub(super) struct PaddedMutex<T>(pub(super) Mutex<T>);

impl<T> PaddedMutex<T> {
    #[inline]
    pub(super) const fn new(val: T) -> Self {
        Self(Mutex::new(val))
    }
}

/// 128-byte aligned MVCC reader shard holding a private `Arc<Version>` control block.
#[repr(align(128))]
#[derive(Debug)]
pub(super) struct PaddedVersionShard {
    pub(super) lock: RwLock<Arc<Version>>,
}

impl PaddedVersionShard {
    #[inline]
    pub(super) fn new(ver: Arc<Version>) -> Self {
        Self {
            lock: RwLock::new(ver),
        }
    }
}

/// 128-byte aligned per-stripe write lock isolating concurrent writers.
#[repr(align(128))]
#[derive(Debug)]
pub(super) struct PaddedWriteStripe {
    pub(super) lock: Mutex<()>,
}

impl PaddedWriteStripe {
    #[inline]
    pub(super) const fn new() -> Self {
        Self {
            lock: Mutex::new(()),
        }
    }
}

static NEXT_THREAD_SLOT: AtomicU64 = AtomicU64::new(0);

thread_local! {
    static THREAD_SLOT: usize = NEXT_THREAD_SLOT.fetch_add(1, AtomicOrdering::Relaxed) as usize;
}

/// Returns this thread's deterministic MVCC reader shard index (`0..VERSION_SHARDS`).
#[inline]
pub(super) fn current_shard_index() -> usize {
    THREAD_SLOT.with(|&slot| slot & (VERSION_SHARDS - 1))
}

/// Returns this thread's deterministic active write stripe index (`0..ACTIVE_SHARDS`).
#[inline]
pub(super) fn current_stripe_index() -> usize {
    THREAD_SLOT.with(|&slot| slot & (ACTIVE_SHARDS - 1))
}

// ============================================================================
// Generic Lock-Free PagedAtomicU64<const DEFAULT: u64>
// ============================================================================

/// Generic lock-free, lazy-paged `AtomicU64` table (4,096 slots/page)
/// initialized on first page touch to `DEFAULT`.
#[derive(Debug)]
pub(super) struct PagedAtomicU64<const DEFAULT: u64> {
    pages: Box<[OnceLock<Box<[AtomicU64; PAGE_SIZE]>>]>,
}

impl<const DEFAULT: u64> PagedAtomicU64<DEFAULT> {
    pub(super) fn new() -> Self {
        let mut pages = Vec::with_capacity(MAX_PAGES);
        pages.resize_with(MAX_PAGES, OnceLock::new);
        Self {
            pages: pages.into_boxed_slice(),
        }
    }

    #[inline]
    pub(super) fn get(&self, idx: u64) -> u64 {
        let page_idx = (idx as usize) >> PAGE_SHIFT;
        let Some(page_cell) = self.pages.get(page_idx) else {
            return DEFAULT;
        };
        let Some(page) = page_cell.get() else {
            return DEFAULT;
        };
        page[(idx as usize) & PAGE_MASK].load(AtomicOrdering::Acquire)
    }

    #[inline]
    pub(super) fn get_or_init_slot(&self, idx: u64) -> Option<&AtomicU64> {
        let page_idx = (idx as usize) >> PAGE_SHIFT;
        let page_cell = self.pages.get(page_idx)?;
        let page = page_cell.get_or_init(|| {
            let mut v = Vec::with_capacity(PAGE_SIZE);
            v.resize_with(PAGE_SIZE, || AtomicU64::new(DEFAULT));
            v.into_boxed_slice()
                .try_into()
                .expect("page length matches PAGE_SIZE")
        });
        Some(&page[(idx as usize) & PAGE_MASK])
    }

    #[inline]
    pub(super) fn set(&self, idx: u64, val: u64) {
        if let Some(slot) = self.get_or_init_slot(idx) {
            slot.store(val, AtomicOrdering::Release);
        }
    }
}

// ============================================================================
// Route Packing Helpers
// ============================================================================

const ROUTE_IS_SST_BIT: u64 = 1u64 << 63;
const ROUTE_STRIPE_SHIFT: u32 = 56;
const ROUTE_STRIPE_MASK: u64 = 0x7F;
const ROUTE_SEG_SHIFT: u32 = 32;
const ROUTE_SEG_MASK: u64 = 0x00FF_FFFF;

#[inline]
pub(super) const fn pack_route(is_sst: bool, stripe: u8, seg_id: u64, local_id: u32) -> u64 {
    let sst_bit = if is_sst { ROUTE_IS_SST_BIT } else { 0 };
    let stripe_bits = ((stripe as u64) & ROUTE_STRIPE_MASK) << ROUTE_STRIPE_SHIFT;
    let seg_bits = (seg_id & ROUTE_SEG_MASK) << ROUTE_SEG_SHIFT;
    sst_bit | stripe_bits | seg_bits | (local_id as u64)
}

#[inline]
pub(super) const fn unpack_route(packed: u64) -> Option<(bool, u8, u64, u32)> {
    if packed == 0 {
        return None;
    }
    let is_sst = (packed & ROUTE_IS_SST_BIT) != 0;
    let stripe = ((packed >> ROUTE_STRIPE_SHIFT) & ROUTE_STRIPE_MASK) as u8;
    let seg_id = (packed >> ROUTE_SEG_SHIFT) & ROUTE_SEG_MASK;
    let local_id = (packed & 0xFFFF_FFFF) as u32;
    Some((is_sst, stripe, seg_id, local_id))
}

#[inline]
fn mark_dirty_page(dirty: &[AtomicU64; DIRTY_PAGE_WORDS], rel_idx: u64) {
    let page_idx = (rel_idx as usize) >> PAGE_SHIFT;
    let word_idx = page_idx >> 6;
    if word_idx < DIRTY_PAGE_WORDS {
        let bit = 1u64 << (page_idx & 63);
        if (dirty[word_idx].load(AtomicOrdering::Relaxed) & bit) == 0 {
            dirty[word_idx].fetch_or(bit, AtomicOrdering::Release);
        }
    }
}

#[inline]
fn is_dirty_page(dirty: &[AtomicU64; DIRTY_PAGE_WORDS], rel_idx: u64) -> bool {
    let page_idx = (rel_idx as usize) >> PAGE_SHIFT;
    let word_idx = page_idx >> 6;
    if word_idx >= DIRTY_PAGE_WORDS {
        return true;
    }
    (dirty[word_idx].load(AtomicOrdering::Acquire) & (1u64 << (page_idx & 63))) != 0
}

#[inline]
fn range_has_dirty_page(dirty: &[AtomicU64; DIRTY_PAGE_WORDS], lo_idx: u64, hi_idx: u64) -> bool {
    if lo_idx > hi_idx {
        return false;
    }
    let p_lo = (lo_idx as usize) >> PAGE_SHIFT;
    let p_hi = ((hi_idx as usize) >> PAGE_SHIFT).min(MAX_PAGES - 1);
    let w_lo = p_lo >> 6;
    let w_hi = p_hi >> 6;
    for (w, cell) in dirty.iter().enumerate().take(w_hi + 1).skip(w_lo) {
        let bits = cell.load(AtomicOrdering::Acquire);
        if bits == 0 {
            continue;
        }
        let lo_bit = if w == w_lo { p_lo & 63 } else { 0 };
        let hi_bit = if w == w_hi { p_hi & 63 } else { 63 };
        let width = hi_bit - lo_bit + 1;
        let mask = if width == 64 {
            u64::MAX
        } else {
            ((1u64 << width) - 1) << lo_bit
        };
        if (bits & mask) != 0 {
            return true;
        }
    }
    false
}

// ============================================================================
// Epoch-Scoped MvccTables (100% Reclaimed on compact())
// ============================================================================

/// Outcome of waiting on an in-flight delete claim (`DELETE_PENDING`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DeleteWait {
    /// Winning delete committed and `visible_seq >= del_seq`.
    Committed,
    /// Winning `update_raw` rolled back its claim (`0`); caller may retry.
    Released,
}

/// Epoch-scoped MVCC metadata table pinned by each `Version`.
///
/// Surviving compacted base SSTable documents (`gid < epoch_min_gid`) resolve
/// against `base_id_map` + `base_deletes` (sized ONLY to `base_len` live docs!).
/// Documents inserted in the current epoch (`gid >= epoch_min_gid`) index
/// `rel = gid - epoch_min_gid` starting from `0` in `dyn_births`, `dyn_deletes`,
/// and `dyn_routes`.
#[derive(Debug)]
pub(super) struct MvccTables {
    pub(super) base_seg_id: u64,
    pub(super) base_id_map: IdMap,
    pub(super) base_len: u32,
    pub(super) base_has_deletes: AtomicBool,
    base_deletes: PagedAtomicU64<0>,
    base_dirty_pages: [AtomicU64; DIRTY_PAGE_WORDS],

    pub(super) epoch_min_gid: u64,
    dyn_births: PagedAtomicU64<UNBORN_SEQ>,
    dyn_deletes: PagedAtomicU64<0>,
    dyn_dirty_pages: [AtomicU64; DIRTY_PAGE_WORDS],
    dyn_routes: PagedAtomicU64<0>,

    deleted_count: AtomicU64,
}

impl MvccTables {
    /// Creates an initial epoch covering a contiguous `0..initial_base_len` base SSTable.
    pub(super) fn new_initial(initial_base_len: u64) -> Self {
        Self {
            base_seg_id: if initial_base_len > 0 { 1 } else { 0 },
            base_id_map: IdMap::Contiguous(0),
            base_len: initial_base_len as u32,
            base_has_deletes: AtomicBool::new(false),
            base_deletes: PagedAtomicU64::new(),
            base_dirty_pages: [const { AtomicU64::new(0) }; DIRTY_PAGE_WORDS],
            epoch_min_gid: initial_base_len,
            dyn_births: PagedAtomicU64::new(),
            dyn_deletes: PagedAtomicU64::new(),
            dyn_dirty_pages: [const { AtomicU64::new(0) }; DIRTY_PAGE_WORDS],
            dyn_routes: PagedAtomicU64::new(),
            deleted_count: AtomicU64::new(0),
        }
    }

    /// Creates a brand-new compact epoch after `compact()`, discarding all dead
    /// tombstones, births, and routes from previous epochs.
    pub(super) fn new_compacted(
        base_seg_id: u64,
        base_id_map: IdMap,
        base_len: u32,
        epoch_min_gid: u64,
    ) -> Self {
        Self {
            base_seg_id,
            base_id_map,
            base_len,
            base_has_deletes: AtomicBool::new(false),
            base_deletes: PagedAtomicU64::new(),
            base_dirty_pages: [const { AtomicU64::new(0) }; DIRTY_PAGE_WORDS],
            epoch_min_gid,
            dyn_births: PagedAtomicU64::new(),
            dyn_deletes: PagedAtomicU64::new(),
            dyn_dirty_pages: [const { AtomicU64::new(0) }; DIRTY_PAGE_WORDS],
            dyn_routes: PagedAtomicU64::new(),
            deleted_count: AtomicU64::new(0),
        }
    }

    #[inline]
    pub(super) fn base_has_deletes(&self) -> bool {
        self.base_has_deletes.load(AtomicOrdering::Acquire)
    }

    #[inline]
    pub(super) fn is_clean_contiguous_base(&self, global_id: u64) -> bool {
        matches!(self.base_id_map, IdMap::Contiguous(0))
            && global_id < self.base_len as u64
            && !self.base_has_deletes()
    }

    #[inline]
    pub(super) fn deleted_count(&self) -> u64 {
        self.deleted_count.load(AtomicOrdering::Acquire)
    }

    /// Returns the MVCC birth sequence of `global_id` (`0` for surviving base
    /// docs, `UNBORN_SEQ` for dead pre-compaction docs or uncommitted inserts).
    #[inline]
    pub(super) fn birth_seq(&self, global_id: u64) -> u64 {
        if global_id < self.epoch_min_gid {
            if self.base_len == 0 {
                return UNBORN_SEQ;
            }
            if self
                .base_id_map
                .global_to_local(global_id, self.base_len)
                .is_some()
            {
                0
            } else {
                UNBORN_SEQ
            }
        } else {
            self.dyn_births.get(global_id - self.epoch_min_gid)
        }
    }

    /// Returns the MVCC delete sequence of `global_id` (`0` = live,
    /// `DELETE_PENDING` = claim in flight, `1..u64::MAX` = committed delete).
    #[inline]
    pub(super) fn delete_seq(&self, global_id: u64) -> u64 {
        if global_id < self.epoch_min_gid {
            if !self.base_has_deletes() || self.base_len == 0 {
                return 0;
            }
            let Some(lid) = self.base_id_map.global_to_local(global_id, self.base_len) else {
                return 0;
            };
            let idx = lid as u64;
            if !is_dirty_page(&self.base_dirty_pages, idx) {
                return 0;
            }
            self.base_deletes.get(idx)
        } else {
            let rel = global_id - self.epoch_min_gid;
            if !is_dirty_page(&self.dyn_dirty_pages, rel) {
                return 0;
            }
            self.dyn_deletes.get(rel)
        }
    }

    #[inline]
    pub(super) fn is_deleted_at(&self, global_id: u64, snap_seq: u64) -> bool {
        let del = self.delete_seq(global_id);
        del != 0 && del <= snap_seq
    }

    /// Fast O(1) visibility check for `global_id` at `snap_seq`.
    #[inline]
    pub(super) fn is_visible_at(&self, global_id: u64, snap_seq: u64) -> bool {
        if global_id < self.epoch_min_gid {
            if self.base_len == 0 {
                return false;
            }
            let Some(lid) = self.base_id_map.global_to_local(global_id, self.base_len) else {
                return false;
            };
            if !self.base_has_deletes() {
                return true;
            }
            let idx = lid as u64;
            if !is_dirty_page(&self.base_dirty_pages, idx) {
                return true;
            }
            let del = self.base_deletes.get(idx);
            del == 0 || del > snap_seq
        } else {
            let rel = global_id - self.epoch_min_gid;
            let birth = self.dyn_births.get(rel);
            if birth > snap_seq {
                return false;
            }
            if !is_dirty_page(&self.dyn_dirty_pages, rel) {
                return true;
            }
            let del = self.dyn_deletes.get(rel);
            del == 0 || del > snap_seq
        }
    }

    /// Returns `true` if `seg` has ZERO deletes in this epoch across all its docs.
    #[inline]
    pub(super) fn segment_has_no_deletes(&self, seg: &SstSegment) -> bool {
        if self.deleted_count() == 0 {
            return true;
        }
        if seg.seg_id == self.base_seg_id && self.base_seg_id != 0 {
            return !self.base_has_deletes();
        }
        let Some((lo, hi)) = seg.gid_bounds() else {
            return true;
        };
        if hi < self.epoch_min_gid {
            return !self.base_has_deletes();
        }
        if lo >= self.epoch_min_gid {
            return !range_has_dirty_page(
                &self.dyn_dirty_pages,
                lo - self.epoch_min_gid,
                hi - self.epoch_min_gid,
            );
        }
        false
    }

    #[inline]
    pub(super) fn set_birth_committed(&self, global_id: u64, seq: u64) {
        debug_assert!(global_id >= self.epoch_min_gid);
        self.dyn_births.set(global_id - self.epoch_min_gid, seq);
    }

    #[inline]
    pub(super) fn set_route(&self, global_id: u64, packed: u64) {
        if global_id >= self.epoch_min_gid {
            self.dyn_routes.set(global_id - self.epoch_min_gid, packed);
        }
    }

    #[inline]
    pub(super) fn get_route(&self, global_id: u64) -> u64 {
        if global_id < self.epoch_min_gid {
            if self.base_seg_id == 0 || self.base_len == 0 {
                return 0;
            }
            let Some(lid) = self.base_id_map.global_to_local(global_id, self.base_len) else {
                return 0;
            };
            pack_route(true, 0x7F, self.base_seg_id, lid)
        } else {
            self.dyn_routes.get(global_id - self.epoch_min_gid)
        }
    }

    /// Atomically claims `global_id` for deletion via `CAS(0 -> DELETE_PENDING)`.
    #[inline]
    pub(super) fn try_claim_delete(&self, global_id: u64) -> bool {
        if global_id < self.epoch_min_gid {
            if self.base_len == 0 {
                return false;
            }
            let Some(lid) = self.base_id_map.global_to_local(global_id, self.base_len) else {
                return false;
            };
            let idx = lid as u64;
            let Some(slot) = self.base_deletes.get_or_init_slot(idx) else {
                return false;
            };
            if slot
                .compare_exchange(
                    0,
                    DELETE_PENDING,
                    AtomicOrdering::AcqRel,
                    AtomicOrdering::Acquire,
                )
                .is_ok()
            {
                mark_dirty_page(&self.base_dirty_pages, idx);
                self.base_has_deletes.store(true, AtomicOrdering::Release);
                true
            } else {
                false
            }
        } else {
            let rel = global_id - self.epoch_min_gid;
            let Some(slot) = self.dyn_deletes.get_or_init_slot(rel) else {
                return false;
            };
            if slot
                .compare_exchange(
                    0,
                    DELETE_PENDING,
                    AtomicOrdering::AcqRel,
                    AtomicOrdering::Acquire,
                )
                .is_ok()
            {
                mark_dirty_page(&self.dyn_dirty_pages, rel);
                true
            } else {
                false
            }
        }
    }

    /// Commits a previously claimed delete at `seq`.
    #[inline]
    pub(super) fn set_delete_committed(&self, global_id: u64, seq: u64) {
        if global_id < self.epoch_min_gid {
            if let Some(lid) = self.base_id_map.global_to_local(global_id, self.base_len) {
                let idx = lid as u64;
                mark_dirty_page(&self.base_dirty_pages, idx);
                self.base_has_deletes.store(true, AtomicOrdering::Release);
                self.base_deletes.set(idx, seq);
                self.deleted_count.fetch_add(1, AtomicOrdering::Release);
            }
        } else {
            let rel = global_id - self.epoch_min_gid;
            mark_dirty_page(&self.dyn_dirty_pages, rel);
            self.dyn_deletes.set(rel, seq);
            self.deleted_count.fetch_add(1, AtomicOrdering::Release);
        }
    }

    /// Sets a base-table delete directly by `local_id` during compaction handoff.
    #[inline]
    pub(super) fn copy_base_delete(&self, local_id: u32, seq: u64) {
        let idx = local_id as u64;
        mark_dirty_page(&self.base_dirty_pages, idx);
        self.base_has_deletes.store(true, AtomicOrdering::Release);
        self.base_deletes.set(idx, seq);
        self.deleted_count.fetch_add(1, AtomicOrdering::Release);
    }

    /// Releases an uncommitted `DELETE_PENDING` claim after a failed `update_raw`
    /// type check, restoring `global_id` cleanly to live (`0`).
    #[inline]
    pub(super) fn release_delete_claim(&self, global_id: u64) {
        let slot = if global_id < self.epoch_min_gid {
            let Some(lid) = self.base_id_map.global_to_local(global_id, self.base_len) else {
                return;
            };
            self.base_deletes.get_or_init_slot(lid as u64)
        } else {
            self.dyn_deletes
                .get_or_init_slot(global_id - self.epoch_min_gid)
        };
        if let Some(slot) = slot {
            let _ = slot.compare_exchange(
                DELETE_PENDING,
                0,
                AtomicOrdering::AcqRel,
                AtomicOrdering::Acquire,
            );
        }
    }

    /// Spins until a winning concurrent delete finishes publishing both
    /// `delete_seq != DELETE_PENDING` and `visible_seq >= delete_seq`, OR until
    /// an `update_raw` releases its claim back to `0`.
    #[inline]
    pub(super) fn wait_for_delete_settled(
        &self,
        global_id: u64,
        visible_seq: &AtomicU64,
    ) -> DeleteWait {
        loop {
            let del = self.delete_seq(global_id);
            if del == 0 {
                return DeleteWait::Released;
            }
            if del == DELETE_PENDING {
                std::hint::spin_loop();
                continue;
            }
            if visible_seq.load(AtomicOrdering::Acquire) >= del {
                return DeleteWait::Committed;
            }
            std::hint::spin_loop();
        }
    }
}


pub(super) use super::segments::{
    ActiveStripes, IdMap, MemSegment, SstSegment, Version, build_empty_index,
    field_type_from_atomic, field_type_to_tag, is_doc_visible_at,
    lookup_doc_raw_in_version, lookup_doc_str_in_version,
};
