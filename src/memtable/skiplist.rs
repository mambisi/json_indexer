//! Lock-free-read paged-arena [`SkipList`] with deterministic xorshift64 towers.
//!
//! # Arena Stability Without `unsafe`
//!
//! Each node lives inside a fixed-size page (`[OnceLock<SkipNode<K>>; SKIPLIST_PAGE_SIZE]`)
//! stored in a fixed-size directory (`Box<[OnceLock<SkipPage<K>>; SKIPLIST_MAX_PAGES]>`).
//! Pages are lazily allocated on first use and **never move or reallocate**, so readers
//! follow 1-based `u32` handles via [`Ordering::Acquire`] loads with zero locks while a
//! single writer publishes new nodes bottom-up via [`Ordering::Release`].

use std::cmp::Ordering as CmpOrdering;
use std::iter::FusedIterator;
use std::sync::atomic::{AtomicU32, AtomicUsize, Ordering};
use std::sync::{Mutex, OnceLock};

use crate::error::{Error, Result};
use crate::format::{contains_bytes_swar, glob_match, glob_match_ci, prefix8};

/// Maximum probabilistic tower height in a [`SkipList`], matching LevelDB's `kMaxHeight = 12`.
///
/// With branching factor 4, 12 levels comfortably index $4^{12} = 16{,}777{,}216$ entries.
pub const SKIPLIST_MAX_HEIGHT: usize = 12;

/// Number of node slots per fixed-size arena page (`1 << 10 = 1024`).
pub const SKIPLIST_PAGE_SIZE: usize = 1024;

/// Bit shift corresponding to [`SKIPLIST_PAGE_SIZE`].
pub(crate) const SKIPLIST_PAGE_BITS: usize = 10;

/// Bitmask for indexing within a single arena page.
pub(crate) const SKIPLIST_PAGE_MASK: usize = SKIPLIST_PAGE_SIZE - 1;

/// Maximum number of arena pages in a single [`SkipList`].
pub const SKIPLIST_MAX_PAGES: usize = 2048;

/// Maximum number of entries supported by a single [`SkipList`] (`2,097,152`).
pub const SKIPLIST_MAX_NODES: usize = SKIPLIST_PAGE_SIZE * SKIPLIST_MAX_PAGES;

/// Sentinel node handle representing "no next node" (null link).
pub(crate) const NONE_NODE: u32 = 0;

/// Maximum ASCII alphabetic prefix characters expanded into case-variant `prefix8`
/// branches for accelerated `ILIKE` seeks (`2^4 = 16` branches).
const ILIKE_MAX_ALPHA_BRANCH_BITS: usize = 4;

/// Allocates a heap-resident `Box<[T; N]>` directly via `Vec` without placing `[T; N]` on the stack.
pub(crate) fn alloc_boxed_array<T, const N: usize>(mut init: impl FnMut() -> T) -> Box<[T; N]> {
    let mut vec = Vec::with_capacity(N);
    for _ in 0..N {
        vec.push(init());
    }
    vec.into_boxed_slice()
        .try_into()
        .ok()
        .expect("Vec length matches const array length")
}

// ============================================================================
// StringKey (Inline prefix8 + Owned Payload)
// ============================================================================

/// Inline-prefixed UTF-8 string key stored inside a string [`SkipList`].
///
/// Caches the big-endian 8-byte [`prefix8`] tag inline so most comparisons during
/// SkipList traversal resolve from a single `u64` integer compare without chasing
/// the heap-allocated `Box<str>` pointer unless two keys share an 8-byte prefix.
#[derive(Debug, Clone, Eq)]
pub struct StringKey {
    prefix: u64,
    value: Box<str>,
}

impl StringKey {
    /// Creates a new `StringKey` by computing its big-endian [`prefix8`] tag
    /// and storing its UTF-8 bytes.
    #[inline]
    pub fn new(s: &str) -> Self {
        Self {
            prefix: prefix8(s.as_bytes()),
            value: s.into(),
        }
    }

    /// Returns the full UTF-8 string slice.
    #[inline]
    pub fn as_str(&self) -> &str {
        &self.value
    }

    /// Compares this key against a borrowed `(other_prefix, other)` string
    /// without allocating a temporary `StringKey`.
    #[inline]
    pub fn cmp_str(&self, other_prefix: u64, other: &str) -> CmpOrdering {
        self.prefix
            .cmp(&other_prefix)
            .then_with(|| self.value.as_bytes().cmp(other.as_bytes()))
    }
}

impl PartialEq for StringKey {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.prefix == other.prefix && self.value == other.value
    }
}

impl PartialOrd for StringKey {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for StringKey {
    #[inline]
    fn cmp(&self, other: &Self) -> CmpOrdering {
        self.prefix
            .cmp(&other.prefix)
            .then_with(|| self.value.as_bytes().cmp(other.value.as_bytes()))
    }
}

// ============================================================================
// Lock-Free-Read Paged-Arena SkipList
// ============================================================================

/// A single immutable-key node stored inside a [`SkipList`] arena page.
#[derive(Debug)]
pub(crate) struct SkipNode<K> {
    pub(crate) key: K,
    pub(crate) doc_id: u32,
    pub(crate) next: [AtomicU32; SKIPLIST_MAX_HEIGHT],
}

/// Fixed-size arena page holding [`SKIPLIST_PAGE_SIZE`] lazily initialized nodes.
type SkipPage<K> = Box<[OnceLock<SkipNode<K>>; SKIPLIST_PAGE_SIZE]>;

/// Writer-private mutable state protected by [`SkipList::writer`].
#[derive(Debug)]
struct SkipWriterState {
    next_slot: u32,
    max_height: usize,
    rng_state: u64,
}

impl SkipWriterState {
    fn new() -> Self {
        Self {
            next_slot: 0,
            max_height: 1,
            rng_state: 0x9E37_79B9_7F4A_7C15,
        }
    }

    #[inline]
    fn next_u64(&mut self) -> u64 {
        let mut x = self.rng_state;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.rng_state = x;
        x
    }

    /// Samples a probabilistic tower height in `1..=SKIPLIST_MAX_HEIGHT` with
    /// branching factor 4 (`P(height >= k) = (1/4)^(k - 1)`).
    #[inline]
    fn random_height(&mut self) -> usize {
        let mut height = 1usize;
        while height < SKIPLIST_MAX_HEIGHT && (self.next_u64() & 3) == 0 {
            height += 1;
        }
        height
    }
}

/// Pure-`std`, zero-`unsafe`, lock-free-read paged-arena SkipList storing
/// `(key, doc_id)` entries sorted in strictly ascending `(K, u32)` order.
#[derive(Debug)]
pub struct SkipList<K> {
    head: [AtomicU32; SKIPLIST_MAX_HEIGHT],
    max_height: AtomicU32,
    len: AtomicUsize,
    pages: Box<[OnceLock<SkipPage<K>>; SKIPLIST_MAX_PAGES]>,
    writer: Mutex<SkipWriterState>,
}

impl<K: Ord> Default for SkipList<K> {
    fn default() -> Self {
        Self::new()
    }
}

impl<K: Ord> SkipList<K> {
    /// Creates an empty [`SkipList`] without allocating any node pages until
    /// the first insertion.
    pub fn new() -> Self {
        Self {
            head: [const { AtomicU32::new(NONE_NODE) }; SKIPLIST_MAX_HEIGHT],
            max_height: AtomicU32::new(1),
            len: AtomicUsize::new(0),
            pages: alloc_boxed_array(OnceLock::new),
            writer: Mutex::new(SkipWriterState::new()),
        }
    }

    /// Returns the number of entries published in this `SkipList` (lock-free).
    #[inline]
    pub fn len(&self) -> usize {
        self.len.load(Ordering::Acquire)
    }

    /// Returns `true` if the `SkipList` contains no published entries (lock-free).
    #[cfg(test)]
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the current maximum probabilistic tower height (`1..=SKIPLIST_MAX_HEIGHT`).
    #[cfg(test)]
    #[inline]
    pub fn max_height(&self) -> usize {
        self.max_height.load(Ordering::Acquire) as usize
    }

    /// Resolves a non-null 1-based `node_id` to its immutable [`SkipNode`].
    #[inline]
    pub(crate) fn get_node(&self, node_id: u32) -> &SkipNode<K> {
        debug_assert!(node_id != NONE_NODE);
        let slot = (node_id - 1) as usize;
        let page_idx = slot >> SKIPLIST_PAGE_BITS;
        let in_page = slot & SKIPLIST_PAGE_MASK;
        self.pages[page_idx]
            .get()
            .expect("SkipList arena page initialized before publish")[in_page]
            .get()
            .expect("SkipList arena node initialized before publish")
    }

    #[inline]
    fn next_at(&self, cur: u32, lvl: usize, order: Ordering) -> u32 {
        if cur == NONE_NODE {
            self.head[lvl].load(order)
        } else {
            self.get_node(cur).next[lvl].load(order)
        }
    }

    #[inline]
    fn set_next_at(&self, cur: u32, lvl: usize, new_next: u32, order: Ordering) {
        if cur == NONE_NODE {
            self.head[lvl].store(new_next, order);
        } else {
            self.get_node(cur).next[lvl].store(new_next, order);
        }
    }

    /// Inserts `(key, doc_id)` in ascending `(key, doc_id)` order.
    ///
    /// Returns `Ok(true)` if newly inserted, `Ok(false)` if exact `(key, doc_id)`
    /// already existed (preserving deduplication), or [`Error::CapacityExceeded`]
    /// if the paged arena is full.
    pub fn insert(&self, key: K, doc_id: u32) -> Result<bool> {
        let mut state = self.writer.lock().unwrap_or_else(|e| e.into_inner());

        let mut prev = [NONE_NODE; SKIPLIST_MAX_HEIGHT];
        let mut succ = [NONE_NODE; SKIPLIST_MAX_HEIGHT];

        let cur_max_h = state.max_height;
        let mut cur = NONE_NODE;
        for lvl in (0..cur_max_h).rev() {
            loop {
                let next_id = self.next_at(cur, lvl, Ordering::Relaxed);
                if next_id == NONE_NODE {
                    prev[lvl] = cur;
                    succ[lvl] = NONE_NODE;
                    break;
                }
                let node = self.get_node(next_id);
                match node.key.cmp(&key).then_with(|| node.doc_id.cmp(&doc_id)) {
                    CmpOrdering::Less => cur = next_id,
                    CmpOrdering::Equal => return Ok(false),
                    CmpOrdering::Greater => {
                        prev[lvl] = cur;
                        succ[lvl] = next_id;
                        break;
                    }
                }
            }
        }

        let slot = state.next_slot as usize;
        if slot >= SKIPLIST_MAX_NODES {
            return Err(Error::CapacityExceeded(format!(
                "SkipList arena capacity exceeded ({SKIPLIST_MAX_NODES} nodes)"
            )));
        }

        let height = state.random_height();
        let node_id = (slot + 1) as u32;
        state.next_slot += 1;

        let next_links = [const { AtomicU32::new(NONE_NODE) }; SKIPLIST_MAX_HEIGHT];
        for lvl in 0..height {
            next_links[lvl].store(succ[lvl], Ordering::Relaxed);
        }

        let page_idx = slot >> SKIPLIST_PAGE_BITS;
        let in_page = slot & SKIPLIST_PAGE_MASK;
        let page = self.pages[page_idx].get_or_init(|| alloc_boxed_array(OnceLock::new));
        let _ = page[in_page].set(SkipNode {
            key,
            doc_id,
            next: next_links,
        });

        for (lvl, &pred_id) in prev.iter().enumerate().take(height) {
            self.set_next_at(pred_id, lvl, node_id, Ordering::Release);
        }

        if height > state.max_height {
            state.max_height = height;
            self.max_height.store(height as u32, Ordering::Release);
        }

        self.len.fetch_add(1, Ordering::Release);
        Ok(true)
    }

    /// Returns the smallest `(&K, doc_id)` entry in $O(1)$ time (lock-free).
    #[cfg(test)]
    #[inline]
    pub fn min_entry(&self) -> Option<(&K, u32)> {
        let first = self.head[0].load(Ordering::Acquire);
        if first == NONE_NODE {
            return None;
        }
        let node = self.get_node(first);
        Some((&node.key, node.doc_id))
    }

    /// Returns the largest `(&K, doc_id)` entry in $O(\log N)$ expected time (lock-free).
    #[cfg(test)]
    pub fn max_entry(&self) -> Option<(&K, u32)> {
        let mut lvl = (self.max_height.load(Ordering::Acquire) as usize).saturating_sub(1);
        let mut cur = NONE_NODE;
        loop {
            let next_id = self.next_at(cur, lvl, Ordering::Acquire);
            if next_id != NONE_NODE {
                cur = next_id;
                continue;
            }
            if lvl == 0 {
                break;
            }
            lvl -= 1;
        }
        if cur == NONE_NODE {
            None
        } else {
            let node = self.get_node(cur);
            Some((&node.key, node.doc_id))
        }
    }

    /// Lock-free membership test for an exact `(key, doc_id)` pair.
    #[cfg(test)]
    pub fn contains(&self, key: &K, doc_id: u32) -> bool {
        let mut lvl = (self.max_height.load(Ordering::Acquire) as usize).saturating_sub(1);
        let mut cur = NONE_NODE;
        loop {
            let next_id = self.next_at(cur, lvl, Ordering::Acquire);
            if next_id != NONE_NODE {
                let node = self.get_node(next_id);
                match node.key.cmp(key).then_with(|| node.doc_id.cmp(&doc_id)) {
                    CmpOrdering::Less => {
                        cur = next_id;
                        continue;
                    }
                    CmpOrdering::Equal => return true,
                    CmpOrdering::Greater => {}
                }
            }
            if lvl == 0 {
                return false;
            }
            lvl -= 1;
        }
    }

    /// Lock-free lower-bound seek returning the first node ID with `node.key >= target`.
    #[inline]
    pub(crate) fn find_ge_by(&self, mut cmp_key: impl FnMut(&K) -> CmpOrdering) -> u32 {
        let mut lvl = (self.max_height.load(Ordering::Acquire) as usize).saturating_sub(1);
        let mut cur = NONE_NODE;
        loop {
            let next_id = self.next_at(cur, lvl, Ordering::Acquire);
            if next_id != NONE_NODE {
                let node = self.get_node(next_id);
                if cmp_key(&node.key) == CmpOrdering::Less {
                    cur = next_id;
                    continue;
                }
            }
            if lvl == 0 {
                return next_id;
            }
            lvl -= 1;
        }
    }

    /// Lock-free upper-bound seek returning the first node ID with `node.key > target`.
    #[inline]
    pub(crate) fn find_gt_by(&self, mut cmp_key: impl FnMut(&K) -> CmpOrdering) -> u32 {
        let mut lvl = (self.max_height.load(Ordering::Acquire) as usize).saturating_sub(1);
        let mut cur = NONE_NODE;
        loop {
            let next_id = self.next_at(cur, lvl, Ordering::Acquire);
            if next_id != NONE_NODE {
                let node = self.get_node(next_id);
                if cmp_key(&node.key) != CmpOrdering::Greater {
                    cur = next_id;
                    continue;
                }
            }
            if lvl == 0 {
                return next_id;
            }
            lvl -= 1;
        }
    }

    /// Lock-free keyset seek returning the first node strictly after `(target_key, after_doc_id)`
    /// in ascending `(key ASC, doc_id ASC)` order.
    #[cfg(test)]
    pub(crate) fn find_after_keyset_asc(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        after_doc_id: u32,
    ) -> u32 {
        let mut lvl = (self.max_height.load(Ordering::Acquire) as usize).saturating_sub(1);
        let mut cur = NONE_NODE;
        loop {
            let next_id = self.next_at(cur, lvl, Ordering::Acquire);
            if next_id != NONE_NODE {
                let node = self.get_node(next_id);
                let ord = cmp_key(&node.key).then_with(|| node.doc_id.cmp(&after_doc_id));
                if ord != CmpOrdering::Greater {
                    cur = next_id;
                    continue;
                }
            }
            if lvl == 0 {
                return next_id;
            }
            lvl -= 1;
        }
    }

    /// Returns a lock-free iterator walking level 0 in ascending `(key, doc_id)` order.
    #[inline]
    pub fn iter(&self) -> SkipListIter<'_, K> {
        SkipListIter {
            list: self,
            cur: self.head[0].load(Ordering::Acquire),
        }
    }

    /// Lock-free visitor yielding all entries strictly after `(target, after_doc_id)`
    /// in ascending `(key ASC, doc_id ASC)` order (for $O(\log N)$ keyset pagination).
    #[cfg(test)]
    pub fn for_each_from_keyset_asc(
        &self,
        cmp_key: impl FnMut(&K) -> CmpOrdering,
        after_doc_id: u32,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.find_after_keyset_asc(cmp_key, after_doc_id);
        while id != NONE_NODE {
            let node = self.get_node(id);
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free visitor for entries matching `cmp_key(&node.key) == Equal`.
    pub fn for_each_eq_by(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.find_ge_by(&mut cmp_key);
        while id != NONE_NODE {
            let node = self.get_node(id);
            if cmp_key(&node.key) != CmpOrdering::Equal {
                break;
            }
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free visitor for entries where `cmp_key(&node.key) != Equal` (`NE` index complement).
    ///
    /// Emits the `< target` prefix, jumps past the equal run via $O(\log N)$ upper-bound
    /// seek, and emits the `> target` suffix without scanning the excluded equal run.
    pub fn for_each_ne_by(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.head[0].load(Ordering::Acquire);
        while id != NONE_NODE {
            let node = self.get_node(id);
            if cmp_key(&node.key) != CmpOrdering::Less {
                break;
            }
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
        let mut id = self.find_gt_by(&mut cmp_key);
        while id != NONE_NODE {
            let node = self.get_node(id);
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free visitor for entries matching `cmp_key(&node.key) == Less`.
    pub fn for_each_lt_by(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.head[0].load(Ordering::Acquire);
        while id != NONE_NODE {
            let node = self.get_node(id);
            if cmp_key(&node.key) != CmpOrdering::Less {
                break;
            }
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free visitor for entries matching `cmp_key(&node.key) <= Equal`.
    pub fn for_each_lte_by(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.head[0].load(Ordering::Acquire);
        while id != NONE_NODE {
            let node = self.get_node(id);
            if cmp_key(&node.key) == CmpOrdering::Greater {
                break;
            }
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free visitor for entries matching `cmp_key(&node.key) == Greater`.
    pub fn for_each_gt_by(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.find_gt_by(&mut cmp_key);
        while id != NONE_NODE {
            let node = self.get_node(id);
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free visitor for entries matching `cmp_key(&node.key) >= Equal`.
    pub fn for_each_gte_by(
        &self,
        mut cmp_key: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.find_ge_by(&mut cmp_key);
        while id != NONE_NODE {
            let node = self.get_node(id);
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free inclusive range visitor (`low <= key <= high`).
    pub fn for_each_between_by(
        &self,
        mut cmp_low: impl FnMut(&K) -> CmpOrdering,
        mut cmp_high: impl FnMut(&K) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut id = self.find_ge_by(&mut cmp_low);
        while id != NONE_NODE {
            let node = self.get_node(id);
            if cmp_high(&node.key) == CmpOrdering::Greater {
                break;
            }
            f(&node.key, node.doc_id);
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free multi-key `IN` visitor given strictly sorted, deduplicated `targets`.
    ///
    /// Uses $O(\log N)$ SkipList lower-bound seeks per target key, emitting matching
    /// entries in ascending `(key, doc_id)` order.
    pub fn for_each_in_sorted_by<T>(
        &self,
        targets: &[T],
        cmp_key: impl Fn(&K, &T) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        for target in targets {
            let mut id = self.find_ge_by(|k| cmp_key(k, target));
            while id != NONE_NODE {
                let node = self.get_node(id);
                if cmp_key(&node.key, target) != CmpOrdering::Equal {
                    break;
                }
                f(&node.key, node.doc_id);
                id = node.next[0].load(Ordering::Acquire);
            }
        }
    }

    /// Lock-free multi-key `NOT IN` complement visitor given strictly sorted,
    /// deduplicated `targets`, walking level 0 in a single linear merge pass.
    pub fn for_each_not_in_sorted_by<T>(
        &self,
        targets: &[T],
        cmp_key: impl Fn(&K, &T) -> CmpOrdering,
        mut f: impl FnMut(&K, u32),
    ) {
        let mut ti = 0usize;
        let mut id = self.head[0].load(Ordering::Acquire);
        while id != NONE_NODE {
            let node = self.get_node(id);
            while ti < targets.len() && cmp_key(&node.key, &targets[ti]) == CmpOrdering::Greater {
                ti += 1;
            }
            let excluded = ti < targets.len() && cmp_key(&node.key, &targets[ti]) == CmpOrdering::Equal;
            if !excluded {
                f(&node.key, node.doc_id);
            }
            id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free equality lookup returning all `doc_id`s with `key == target`.
    #[cfg(test)]
    pub fn eq(&self, target: &K) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_eq_by(|k| k.cmp(target), |_, id| out.push(id));
        out
    }

    /// Lock-free inequality lookup returning all `doc_id`s with `key != target`.
    #[cfg(test)]
    pub fn ne(&self, target: &K) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_ne_by(|k| k.cmp(target), |_, id| out.push(id));
        out
    }

    /// Lock-free range lookup returning all `doc_id`s with `key < target`.
    #[cfg(test)]
    pub fn lt(&self, target: &K) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_lt_by(|k| k.cmp(target), |_, id| out.push(id));
        out
    }

    /// Lock-free range lookup returning all `doc_id`s with `key <= target`.
    #[cfg(test)]
    pub fn lte(&self, target: &K) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_lte_by(|k| k.cmp(target), |_, id| out.push(id));
        out
    }

    /// Lock-free range lookup returning all `doc_id`s with `key > target`.
    #[cfg(test)]
    pub fn gt(&self, target: &K) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_gt_by(|k| k.cmp(target), |_, id| out.push(id));
        out
    }

    /// Lock-free range lookup returning all `doc_id`s with `key >= target`.
    #[cfg(test)]
    pub fn gte(&self, target: &K) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_gte_by(|k| k.cmp(target), |_, id| out.push(id));
        out
    }

    /// Lock-free inclusive range lookup returning all `doc_id`s with `low <= key <= high`.
    #[cfg(test)]
    pub fn between(&self, low: &K, high: &K) -> Vec<u32> {
        if low > high {
            return Vec::new();
        }
        let mut out = Vec::new();
        self.for_each_between_by(|k| k.cmp(low), |k| k.cmp(high), |_, id| out.push(id));
        out
    }
}

// ============================================================================
// String-Specialized SkipList Queries (LIKE, ILIKE, CONTAINS)
// ============================================================================

impl SkipList<StringKey> {
    /// Lock-free case-sensitive glob (`*` / `?`) visitor with $O(\log N)$ `prefix8` narrowing.
    pub fn for_each_like(&self, pattern: &str, mut f: impl FnMut(&StringKey, u32)) {
        let bytes = pattern.as_bytes();
        let first_wild = bytes.iter().position(|&b| b == b'*' || b == b'?');

        match first_wild {
            None => {
                let p8 = prefix8(bytes);
                self.for_each_eq_by(|k| k.cmp_str(p8, pattern), f);
            }
            Some(0) => {
                let match_all = bytes.iter().all(|&b| b == b'*');
                for (key, id) in self.iter() {
                    if match_all || glob_match(pattern, key.as_str()) {
                        f(key, id);
                    }
                }
            }
            Some(idx) => {
                let prefix = &pattern[..idx];
                let pure_prefix_glob = bytes[idx..].iter().all(|&b| b == b'*');
                let pref_bytes = prefix.as_bytes();
                let pref_p8 = prefix8(pref_bytes);
                let mut node_id = self.find_ge_by(|k| k.cmp_str(pref_p8, prefix));

                // Fast path: for pure `prefix*` globs with 1..=8-byte prefix ending
                // in a non-NUL byte, masked `prefix8` equality is exact and avoids
                // dereferencing every `Box<str>` payload in the SkipList walk.
                if pure_prefix_glob && pref_bytes.len() <= 8 && pref_bytes[pref_bytes.len() - 1] != 0
                {
                    let mask = u64::MAX << ((8 - pref_bytes.len()) * 8);
                    while node_id != NONE_NODE {
                        let node = self.get_node(node_id);
                        if (node.key.prefix & mask) != pref_p8 {
                            break;
                        }
                        f(&node.key, node.doc_id);
                        node_id = node.next[0].load(Ordering::Acquire);
                    }
                } else {
                    while node_id != NONE_NODE {
                        let node = self.get_node(node_id);
                        let s = node.key.as_str();
                        if !s.starts_with(prefix) {
                            break;
                        }
                        if pure_prefix_glob || glob_match(pattern, s) {
                            f(&node.key, node.doc_id);
                        }
                        node_id = node.next[0].load(Ordering::Acquire);
                    }
                }
            }
        }
    }

    /// Lock-free case-insensitive glob (`ILIKE`) visitor using multi-branch ASCII
    /// `prefix8` seeks (up to 16 case-variant prefixes) with zero extra index storage.
    pub fn for_each_ilike(&self, pattern: &str, mut f: impl FnMut(&StringKey, u32)) {
        let bytes = pattern.as_bytes();
        let first_wild = bytes.iter().position(|&b| b == b'*' || b == b'?');

        if matches!(first_wild, Some(0)) {
            let match_all = bytes.iter().all(|&b| b == b'*');
            for (key, id) in self.iter() {
                if match_all || glob_match_ci(pattern, key.as_str()) {
                    f(key, id);
                }
            }
            return;
        }

        let lit_end = first_wild.unwrap_or(bytes.len());
        let literal = &pattern[..lit_end];

        // Extract leading pure-ASCII prefix for multi-branch case-variant seeks.
        // Stop before `'k'`/`'i'` at position > 0 because Unicode characters
        // (`K` U+212A, `İ` U+0130) fold to ASCII `'k'`/`'i'` with non-ASCII bytes.
        let mut ascii_end = 0usize;
        let mut alpha_positions = [0usize; ILIKE_MAX_ALPHA_BRANCH_BITS];
        let mut alpha_count = 0usize;
        for (i, &b) in literal.as_bytes().iter().enumerate() {
            if !b.is_ascii() {
                break;
            }
            if i > 0 && matches!(b.to_ascii_lowercase(), b'k' | b'i') {
                break;
            }
            if b.is_ascii_alphabetic() {
                if alpha_count == ILIKE_MAX_ALPHA_BRANCH_BITS {
                    break;
                }
                alpha_positions[alpha_count] = i;
                alpha_count += 1;
            }
            ascii_end = i + 1;
            if ascii_end == 8 {
                break;
            }
        }

        if ascii_end == 0 {
            for (key, id) in self.iter() {
                if glob_match_ci(pattern, key.as_str()) {
                    f(key, id);
                }
            }
            return;
        }

        let base = &literal.as_bytes()[..ascii_end];
        let branch_count = 1usize << alpha_count;
        let mut buf = [0u8; 8];
        buf[..ascii_end].copy_from_slice(base);

        for mask in 0..branch_count {
            for (bit, &pos) in alpha_positions.iter().enumerate().take(alpha_count) {
                let lower = base[pos].to_ascii_lowercase();
                buf[pos] = if (mask & (1 << bit)) != 0 {
                    lower.to_ascii_uppercase()
                } else {
                    lower
                };
            }
            let branch_str =
                std::str::from_utf8(&buf[..ascii_end]).expect("ASCII case-variant prefix is UTF-8");
            let p8 = prefix8(&buf[..ascii_end]);
            let mut node_id = self.find_ge_by(|k| k.cmp_str(p8, branch_str));
            while node_id != NONE_NODE {
                let node = self.get_node(node_id);
                let s = node.key.as_str();
                if !s.starts_with(branch_str) {
                    break;
                }
                if glob_match_ci(pattern, s) {
                    f(&node.key, node.doc_id);
                }
                node_id = node.next[0].load(Ordering::Acquire);
            }
        }

        // Also scan strings starting with a non-ASCII UTF-8 byte (>= 0x80) so
        // Unicode case-folding equivalents (e.g., Kelvin sign 'K' U+212A -> 'k')
        // are never missed. Zero loop iterations on pure-ASCII columns.
        const NON_ASCII_PREFIX_START: u64 = 0x8000_0000_0000_0000;
        let mut node_id = self.find_ge_by(|k| k.prefix.cmp(&NON_ASCII_PREFIX_START));
        while node_id != NONE_NODE {
            let node = self.get_node(node_id);
            if glob_match_ci(pattern, node.key.as_str()) {
                f(&node.key, node.doc_id);
            }
            node_id = node.next[0].load(Ordering::Acquire);
        }
    }

    /// Lock-free case-sensitive substring (`CONTAINS`) visitor with $O(1)$ length
    /// pre-filtering and SWAR byte matching ([`contains_bytes_swar`]).
    pub fn for_each_contains(&self, needle: &str, mut f: impl FnMut(&StringKey, u32)) {
        let nb = needle.as_bytes();
        if nb.is_empty() {
            for (key, id) in self.iter() {
                f(key, id);
            }
            return;
        }
        let nlen = nb.len();
        for (key, id) in self.iter() {
            let hb = key.as_str().as_bytes();
            if hb.len() >= nlen && contains_bytes_swar(hb, nb) {
                f(key, id);
            }
        }
    }
}

/// Lock-free forward iterator over level 0 of a [`SkipList`], yielding `(&K, u32)`
/// pairs in strictly ascending `(key, doc_id)` order.
#[derive(Debug)]
pub struct SkipListIter<'a, K> {
    list: &'a SkipList<K>,
    cur: u32,
}

impl<K> Clone for SkipListIter<'_, K> {
    fn clone(&self) -> Self {
        Self {
            list: self.list,
            cur: self.cur,
        }
    }
}

impl<'a, K: Ord> Iterator for SkipListIter<'a, K> {
    type Item = (&'a K, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.cur == NONE_NODE {
            return None;
        }
        let node = self.list.get_node(self.cur);
        self.cur = node.next[0].load(Ordering::Acquire);
        Some((&node.key, node.doc_id))
    }
}

impl<K: Ord> FusedIterator for SkipListIter<'_, K> {}
