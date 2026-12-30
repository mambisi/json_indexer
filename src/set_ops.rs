//! Shared posting-list set operations and compact membership bitsets.
//!
//! Used symmetrically by both the static SSTable query engine (`crate::query`)
//! and the concurrent LSM/MVCC query engine (`crate::concurrent`), eliminating
//! duplicated posting-list merge and bitset logic across the crate.

use std::cmp::Ordering;

/// Maximum document count handled by the 4 KiB [`StackBitset`] (`512 * 64`).
pub(crate) const STACK_BITSET_MAX_DOCS: u32 = 32_768;

/// Intersects two sorted, deduplicated posting lists (`a ∩ b`).
///
/// Uses a linear **two-pointer merge** ($O(|a| + |b|)$) for balanced lists and
/// switches to **galloping (exponential) search** ($O(|small| \cdot \log(|large|/|small|))$)
/// when one list is at least 16x larger than the other.
pub(crate) fn intersect_sorted<T: Copy + Ord>(a: &[T], b: &[T]) -> Vec<T> {
    if a.is_empty() || b.is_empty() {
        return Vec::new();
    }
    let (small, large) = if a.len() <= b.len() { (a, b) } else { (b, a) };

    if small.len().saturating_mul(16) < large.len() {
        let mut out = Vec::with_capacity(small.len());
        let mut lo = 0usize;
        for &target in small {
            if lo >= large.len() {
                break;
            }
            let mut step = 1usize;
            while lo + step < large.len() && large[lo + step] < target {
                lo += step;
                step <<= 1;
            }
            let hi = lo.saturating_add(step).saturating_add(1).min(large.len());
            match large[lo..hi].binary_search(&target) {
                Ok(off) => {
                    out.push(target);
                    lo = lo + off + 1;
                }
                Err(off) => {
                    lo += off;
                }
            }
        }
        return out;
    }

    let mut out = Vec::with_capacity(small.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            Ordering::Less => i += 1,
            Ordering::Greater => j += 1,
            Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out
}

/// Unions two sorted, deduplicated posting lists (`a ∪ b`) in $O(|a| + |b|)$
/// time with automatic deduplication.
pub(crate) fn union_sorted<T: Copy + Ord>(a: &[T], b: &[T]) -> Vec<T> {
    if a.is_empty() {
        return b.to_vec();
    }
    if b.is_empty() {
        return a.to_vec();
    }
    let mut out = Vec::with_capacity(a.len() + b.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            Ordering::Greater => {
                out.push(b[j]);
                j += 1;
            }
            Ordering::Equal => {
                out.push(a[i]);
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out.extend_from_slice(&b[j..]);
    out
}

/// Computes the sorted set difference (`a \ b`) of two sorted, deduplicated
/// posting lists.
///
/// Uses a two-pointer scan for balanced inputs and galloping binary search when
/// `b` is at least 16x larger than `a`.
pub(crate) fn difference_sorted<T: Copy + Ord>(a: &[T], b: &[T]) -> Vec<T> {
    if a.is_empty() {
        return Vec::new();
    }
    if b.is_empty() {
        return a.to_vec();
    }
    if a.len().saturating_mul(16) < b.len() {
        let mut out = Vec::with_capacity(a.len());
        let mut lo = 0usize;
        for &target in a {
            if lo >= b.len() {
                out.push(target);
                continue;
            }
            let mut step = 1usize;
            while lo + step < b.len() && b[lo + step] < target {
                lo += step;
                step <<= 1;
            }
            let hi = lo.saturating_add(step).saturating_add(1).min(b.len());
            match b[lo..hi].binary_search(&target) {
                Ok(off) => {
                    lo = lo + off + 1;
                }
                Err(off) => {
                    out.push(target);
                    lo += off;
                }
            }
        }
        return out;
    }

    let mut out = Vec::with_capacity(a.len());
    let (mut i, mut j) = (0usize, 0usize);
    while i < a.len() && j < b.len() {
        match a[i].cmp(&b[j]) {
            Ordering::Less => {
                out.push(a[i]);
                i += 1;
            }
            Ordering::Greater => {
                j += 1;
            }
            Ordering::Equal => {
                i += 1;
                j += 1;
            }
        }
    }
    out.extend_from_slice(&a[i..]);
    out
}

/// Returns all `doc_id`s in `0..doc_count` that are not present in the sorted
/// slice `excluded` (`(0..doc_count) \ excluded`).
#[cfg(test)]
pub(crate) fn complement_sorted_u32(excluded: &[u32], doc_count: u32) -> Vec<u32> {
    let cap = (doc_count as usize).saturating_sub(excluded.len());
    let mut out = Vec::with_capacity(cap);
    let mut cur = 0u32;
    for &ex in excluded {
        if ex >= doc_count {
            break;
        }
        if ex > cur {
            out.extend(cur..ex);
        }
        cur = ex.saturating_add(1).max(cur);
    }
    if cur < doc_count {
        out.extend(cur..doc_count);
    }
    out
}

/// Returns all `doc_id`s in `0..doc_count` that are not present in the sorted
/// slice `excluded` (`(0..doc_count) \ excluded`).
#[allow(dead_code)]
pub(crate) fn complement_sorted_u64(excluded: &[u64], doc_count: u64) -> Vec<u64> {
    let cap = (doc_count as usize).saturating_sub(excluded.len());
    let mut out = Vec::with_capacity(cap);
    let mut cur = 0u64;
    for &ex in excluded {
        if ex >= doc_count {
            break;
        }
        if ex > cur {
            out.extend(cur..ex);
        }
        cur = ex.saturating_add(1).max(cur);
    }
    if cur < doc_count {
        out.extend(cur..doc_count);
    }
    out
}

/// Stack-allocated 1-bit-per-document membership bitset (`W * 8` bytes, zero
/// heap allocations) for small-to-medium indexes (`doc_count <= W * 64`).
pub(crate) struct StackBitset<const W: usize> {
    words: [u64; W],
    doc_count: u32,
}

impl<const W: usize> StackBitset<W> {
    /// Creates an empty stack bitset covering `0..doc_count`.
    #[inline]
    pub(crate) fn new(doc_count: u32) -> Self {
        Self {
            words: [0u64; W],
            doc_count,
        }
    }

    /// Marks `id` as present in the bitset.
    #[inline(always)]
    pub(crate) fn insert(&mut self, id: u32) {
        let idx = (id as usize) >> 6;
        if idx < W {
            self.words[idx] |= 1u64 << (id & 63);
        }
    }

    /// Returns `true` if `id` is currently marked present.
    #[inline(always)]
    pub(crate) fn contains(&self, id: u32) -> bool {
        let idx = (id as usize) >> 6;
        idx < W && (self.words[idx] & (1u64 << (id & 63))) != 0
    }

    /// Clears `id` from the bitset and returns `true` if it was present.
    #[inline(always)]
    pub(crate) fn remove(&mut self, id: u32) -> bool {
        if id < self.doc_count {
            let idx = (id as usize) >> 6;
            if idx < W {
                let mask = 1u64 << (id & 63);
                let word = &mut self.words[idx];
                if (*word & mask) != 0 {
                    *word &= !mask;
                    return true;
                }
            }
        }
        false
    }
}

/// Compact heap-allocated 1-bit-per-document membership bitset backed by `Vec<u64>`.
///
/// For 20,000 documents this occupies ~2.5 KiB (fitting comfortably in L1 CPU cache).
pub(crate) struct DocBitset {
    words: Vec<u64>,
    doc_count: u32,
}

impl DocBitset {
    /// Creates an empty bitset covering `0..doc_count`.
    #[inline]
    pub(crate) fn new(doc_count: u32) -> Self {
        let num_words = (doc_count as usize).div_ceil(64);
        Self {
            words: vec![0u64; num_words],
            doc_count,
        }
    }

    /// Creates a bitset with every bit in `0..doc_count` initialized to `1`.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn all_set(doc_count: u32) -> Self {
        let num_words = (doc_count as usize).div_ceil(64);
        let mut words = vec![u64::MAX; num_words];
        let rem = (doc_count as usize) & 63;
        if rem != 0
            && let Some(last) = words.last_mut()
        {
            *last = (1u64 << rem) - 1;
        }
        Self { words, doc_count }
    }

    /// Marks `id` as present in the bitset.
    #[inline]
    pub(crate) fn insert(&mut self, id: u32) {
        if id < self.doc_count
            && let Some(word) = self.words.get_mut((id as usize) >> 6)
        {
            *word |= 1u64 << (id & 63);
        }
    }

    /// Returns `true` if `id` is currently marked present.
    #[inline]
    pub(crate) fn contains(&self, id: u32) -> bool {
        id < self.doc_count
            && self
                .words
                .get((id as usize) >> 6)
                .is_some_and(|w| (w & (1u64 << (id & 63))) != 0)
    }

    /// Clears `id` from the bitset and returns `true` if it was previously present.
    #[inline]
    pub(crate) fn remove(&mut self, id: u32) -> bool {
        if id < self.doc_count
            && let Some(word) = self.words.get_mut((id as usize) >> 6)
        {
            let mask = 1u64 << (id & 63);
            if (*word & mask) != 0 {
                *word &= !mask;
                return true;
            }
        }
        false
    }

    /// Invokes `f(id)` for every set bit in ascending `doc_id` order.
    #[inline]
    #[allow(dead_code)]
    pub(crate) fn for_each_set(&self, mut f: impl FnMut(u32)) {
        for (wi, &word) in self.words.iter().enumerate() {
            let mut w = word;
            let base = (wi as u32) << 6;
            while w != 0 {
                let tz = w.trailing_zeros();
                let id = base + tz;
                if id < self.doc_count {
                    f(id);
                }
                w &= w - 1;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn intersect_union_difference_and_complement_handle_balanced_and_skewed_lists() {
        assert_eq!(intersect_sorted(&[1u32, 3, 5, 7], &[2, 3, 6, 7, 8]), vec![3, 7]);
        assert_eq!(intersect_sorted::<u32>(&[], &[1, 2, 3]), Vec::<u32>::new());
        assert_eq!(union_sorted(&[1u32, 3, 5], &[2, 3, 6]), vec![1, 2, 3, 5, 6]);
        assert_eq!(difference_sorted(&[1u32, 3, 5, 7], &[2, 3, 7]), vec![1, 5]);
        assert_eq!(complement_sorted_u32(&[0, 2, 4], 6), vec![1, 3, 5]);
        assert_eq!(complement_sorted_u64(&[1, 3], 5), vec![0, 2, 4]);

        let large: Vec<u32> = (0..1000).map(|i| i * 2).collect();
        let small = vec![0, 1, 50, 999, 1998, 2500];
        assert_eq!(intersect_sorted(&small, &large), vec![0, 50, 1998]);
        assert_eq!(difference_sorted(&small, &large), vec![1, 999, 2500]);
    }

    #[test]
    fn stack_and_doc_bitsets_track_membership_accurately() {
        let mut sb = StackBitset::<8>::new(100);
        sb.insert(0);
        sb.insert(63);
        sb.insert(99);
        assert!(sb.contains(63));
        assert!(sb.remove(63));
        assert!(!sb.remove(63));
        assert!(sb.contains(99));

        let mut db = DocBitset::all_set(70);
        assert!(db.remove(0));
        assert!(db.remove(69));
        assert!(!db.contains(70));
        let mut ones = Vec::new();
        db.for_each_set(|id| ones.push(id));
        assert_eq!(ones.len(), 68);
        assert_eq!(ones[0], 1);
        assert_eq!(*ones.last().unwrap(), 68);
    }
}
