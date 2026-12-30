//! Zero-copy sorted SoA [`BoolTable`] with optional $O(1)$ inverse rank array
//! for covering-index projections.

use std::iter::FusedIterator;
use std::ops::Range;

use super::encoding::partition_point;
use super::presence::{DocIds, PresenceView, RankIndex, complement_ranges};

/// Zero-copy sorted SoA table for boolean fields (`false` = 0 before `true` = 1).
#[derive(Debug, Clone, Copy)]
pub struct BoolTable<'a> {
    pub(crate) keys: &'a [u8],
    pub(crate) doc_ids: DocIds<'a>,
    pub(crate) ranks: RankIndex<'a>,
    pub(crate) presence: PresenceView<'a>,
}

impl<'a> BoolTable<'a> {
    /// Returns the number of indexed entries.
    #[inline]
    pub const fn len(&self) -> usize {
        self.keys.len()
    }

    /// Returns `true` if the table has no entries.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    /// Returns the 3-state `PresenceView` for this field.
    #[inline]
    pub const fn presence(&self) -> PresenceView<'a> {
        self.presence
    }

    /// Returns `true` if this field indexes multi-valued JSON arrays.
    #[inline]
    pub const fn is_multivalue(&self) -> bool {
        self.presence.is_multivalue()
    }

    /// Returns `true` if this table carries an $O(1)$ dense inverse rank array.
    #[inline]
    pub const fn has_rank_index(&self) -> bool {
        self.ranks.is_present()
    }

    /// Returns the sorted position (rank in `0..self.len()`) of `doc_id` in $O(1)$ time.
    #[inline]
    pub fn rank_of(&self, doc_id: u32) -> Option<usize> {
        self.ranks.rank_of(doc_id, self.len())
    }

    /// Returns raw little-endian `[u16; doc_count]` inverse rank bytes if 16-bit ranks are used.
    #[inline]
    pub const fn rank_u16_bytes(&self) -> Option<&'a [u8]> {
        match self.ranks {
            RankIndex::U16(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Returns raw little-endian `[u32; doc_count]` inverse rank bytes if 32-bit ranks are used.
    #[inline]
    pub const fn rank_u32_bytes(&self) -> Option<&'a [u8]> {
        match self.ranks {
            RankIndex::U32(bytes) => Some(bytes),
            _ => None,
        }
    }

    /// Returns the boolean value for `doc_id` in $O(1)$ time via the inverse rank index
    /// (zero JSON parsing), or `None` if the document is missing, `null`, or multi-valued.
    #[inline]
    pub fn value_for_doc(&self, doc_id: u32) -> Option<bool> {
        self.rank_of(doc_id).and_then(|rank| self.key_at(rank))
    }

    #[inline]
    fn first_true(&self) -> usize {
        partition_point(self.keys.len(), |i| self.keys[i] == 0)
    }

    /// Returns the boolean key at sorted position `index`.
    #[inline]
    pub fn key_at(&self, index: usize) -> Option<bool> {
        self.keys.get(index).map(|&b| b != 0)
    }

    /// Returns the minimum boolean key in $O(1)$ time.
    #[inline]
    pub fn min_key(&self) -> Option<bool> {
        self.key_at(0)
    }

    /// Returns the maximum boolean key in $O(1)$ time.
    #[inline]
    pub fn max_key(&self) -> Option<bool> {
        self.len().checked_sub(1).and_then(|i| self.key_at(i))
    }

    /// Returns the `doc_id` at sorted position `index`.
    #[inline]
    pub fn doc_id_at(&self, index: usize) -> Option<u32> {
        self.doc_ids.get(index)
    }

    /// Returns all document IDs in ascending `(bool, doc_id)` order (`false` first).
    #[inline]
    pub const fn doc_ids(&self) -> DocIds<'a> {
        self.doc_ids
    }

    /// Returns a double-ended iterator over `(bool, u32)` pairs in sorted order.
    #[inline]
    pub fn iter(&self) -> BoolTableIter<'a> {
        BoolTableIter {
            table: *self,
            front: 0,
            back: self.len(),
        }
    }

    /// Returns the sorted rank range where `field == value`.
    #[inline]
    pub fn eq_range(&self, value: bool) -> Range<usize> {
        let split = self.first_true();
        if value {
            split..self.len()
        } else {
            0..split
        }
    }

    /// Returns the two complementary rank ranges where `field != value`.
    #[inline]
    pub fn ne_ranges(&self, value: bool) -> (Range<usize>, Range<usize>) {
        let eq = self.eq_range(value);
        (0..eq.start, eq.end..self.len())
    }

    /// Returns sorted, disjoint rank ranges for `sorted_unique_keys` (`false` before `true`).
    pub fn in_ranges_sorted(&self, sorted_unique_keys: &[bool]) -> Vec<Range<usize>> {
        let mut ranges = Vec::with_capacity(2);
        for &k in sorted_unique_keys {
            let r = self.eq_range(k);
            if !r.is_empty() && ranges.last() != Some(&r) {
                ranges.push(r);
            }
        }
        ranges
    }

    /// Returns complementary rank ranges for all entries NOT in `sorted_unique_keys`.
    pub fn not_in_ranges_sorted(&self, sorted_unique_keys: &[bool]) -> Vec<Range<usize>> {
        let excluded = self.in_ranges_sorted(sorted_unique_keys);
        complement_ranges(&excluded, self.len())
    }

    /// Returns the first index strictly after `(key, after_doc_id)` in `(key ASC, doc_id ASC)` order.
    #[inline]
    pub fn keyset_start_asc(&self, key: bool, after_doc_id: u32) -> usize {
        let eq = self.eq_range(key);
        if eq.is_empty() {
            eq.start
        } else {
            self.doc_ids.first_gt_in_range(eq, after_doc_id)
        }
    }

    /// Computes `(same_key_tail, smaller_keys_end)` for `(key DESC, doc_id ASC)` keyset pagination.
    #[inline]
    pub fn keyset_start_desc(&self, key: bool, after_doc_id: u32) -> (Range<usize>, usize) {
        let eq = self.eq_range(key);
        let tail = if eq.is_empty() {
            0..0
        } else {
            let start = self.doc_ids.first_gt_in_range(eq.clone(), after_doc_id);
            start..eq.end
        };
        (tail, eq.start)
    }

    /// Visits `range` in `(bool DESC, doc_id ASC)` order (`true` run in `doc_id ASC`, then `false` run).
    pub fn for_each_desc_tie_asc(
        &self,
        range: Range<usize>,
        mut f: impl FnMut(usize, u32) -> bool,
    ) {
        let start = range.start.min(self.len());
        let end = range.end.min(self.len());
        if start >= end {
            return;
        }
        let split = self.first_true().clamp(start, end);
        for idx in split..end {
            if !f(idx, self.doc_ids.get(idx).unwrap_or(0)) {
                return;
            }
        }
        for idx in start..split {
            if !f(idx, self.doc_ids.get(idx).unwrap_or(0)) {
                return;
            }
        }
    }

    /// Visits consecutive equal-key runs (`false` then `true`) for `GROUP BY` pushdown.
    pub fn for_each_key_run(&self, mut f: impl FnMut(bool, DocIds<'a>)) {
        let split = self.first_true();
        if split > 0 {
            f(false, self.doc_ids.slice(0..split));
        }
        if split < self.len() {
            f(true, self.doc_ids.slice(split..self.len()));
        }
    }

    /// Returns document IDs where `field == value`.
    #[inline]
    pub fn eq(&self, value: bool) -> DocIds<'a> {
        self.doc_ids.slice(self.eq_range(value))
    }

    /// Returns document IDs where `field < value` (`false < true`).
    #[inline]
    pub fn lt(&self, value: bool) -> DocIds<'a> {
        if value {
            self.doc_ids.slice(0..self.first_true())
        } else {
            DocIds::empty()
        }
    }

    /// Returns document IDs where `field <= value`.
    #[inline]
    pub fn lte(&self, value: bool) -> DocIds<'a> {
        if value {
            self.doc_ids
        } else {
            self.doc_ids.slice(0..self.first_true())
        }
    }

    /// Returns document IDs where `field > value`.
    #[inline]
    pub fn gt(&self, value: bool) -> DocIds<'a> {
        if value {
            DocIds::empty()
        } else {
            self.doc_ids.slice(self.first_true()..self.len())
        }
    }

    /// Returns document IDs where `field >= value`.
    #[inline]
    pub fn gte(&self, value: bool) -> DocIds<'a> {
        if value {
            self.doc_ids.slice(self.first_true()..self.len())
        } else {
            self.doc_ids
        }
    }

    /// Returns document IDs where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between(&self, low: bool, high: bool) -> DocIds<'a> {
        let split = self.first_true();
        match (low, high) {
            (false, false) => self.doc_ids.slice(0..split),
            (false, true) => self.doc_ids,
            (true, true) => self.doc_ids.slice(split..self.len()),
            (true, false) => DocIds::empty(),
        }
    }
}

/// Double-ended iterator over `(bool, u32)` entries in a [`BoolTable`].
#[derive(Debug, Clone)]
pub struct BoolTableIter<'a> {
    table: BoolTable<'a>,
    front: usize,
    back: usize,
}

impl Iterator for BoolTableIter<'_> {
    type Item = (bool, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((self.table.keys[idx] != 0, self.table.doc_ids.get(idx)?))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.back - self.front;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for BoolTableIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((self.table.keys[idx] != 0, self.table.doc_ids.get(idx)?))
    }
}

impl ExactSizeIterator for BoolTableIter<'_> {}
impl FusedIterator for BoolTableIter<'_> {}
