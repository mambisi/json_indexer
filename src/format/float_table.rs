//! Zero-copy sorted SoA [`FloatTable`] supporting both pure IEEE-754 `f64`
//! columns (`Float64`) and lossless mixed `Int(i64) + Float(f64)` columns
//! (`MixedNumber`, preserving exact 64-bit integer precision above `2^53`).

use std::cmp::Ordering;
use std::iter::FusedIterator;
use std::ops::Range;

use crate::num::{NumberKey, decode_f64, encode_f64};

use super::encoding::{galloping_partition_point, partition_point, read_i64_le, read_u64_le};
use super::presence::{DocIds, PresenceView, RankIndex, complement_ranges};

/// Physical key storage backing a [`FloatTable`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum FloatStorage<'a> {
    /// Pure `f64` column: `keys: [u64; N]` encoded with [`encode_f64`].
    Float64 { keys: &'a [u8] },
    /// Lossless mixed `Int(i64) + Float(f64)` column:
    /// `tags: [u8; N]` (`0` = `Int(i64)` LE, `1` = `Float(encode_f64)` LE)
    /// + `payloads: [u64; N]`, sorted under [`NumberKey::cmp_total`].
    MixedNumber { tags: &'a [u8], payloads: &'a [u8] },
}

// ============================================================================
// FloatTable
// ============================================================================

/// Zero-copy sorted SoA table for floating-point (`f64`) and lossless mixed
/// numeric (`Int(i64) + Float(f64)`) fields.
#[derive(Debug, Clone, Copy)]
pub struct FloatTable<'a> {
    pub(crate) storage: FloatStorage<'a>,
    pub(crate) doc_ids: DocIds<'a>,
    pub(crate) ranks: RankIndex<'a>,
    pub(crate) presence: PresenceView<'a>,
}

impl<'a> FloatTable<'a> {
    /// Returns the number of indexed entries.
    #[inline]
    pub const fn len(&self) -> usize {
        self.doc_ids.len()
    }

    /// Returns `true` if the table has no entries.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.doc_ids.is_empty()
    }

    /// Returns `true` if this table uses lossless `MixedNumber` storage
    /// (preserving exact `i64` values above `2^53` alongside `f64` values).
    #[inline]
    pub const fn is_mixed(&self) -> bool {
        matches!(self.storage, FloatStorage::MixedNumber { .. })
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

    #[inline]
    fn number_unchecked(&self, idx: usize) -> NumberKey {
        match self.storage {
            FloatStorage::Float64 { keys } => NumberKey::Float(decode_f64(read_u64_le(keys, idx * 8))),
            FloatStorage::MixedNumber { tags, payloads } => {
                if tags[idx] == 0 {
                    NumberKey::Int(read_i64_le(payloads, idx * 8))
                } else {
                    NumberKey::Float(decode_f64(read_u64_le(payloads, idx * 8)))
                }
            }
        }
    }

    #[inline]
    fn is_nan_at(&self, idx: usize) -> bool {
        match self.storage {
            FloatStorage::Float64 { keys } => {
                read_u64_le(keys, idx * 8) > encode_f64(f64::INFINITY)
            }
            FloatStorage::MixedNumber { tags, payloads } => {
                tags[idx] != 0 && read_u64_le(payloads, idx * 8) > encode_f64(f64::INFINITY)
            }
        }
    }

    /// Returns the number of leading non-NaN entries in the table.
    #[inline]
    pub fn non_nan_len(&self) -> usize {
        let n = self.len();
        if n == 0 {
            return 0;
        }
        if !self.is_nan_at(n - 1) {
            n
        } else {
            partition_point(n, |i| !self.is_nan_at(i))
        }
    }

    /// Returns the exact [`NumberKey`] at sorted position `index`.
    #[inline]
    pub fn key_number_at(&self, index: usize) -> Option<NumberKey> {
        if index < self.len() {
            Some(self.number_unchecked(index))
        } else {
            None
        }
    }

    /// Returns the `f64` key at sorted position `index` (lossy for `i64` above `2^53`;
    /// prefer [`Self::key_number_at`] when exact mixed precision is needed).
    #[inline]
    pub fn key_at(&self, index: usize) -> Option<f64> {
        self.key_number_at(index).map(NumberKey::as_f64)
    }

    /// Returns the [`encode_f64`] representation of the key at sorted position `index`.
    #[inline]
    pub fn encoded_key_at(&self, index: usize) -> Option<u64> {
        if index >= self.len() {
            return None;
        }
        match self.storage {
            FloatStorage::Float64 { keys } => Some(read_u64_le(keys, index * 8)),
            FloatStorage::MixedNumber { .. } => Some(encode_f64(self.number_unchecked(index).as_f64())),
        }
    }

    /// Returns the exact [`NumberKey`] for `doc_id` in $O(1)$ time via the inverse rank index
    /// (zero JSON parsing), or `None` if missing, `null`, or multi-valued.
    #[inline]
    pub fn value_for_doc_number(&self, doc_id: u32) -> Option<NumberKey> {
        self.rank_of(doc_id)
            .and_then(|rank| self.key_number_at(rank))
    }

    /// Returns the `f64` value for `doc_id` in $O(1)$ time via the inverse rank index
    /// (zero JSON parsing), or `None` if missing, `null`, or multi-valued.
    #[inline]
    pub fn value_for_doc(&self, doc_id: u32) -> Option<f64> {
        self.value_for_doc_number(doc_id).map(NumberKey::as_f64)
    }

    /// Returns the minimum non-NaN [`NumberKey`] in $O(1)$ time.
    #[inline]
    pub fn min_number_key(&self) -> Option<NumberKey> {
        let limit = self.non_nan_len();
        if limit == 0 {
            None
        } else {
            Some(self.number_unchecked(0))
        }
    }

    /// Returns the maximum non-NaN [`NumberKey`] in $O(1)$ time.
    #[inline]
    pub fn max_number_key(&self) -> Option<NumberKey> {
        let limit = self.non_nan_len();
        limit.checked_sub(1).map(|i| self.number_unchecked(i))
    }

    /// Returns the minimum non-NaN `f64` key in $O(1)$ time.
    #[inline]
    pub fn min_key(&self) -> Option<f64> {
        self.min_number_key().map(NumberKey::as_f64)
    }

    /// Returns the maximum non-NaN `f64` key in $O(1)$ time.
    #[inline]
    pub fn max_key(&self) -> Option<f64> {
        self.max_number_key().map(NumberKey::as_f64)
    }

    /// Computes the `f64` sum of all non-NaN entries in a single linear pass.
    pub fn sum_all(&self) -> f64 {
        let limit = self.non_nan_len();
        let mut sum = 0.0f64;
        for i in 0..limit {
            sum += self.number_unchecked(i).as_f64();
        }
        sum
    }

    /// Returns the `doc_id` at sorted position `index`.
    #[inline]
    pub fn doc_id_at(&self, index: usize) -> Option<u32> {
        self.doc_ids.get(index)
    }

    /// Returns all document IDs in ascending `(key, doc_id)` order.
    #[inline]
    pub const fn doc_ids(&self) -> DocIds<'a> {
        self.doc_ids
    }

    /// Returns a double-ended iterator over `(f64, doc_id)` pairs in sorted order.
    #[inline]
    pub fn iter(&self) -> FloatTableIter<'a> {
        FloatTableIter {
            table: *self,
            front: 0,
            back: self.len(),
        }
    }

    /// Returns a double-ended iterator over lossless `(NumberKey, doc_id)` pairs in sorted order.
    #[inline]
    pub fn iter_numbers(&self) -> FloatNumberIter<'a> {
        FloatNumberIter {
            table: *self,
            front: 0,
            back: self.len(),
        }
    }

    // ------------------------------------------------------------------------
    // Lossless NumberKey Range Queries (exact across Int + Float)
    // ------------------------------------------------------------------------

    #[inline]
    fn lower_bound_num_in(&self, start: usize, limit: usize, target: NumberKey) -> usize {
        if let (FloatStorage::Float64 { keys }, NumberKey::Float(v)) = (self.storage, target) {
            let enc = encode_f64(v);
            return start
                + partition_point(limit.saturating_sub(start), |i| {
                    read_u64_le(keys, (start + i) * 8) < enc
                });
        }
        start
            + partition_point(limit.saturating_sub(start), |i| {
                self.number_unchecked(start + i).cmp_total(&target) == Ordering::Less
            })
    }

    #[inline]
    fn upper_bound_num_in(&self, start: usize, limit: usize, target: NumberKey) -> usize {
        if let (FloatStorage::Float64 { keys }, NumberKey::Float(v)) = (self.storage, target) {
            let enc = encode_f64(v);
            return start
                + partition_point(limit.saturating_sub(start), |i| {
                    read_u64_le(keys, (start + i) * 8) <= enc
                });
        }
        start
            + partition_point(limit.saturating_sub(start), |i| {
                self.number_unchecked(start + i).cmp_total(&target) != Ordering::Greater
            })
    }

    #[inline]
    fn eq_num_range_in(&self, start: usize, limit: usize, target: NumberKey) -> Range<usize> {
        if let (FloatStorage::Float64 { keys }, NumberKey::Float(v)) = (self.storage, target) {
            let enc = encode_f64(v);
            let lo = start
                + partition_point(limit.saturating_sub(start), |i| {
                    read_u64_le(keys, (start + i) * 8) < enc
                });
            if lo == limit || read_u64_le(keys, lo * 8) != enc {
                return lo..lo;
            }
            let next = lo + 1;
            let hi = next
                + galloping_partition_point(limit - next, |i| {
                    read_u64_le(keys, (next + i) * 8) == enc
                });
            return lo..hi;
        }
        let lo = self.lower_bound_num_in(start, limit, target);
        if lo == limit || !self.number_unchecked(lo).eq_total(&target) {
            return lo..lo;
        }
        let next = lo + 1;
        let hi = next
            + galloping_partition_point(limit - next, |i| {
                self.number_unchecked(next + i).eq_total(&target)
            });
        lo..hi
    }

    #[inline]
    fn is_target_nan(target: NumberKey) -> bool {
        matches!(target, NumberKey::Float(v) if v.is_nan())
    }

    /// Returns the exact sorted rank range `lo..hi` where `field == value` under
    /// [`NumberKey::cmp_total`] (`2^53 + 1 != 2^53`; `NaN` empty).
    #[inline]
    pub fn eq_number_range(&self, value: NumberKey) -> Range<usize> {
        if Self::is_target_nan(value) {
            return 0..0;
        }
        let limit = self.non_nan_len();
        self.eq_num_range_in(0, limit, value)
    }

    /// Returns the two complementary rank ranges where `field != value` under [`NumberKey::cmp_total`].
    #[inline]
    pub fn ne_number_ranges(&self, value: NumberKey) -> (Range<usize>, Range<usize>) {
        let limit = self.non_nan_len();
        if Self::is_target_nan(value) {
            return (0..limit, 0..0);
        }
        let eq = self.eq_num_range_in(0, limit, value);
        (0..eq.start, eq.end..limit)
    }

    /// Returns sorted, disjoint rank ranges for `sorted_unique_keys` (in [`NumberKey::cmp_total`] order).
    pub fn in_number_ranges_sorted(&self, sorted_unique_keys: &[NumberKey]) -> Vec<Range<usize>> {
        let limit = self.non_nan_len();
        let mut ranges = Vec::with_capacity(sorted_unique_keys.len().min(64));
        let mut cursor = 0usize;
        for &key in sorted_unique_keys {
            if Self::is_target_nan(key) || cursor >= limit {
                continue;
            }
            let r = self.eq_num_range_in(cursor, limit, key);
            if !r.is_empty() {
                ranges.push(r.clone());
            }
            cursor = r.end;
        }
        ranges
    }

    /// Returns complementary rank ranges for all non-NaN entries NOT in `sorted_unique_keys`.
    pub fn not_in_number_ranges_sorted(
        &self,
        sorted_unique_keys: &[NumberKey],
    ) -> Vec<Range<usize>> {
        let limit = self.non_nan_len();
        let excluded = self.in_number_ranges_sorted(sorted_unique_keys);
        complement_ranges(&excluded, limit)
    }

    /// Returns the exact sorted rank range `0..hi` where `field < value`.
    #[inline]
    pub fn lt_number_range(&self, value: NumberKey) -> Range<usize> {
        if Self::is_target_nan(value) {
            return 0..0;
        }
        let limit = self.non_nan_len();
        0..self.lower_bound_num_in(0, limit, value)
    }

    /// Returns the exact sorted rank range `0..hi` where `field <= value`.
    #[inline]
    pub fn lte_number_range(&self, value: NumberKey) -> Range<usize> {
        if Self::is_target_nan(value) {
            return 0..0;
        }
        let limit = self.non_nan_len();
        0..self.upper_bound_num_in(0, limit, value)
    }

    /// Returns the exact sorted rank range `lo..limit` where `field > value` (excluding NaNs).
    #[inline]
    pub fn gt_number_range(&self, value: NumberKey) -> Range<usize> {
        if Self::is_target_nan(value) {
            return 0..0;
        }
        let limit = self.non_nan_len();
        self.upper_bound_num_in(0, limit, value)..limit
    }

    /// Returns the exact sorted rank range `lo..limit` where `field >= value` (excluding NaNs).
    #[inline]
    pub fn gte_number_range(&self, value: NumberKey) -> Range<usize> {
        if Self::is_target_nan(value) {
            return 0..0;
        }
        let limit = self.non_nan_len();
        self.lower_bound_num_in(0, limit, value)..limit
    }

    /// Returns the exact sorted rank range `lo..hi` where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between_number_range(&self, low: NumberKey, high: NumberKey) -> Range<usize> {
        if Self::is_target_nan(low)
            || Self::is_target_nan(high)
            || low.cmp_total(&high) == Ordering::Greater
        {
            return 0..0;
        }
        let limit = self.non_nan_len();
        let lo = self.lower_bound_num_in(0, limit, low);
        let hi = self.upper_bound_num_in(lo, limit, high);
        lo..hi
    }

    /// Returns the first index in `0..=self.len()` strictly after `(key, after_doc_id)`
    /// in `(NumberKey ASC, doc_id ASC)` order.
    #[inline]
    pub fn keyset_start_number_asc(&self, key: NumberKey, after_doc_id: u32) -> usize {
        let eq = self.eq_num_range_in(0, self.len(), key);
        if eq.is_empty() {
            eq.start
        } else {
            self.doc_ids.first_gt_in_range(eq, after_doc_id)
        }
    }

    /// Computes `(same_key_tail, smaller_keys_end)` for `(NumberKey DESC, doc_id ASC)` pagination.
    #[inline]
    pub fn keyset_start_number_desc(
        &self,
        key: NumberKey,
        after_doc_id: u32,
    ) -> (Range<usize>, usize) {
        let eq = self.eq_num_range_in(0, self.len(), key);
        let tail = if eq.is_empty() {
            0..0
        } else {
            let start = self.doc_ids.first_gt_in_range(eq.clone(), after_doc_id);
            start..eq.end
        };
        (tail, eq.start)
    }

    /// Visits consecutive equal-[`NumberKey`] runs in ascending order (`GROUP BY` pushdown).
    pub fn for_each_number_key_run(&self, mut f: impl FnMut(NumberKey, DocIds<'a>)) {
        let n = self.len();
        let mut i = 0usize;
        while i < n {
            let key = self.number_unchecked(i);
            let mut j = i + 1;
            while j < n && self.number_unchecked(j).eq_total(&key) {
                j += 1;
            }
            f(key, self.doc_ids.slice(i..j));
            i = j;
        }
    }

    /// Returns document IDs where `field == value` (lossless [`NumberKey`]).
    #[inline]
    pub fn eq_number(&self, value: NumberKey) -> DocIds<'a> {
        self.doc_ids.slice(self.eq_number_range(value))
    }

    /// Returns document IDs where `field < value` (lossless [`NumberKey`]).
    #[inline]
    pub fn lt_number(&self, value: NumberKey) -> DocIds<'a> {
        self.doc_ids.slice(self.lt_number_range(value))
    }

    /// Returns document IDs where `field <= value` (lossless [`NumberKey`]).
    #[inline]
    pub fn lte_number(&self, value: NumberKey) -> DocIds<'a> {
        self.doc_ids.slice(self.lte_number_range(value))
    }

    /// Returns document IDs where `field > value` (lossless [`NumberKey`]).
    #[inline]
    pub fn gt_number(&self, value: NumberKey) -> DocIds<'a> {
        self.doc_ids.slice(self.gt_number_range(value))
    }

    /// Returns document IDs where `field >= value` (lossless [`NumberKey`]).
    #[inline]
    pub fn gte_number(&self, value: NumberKey) -> DocIds<'a> {
        self.doc_ids.slice(self.gte_number_range(value))
    }

    /// Returns document IDs where `low <= field <= high` (lossless [`NumberKey`]).
    #[inline]
    pub fn between_number(&self, low: NumberKey, high: NumberKey) -> DocIds<'a> {
        self.doc_ids.slice(self.between_number_range(low, high))
    }

    // ------------------------------------------------------------------------
    // f64 Range Queries (delegating cleanly to lossless NumberKey comparisons)
    // ------------------------------------------------------------------------

    /// Returns the sorted rank range `lo..hi` where `field == value` (`-0.0 == +0.0`; `NaN` empty).
    #[inline]
    pub fn eq_range(&self, value: f64) -> Range<usize> {
        self.eq_number_range(NumberKey::Float(value))
    }

    /// Returns the two complementary rank ranges where `field != value` in $O(\log N)$.
    #[inline]
    pub fn ne_ranges(&self, value: f64) -> (Range<usize>, Range<usize>) {
        self.ne_number_ranges(NumberKey::Float(value))
    }

    /// Returns sorted, disjoint rank ranges for `sorted_unique_keys` (in `encode_f64` order).
    pub fn in_ranges_sorted(&self, sorted_unique_keys: &[f64]) -> Vec<Range<usize>> {
        let limit = self.non_nan_len();
        let mut ranges = Vec::with_capacity(sorted_unique_keys.len().min(64));
        let mut cursor = 0usize;
        for &key in sorted_unique_keys {
            if key.is_nan() || cursor >= limit {
                continue;
            }
            let r = self.eq_num_range_in(cursor, limit, NumberKey::Float(key));
            if !r.is_empty() {
                ranges.push(r.clone());
            }
            cursor = r.end;
        }
        ranges
    }

    /// Returns complementary rank ranges for all non-NaN entries NOT in `sorted_unique_keys`.
    pub fn not_in_ranges_sorted(&self, sorted_unique_keys: &[f64]) -> Vec<Range<usize>> {
        let limit = self.non_nan_len();
        let excluded = self.in_ranges_sorted(sorted_unique_keys);
        complement_ranges(&excluded, limit)
    }

    /// Returns the sorted rank range `0..hi` where `field < value`.
    #[inline]
    pub fn lt_range(&self, value: f64) -> Range<usize> {
        self.lt_number_range(NumberKey::Float(value))
    }

    /// Returns the sorted rank range `0..hi` where `field <= value`.
    #[inline]
    pub fn lte_range(&self, value: f64) -> Range<usize> {
        self.lte_number_range(NumberKey::Float(value))
    }

    /// Returns the sorted rank range `lo..limit` where `field > value` (excluding NaNs).
    #[inline]
    pub fn gt_range(&self, value: f64) -> Range<usize> {
        self.gt_number_range(NumberKey::Float(value))
    }

    /// Returns the sorted rank range `lo..limit` where `field >= value` (excluding NaNs).
    #[inline]
    pub fn gte_range(&self, value: f64) -> Range<usize> {
        self.gte_number_range(NumberKey::Float(value))
    }

    /// Returns the sorted rank range `lo..hi` where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between_range(&self, low: f64, high: f64) -> Range<usize> {
        self.between_number_range(NumberKey::Float(low), NumberKey::Float(high))
    }

    /// Returns the first index in `0..=self.len()` strictly after `(key, after_doc_id)`
    /// in `(key ASC, doc_id ASC)` order.
    #[inline]
    pub fn keyset_start_asc(&self, key: f64, after_doc_id: u32) -> usize {
        self.keyset_start_number_asc(NumberKey::Float(key), after_doc_id)
    }

    /// Computes `(same_key_tail, smaller_keys_end)` for `(key DESC, doc_id ASC)` keyset pagination.
    #[inline]
    pub fn keyset_start_desc(&self, key: f64, after_doc_id: u32) -> (Range<usize>, usize) {
        self.keyset_start_number_desc(NumberKey::Float(key), after_doc_id)
    }

    /// Visits `range` in `(key DESC, doc_id ASC)` order, invoking `f(idx, doc_id)`.
    pub fn for_each_desc_tie_asc(
        &self,
        range: Range<usize>,
        mut f: impl FnMut(usize, u32) -> bool,
    ) {
        let start = range.start.min(self.len());
        let mut end = range.end.min(self.len());
        while end > start {
            let run_start = match self.storage {
                FloatStorage::Float64 { keys } => {
                    let enc = read_u64_le(keys, (end - 1) * 8);
                    start + partition_point(end - start, |i| read_u64_le(keys, (start + i) * 8) < enc)
                }
                FloatStorage::MixedNumber { .. } => {
                    let key = self.number_unchecked(end - 1);
                    start
                        + partition_point(end - start, |i| {
                            self.number_unchecked(start + i).cmp_total(&key) == Ordering::Less
                        })
                }
            };
            for idx in run_start..end {
                if !f(idx, self.doc_ids.get(idx).unwrap_or(0)) {
                    return;
                }
            }
            end = run_start;
        }
    }

    /// Visits consecutive equal-key runs in ascending key order (`GROUP BY` pushdown).
    pub fn for_each_key_run(&self, mut f: impl FnMut(f64, DocIds<'a>)) {
        self.for_each_number_key_run(|key, ids| f(key.as_f64(), ids));
    }

    /// Returns document IDs where `field == value`.
    #[inline]
    pub fn eq(&self, value: f64) -> DocIds<'a> {
        self.doc_ids.slice(self.eq_range(value))
    }

    /// Returns document IDs where `field < value`.
    #[inline]
    pub fn lt(&self, value: f64) -> DocIds<'a> {
        self.doc_ids.slice(self.lt_range(value))
    }

    /// Returns document IDs where `field <= value`.
    #[inline]
    pub fn lte(&self, value: f64) -> DocIds<'a> {
        self.doc_ids.slice(self.lte_range(value))
    }

    /// Returns document IDs where `field > value`.
    #[inline]
    pub fn gt(&self, value: f64) -> DocIds<'a> {
        self.doc_ids.slice(self.gt_range(value))
    }

    /// Returns document IDs where `field >= value`.
    #[inline]
    pub fn gte(&self, value: f64) -> DocIds<'a> {
        self.doc_ids.slice(self.gte_range(value))
    }

    /// Returns document IDs where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between(&self, low: f64, high: f64) -> DocIds<'a> {
        self.doc_ids.slice(self.between_range(low, high))
    }
}

/// Double-ended iterator over `(f64, u32)` entries in a [`FloatTable`].
#[derive(Debug, Clone)]
pub struct FloatTableIter<'a> {
    table: FloatTable<'a>,
    front: usize,
    back: usize,
}

impl Iterator for FloatTableIter<'_> {
    type Item = (f64, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((
            self.table.number_unchecked(idx).as_f64(),
            self.table.doc_ids.get(idx)?,
        ))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.back - self.front;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for FloatTableIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((
            self.table.number_unchecked(idx).as_f64(),
            self.table.doc_ids.get(idx)?,
        ))
    }
}

impl ExactSizeIterator for FloatTableIter<'_> {}
impl FusedIterator for FloatTableIter<'_> {}

/// Double-ended iterator over lossless `(NumberKey, u32)` entries in a [`FloatTable`].
#[derive(Debug, Clone)]
pub struct FloatNumberIter<'a> {
    table: FloatTable<'a>,
    front: usize,
    back: usize,
}

impl Iterator for FloatNumberIter<'_> {
    type Item = (NumberKey, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((
            self.table.number_unchecked(idx),
            self.table.doc_ids.get(idx)?,
        ))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.back - self.front;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for FloatNumberIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((
            self.table.number_unchecked(idx),
            self.table.doc_ids.get(idx)?,
        ))
    }
}

impl ExactSizeIterator for FloatNumberIter<'_> {}
impl FusedIterator for FloatNumberIter<'_> {}
