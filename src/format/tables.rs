//! Zero-copy [`FieldTable`] enum and sorted SoA [`IntTable`] view.

use std::iter::FusedIterator;
use std::ops::Range;

use super::bool_table::BoolTable;
use super::encoding::{
    galloping_partition_point, partition_point, read_i32_le, read_i64_le,
};
use super::float_table::FloatTable;
use super::presence::{
    BitmapDocIdIter, DocIds, MissingDocIdIter, PresenceView, RankIndex, complement_ranges,
};
use super::string_table::StringTable;
use super::FieldType;

/// A typed, zero-copy handle to one indexed field's sorted SSTable.
#[derive(Debug, Clone, Copy)]
pub enum FieldTable<'a> {
    /// Sorted `i64` field table.
    Int(IntTable<'a>),
    /// Sorted `f64` field table (encoded with [`crate::num::encode_f64`]).
    Float(FloatTable<'a>),
    /// Sorted UTF-8 string field table with [`super::prefix8`] acceleration.
    String(StringTable<'a>),
    /// Sorted `bool` field table (`false` before `true`).
    Bool(BoolTable<'a>),
}

impl<'a> FieldTable<'a> {
    /// Returns the [`FieldType`] of this table.
    #[inline]
    pub const fn field_type(&self) -> FieldType {
        match self {
            Self::Int(_) => FieldType::Int,
            Self::Float(_) => FieldType::Float,
            Self::String(_) => FieldType::String,
            Self::Bool(_) => FieldType::Bool,
        }
    }

    /// Returns the number of `(key, doc_id)` entries in this table.
    #[inline]
    pub const fn len(&self) -> usize {
        match self {
            Self::Int(t) => t.len(),
            Self::Float(t) => t.len(),
            Self::String(t) => t.len(),
            Self::Bool(t) => t.len(),
        }
    }

    /// Returns `true` if this table contains no entries.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the 3-state `PresenceView` for this field.
    #[inline]
    pub const fn presence(&self) -> PresenceView<'a> {
        match self {
            Self::Int(t) => t.presence(),
            Self::Float(t) => t.presence(),
            Self::String(t) => t.presence(),
            Self::Bool(t) => t.presence(),
        }
    }

    /// Returns `true` if this field indexes multi-valued JSON arrays.
    #[inline]
    pub const fn is_multivalue(&self) -> bool {
        self.presence().is_multivalue()
    }

    /// Returns `true` if this table carries an $O(1)$ dense inverse rank array
    /// enabling zero-JSON-parse covering projections.
    #[inline]
    pub const fn has_rank_index(&self) -> bool {
        match self {
            Self::Int(t) => t.has_rank_index(),
            Self::Float(t) => t.has_rank_index(),
            Self::String(t) => t.has_rank_index(),
            Self::Bool(t) => t.has_rank_index(),
        }
    }

    /// Returns the sorted position (rank in `0..self.len()`) of `doc_id` in $O(1)$ time.
    #[inline]
    pub fn rank_of(&self, doc_id: u32) -> Option<usize> {
        match self {
            Self::Int(t) => t.rank_of(doc_id),
            Self::Float(t) => t.rank_of(doc_id),
            Self::String(t) => t.rank_of(doc_id),
            Self::Bool(t) => t.rank_of(doc_id),
        }
    }

    /// Returns `true` if `doc_id` has an explicit JSON `null` for this field.
    #[inline]
    pub fn is_null(&self, doc_id: u32) -> bool {
        self.presence().is_null(doc_id)
    }

    /// Returns `true` if any document in this table has an explicit JSON `null`.
    #[inline]
    pub const fn has_nulls(&self) -> bool {
        self.presence().has_nulls()
    }

    /// Returns `true` if `doc_id` has a present non-null value or array (including `[]`).
    #[inline]
    pub fn is_present(&self, doc_id: u32) -> bool {
        self.presence().is_present(doc_id)
    }

    /// Returns `true` if `doc_id` omits this field completely.
    #[inline]
    pub fn is_missing(&self, doc_id: u32) -> bool {
        self.presence().is_missing(doc_id)
    }

    /// Returns an ascending iterator of `doc_id`s where this field is explicit `null`.
    #[inline]
    pub fn iter_null_doc_ids(&self) -> BitmapDocIdIter<'a> {
        self.presence().iter_null_doc_ids()
    }

    /// Returns an ascending iterator of `doc_id`s where this field is present non-null.
    #[inline]
    pub fn iter_present_doc_ids(&self) -> BitmapDocIdIter<'a> {
        self.presence().iter_present_doc_ids()
    }

    /// Returns an ascending iterator of `doc_id`s where this field is absent.
    #[inline]
    pub fn iter_missing_doc_ids(&self) -> MissingDocIdIter<'a> {
        self.presence().iter_missing_doc_ids()
    }

    /// Returns the count of documents where this field is present non-null.
    #[inline]
    pub fn present_doc_count(&self) -> usize {
        self.presence().present_doc_count()
    }

    /// Returns the count of documents where this field is explicit JSON `null`.
    #[inline]
    pub fn null_doc_count(&self) -> usize {
        self.presence().null_doc_count()
    }

    /// Returns the count of documents where this field is absent.
    #[inline]
    pub fn missing_doc_count(&self) -> usize {
        self.presence().missing_doc_count()
    }

    /// Returns all document IDs in ascending sorted `(key, doc_id)` order.
    #[inline]
    pub const fn doc_ids(&self) -> DocIds<'a> {
        match self {
            Self::Int(t) => t.doc_ids(),
            Self::Float(t) => t.doc_ids(),
            Self::String(t) => t.doc_ids(),
            Self::Bool(t) => t.doc_ids(),
        }
    }

    /// Returns the inner [`IntTable`] if this is an `Int` field.
    #[inline]
    pub const fn as_int(&self) -> Option<IntTable<'a>> {
        match *self {
            Self::Int(t) => Some(t),
            _ => None,
        }
    }

    /// Returns the inner [`FloatTable`] if this is a `Float` field.
    #[inline]
    pub const fn as_float(&self) -> Option<FloatTable<'a>> {
        match *self {
            Self::Float(t) => Some(t),
            _ => None,
        }
    }

    /// Returns the inner [`StringTable`] if this is a `String` field.
    #[inline]
    pub const fn as_string(&self) -> Option<StringTable<'a>> {
        match *self {
            Self::String(t) => Some(t),
            _ => None,
        }
    }

    /// Returns the inner [`BoolTable`] if this is a `Bool` field.
    #[inline]
    pub const fn as_bool(&self) -> Option<BoolTable<'a>> {
        match *self {
            Self::Bool(t) => Some(t),
            _ => None,
        }
    }
}


// ============================================================================
// IntTable
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntEncoding {
    Int64,
    Int32,
}

/// Zero-copy sorted SoA table for 64-bit signed integer (`i64`) fields.
#[derive(Debug, Clone, Copy)]
pub struct IntTable<'a> {
    pub(crate) keys: &'a [u8],
    pub(crate) doc_ids: DocIds<'a>,
    pub(crate) encoding: IntEncoding,
    pub(crate) ranks: RankIndex<'a>,
    pub(crate) presence: PresenceView<'a>,
}

impl<'a> IntTable<'a> {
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
    fn key_unchecked(&self, idx: usize) -> i64 {
        match self.encoding {
            IntEncoding::Int64 => read_i64_le(self.keys, idx * 8),
            IntEncoding::Int32 => read_i32_le(self.keys, idx * 4) as i64,
        }
    }

    /// Returns the `i64` key at sorted position `index`, or `None` if out of bounds.
    #[inline]
    pub fn key_at(&self, index: usize) -> Option<i64> {
        if index < self.len() {
            Some(self.key_unchecked(index))
        } else {
            None
        }
    }

    /// Returns the `i64` value for `doc_id` in $O(1)$ time via the inverse rank index
    /// (zero JSON parsing), or `None` if the document is missing, `null`, or multi-valued.
    #[inline]
    pub fn value_for_doc(&self, doc_id: u32) -> Option<i64> {
        self.rank_of(doc_id).and_then(|rank| self.key_at(rank))
    }

    /// Returns the minimum `i64` key in $O(1)$ time.
    #[inline]
    pub fn min_key(&self) -> Option<i64> {
        self.key_at(0)
    }

    /// Returns the maximum `i64` key in $O(1)$ time.
    #[inline]
    pub fn max_key(&self) -> Option<i64> {
        self.len().checked_sub(1).map(|i| self.key_unchecked(i))
    }

    /// Computes the exact `i128` sum of all indexed integer entries in a single linear pass.
    pub fn sum_all_i128(&self) -> i128 {
        let mut sum = 0i128;
        match self.encoding {
            IntEncoding::Int64 => {
                let (chunks, _) = self.keys.as_chunks::<8>();
                for &c in chunks {
                    sum += i64::from_le_bytes(c) as i128;
                }
            }
            IntEncoding::Int32 => {
                let (chunks, _) = self.keys.as_chunks::<4>();
                for &c in chunks {
                    sum += i32::from_le_bytes(c) as i128;
                }
            }
        }
        sum
    }

    /// Returns the `doc_id` at sorted position `index`, or `None` if out of bounds.
    #[inline]
    pub fn doc_id_at(&self, index: usize) -> Option<u32> {
        self.doc_ids.get(index)
    }

    /// Returns all document IDs in ascending `(key, doc_id)` order.
    #[inline]
    pub const fn doc_ids(&self) -> DocIds<'a> {
        self.doc_ids
    }

    /// Returns a double-ended iterator over `(key, doc_id)` pairs in sorted order.
    #[inline]
    pub fn iter(&self) -> IntTableIter<'a> {
        IntTableIter {
            table: *self,
            front: 0,
            back: self.len(),
        }
    }

    #[inline]
    fn lower_bound_from(&self, start: usize, value: i64) -> usize {
        let rem = self.len().saturating_sub(start);
        match self.encoding {
            IntEncoding::Int64 => {
                start + partition_point(rem, |i| read_i64_le(self.keys, (start + i) * 8) < value)
            }
            IntEncoding::Int32 => {
                if value <= i32::MIN as i64 {
                    return start;
                }
                if value > i32::MAX as i64 {
                    return self.len();
                }
                let v32 = value as i32;
                start + partition_point(rem, |i| read_i32_le(self.keys, (start + i) * 4) < v32)
            }
        }
    }

    #[inline]
    fn upper_bound(&self, value: i64) -> usize {
        match self.encoding {
            IntEncoding::Int64 => {
                partition_point(self.len(), |i| read_i64_le(self.keys, i * 8) <= value)
            }
            IntEncoding::Int32 => {
                if value < i32::MIN as i64 {
                    return 0;
                }
                if value >= i32::MAX as i64 {
                    return self.len();
                }
                let v32 = value as i32;
                partition_point(self.len(), |i| read_i32_le(self.keys, i * 4) <= v32)
            }
        }
    }

    /// Returns the sorted rank range `lo..hi` where `field == value`.
    #[inline]
    pub fn eq_range(&self, value: i64) -> Range<usize> {
        self.eq_range_from(0, value)
    }

    #[inline]
    fn eq_range_from(&self, start: usize, value: i64) -> Range<usize> {
        let lo = self.lower_bound_from(start, value);
        if lo == self.len() || self.key_unchecked(lo) != value {
            return lo..lo;
        }
        let next = lo + 1;
        let hi = match self.encoding {
            IntEncoding::Int64 => {
                next + galloping_partition_point(self.len() - next, |i| {
                    read_i64_le(self.keys, (next + i) * 8) == value
                })
            }
            IntEncoding::Int32 => {
                let v32 = value as i32;
                next + galloping_partition_point(self.len() - next, |i| {
                    read_i32_le(self.keys, (next + i) * 4) == v32
                })
            }
        };
        lo..hi
    }

    /// Returns the two complementary rank ranges where `field != value` in $O(\log N)$.
    #[inline]
    pub fn ne_ranges(&self, value: i64) -> (Range<usize>, Range<usize>) {
        let eq = self.eq_range(value);
        (0..eq.start, eq.end..self.len())
    }

    /// Returns sorted, disjoint rank ranges for all keys in `sorted_unique_keys`
    /// using monotonic narrowing binary search.
    pub fn in_ranges_sorted(&self, sorted_unique_keys: &[i64]) -> Vec<Range<usize>> {
        let mut ranges = Vec::with_capacity(sorted_unique_keys.len().min(64));
        let mut cursor = 0usize;
        let n = self.len();
        for &key in sorted_unique_keys {
            if cursor >= n {
                break;
            }
            let r = self.eq_range_from(cursor, key);
            if !r.is_empty() {
                ranges.push(r.clone());
            }
            cursor = r.end;
        }
        ranges
    }

    /// Returns complementary rank ranges for all entries NOT in `sorted_unique_keys`.
    pub fn not_in_ranges_sorted(&self, sorted_unique_keys: &[i64]) -> Vec<Range<usize>> {
        let excluded = self.in_ranges_sorted(sorted_unique_keys);
        complement_ranges(&excluded, self.len())
    }

    /// Returns the sorted rank range `0..hi` where `field < value`.
    #[inline]
    pub fn lt_range(&self, value: i64) -> Range<usize> {
        0..self.lower_bound_from(0, value)
    }

    /// Returns the sorted rank range `0..hi` where `field <= value`.
    #[inline]
    pub fn lte_range(&self, value: i64) -> Range<usize> {
        0..self.upper_bound(value)
    }

    /// Returns the sorted rank range `lo..self.len()` where `field > value`.
    #[inline]
    pub fn gt_range(&self, value: i64) -> Range<usize> {
        self.upper_bound(value)..self.len()
    }

    /// Returns the sorted rank range `lo..self.len()` where `field >= value`.
    #[inline]
    pub fn gte_range(&self, value: i64) -> Range<usize> {
        self.lower_bound_from(0, value)..self.len()
    }

    /// Returns the sorted rank range `lo..hi` where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between_range(&self, low: i64, high: i64) -> Range<usize> {
        if low > high {
            return 0..0;
        }
        let lo = self.lower_bound_from(0, low);
        let hi = match self.encoding {
            IntEncoding::Int64 => {
                lo + partition_point(self.len() - lo, |i| {
                    read_i64_le(self.keys, (lo + i) * 8) <= high
                })
            }
            IntEncoding::Int32 => {
                if high >= i32::MAX as i64 {
                    self.len()
                } else if high < i32::MIN as i64 {
                    lo
                } else {
                    let hi32 = high as i32;
                    lo + partition_point(self.len() - lo, |i| {
                        read_i32_le(self.keys, (lo + i) * 4) <= hi32
                    })
                }
            }
        };
        lo..hi
    }

    /// Returns the first index in `0..=self.len()` strictly after `(key, after_doc_id)`
    /// in `(key ASC, doc_id ASC)` order ($O(\log N)$ keyset pagination).
    #[inline]
    pub fn keyset_start_asc(&self, key: i64, after_doc_id: u32) -> usize {
        let eq = self.eq_range(key);
        if eq.is_empty() {
            eq.start
        } else {
            self.doc_ids.first_gt_in_range(eq, after_doc_id)
        }
    }

    /// Computes `(same_key_tail, smaller_keys_end)` for `(key DESC, doc_id ASC)`
    /// keyset pagination strictly after `(key, after_doc_id)`.
    #[inline]
    pub fn keyset_start_desc(&self, key: i64, after_doc_id: u32) -> (Range<usize>, usize) {
        let eq = self.eq_range(key);
        let tail = if eq.is_empty() {
            0..0
        } else {
            let start = self.doc_ids.first_gt_in_range(eq.clone(), after_doc_id);
            start..eq.end
        };
        (tail, eq.start)
    }

    /// Visits `range` in `(key DESC, doc_id ASC)` order, invoking `f(idx, doc_id)`
    /// until `f` returns `false` or the range is exhausted.
    pub fn for_each_desc_tie_asc(
        &self,
        range: Range<usize>,
        mut f: impl FnMut(usize, u32) -> bool,
    ) {
        let start = range.start.min(self.len());
        let mut end = range.end.min(self.len());
        while end > start {
            let key = self.key_unchecked(end - 1);
            let run_start = start
                + partition_point(end - start, |i| self.key_unchecked(start + i) < key);
            for idx in run_start..end {
                if !f(idx, self.doc_ids.get(idx).unwrap_or(0)) {
                    return;
                }
            }
            end = run_start;
        }
    }

    /// Visits consecutive equal-key runs in ascending key order (`GROUP BY` pushdown).
    pub fn for_each_key_run(&self, mut f: impl FnMut(i64, DocIds<'a>)) {
        let n = self.len();
        let mut i = 0usize;
        while i < n {
            let key = self.key_unchecked(i);
            let mut j = i + 1;
            while j < n && self.key_unchecked(j) == key {
                j += 1;
            }
            f(key, self.doc_ids.slice(i..j));
            i = j;
        }
    }

    /// Returns document IDs where `field == value`.
    #[inline]
    pub fn eq(&self, value: i64) -> DocIds<'a> {
        self.doc_ids.slice(self.eq_range(value))
    }

    /// Returns document IDs where `field < value`.
    #[inline]
    pub fn lt(&self, value: i64) -> DocIds<'a> {
        self.doc_ids.slice(self.lt_range(value))
    }

    /// Returns document IDs where `field <= value`.
    #[inline]
    pub fn lte(&self, value: i64) -> DocIds<'a> {
        self.doc_ids.slice(self.lte_range(value))
    }

    /// Returns document IDs where `field > value`.
    #[inline]
    pub fn gt(&self, value: i64) -> DocIds<'a> {
        self.doc_ids.slice(self.gt_range(value))
    }

    /// Returns document IDs where `field >= value`.
    #[inline]
    pub fn gte(&self, value: i64) -> DocIds<'a> {
        self.doc_ids.slice(self.gte_range(value))
    }

    /// Returns document IDs where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between(&self, low: i64, high: i64) -> DocIds<'a> {
        self.doc_ids.slice(self.between_range(low, high))
    }
}

/// Double-ended iterator over `(i64, u32)` entries in an [`IntTable`].
#[derive(Debug, Clone)]
pub struct IntTableIter<'a> {
    table: IntTable<'a>,
    front: usize,
    back: usize,
}

impl Iterator for IntTableIter<'_> {
    type Item = (i64, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((self.table.key_unchecked(idx), self.table.doc_ids.get(idx)?))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.back - self.front;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for IntTableIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((self.table.key_unchecked(idx), self.table.doc_ids.get(idx)?))
    }
}

impl ExactSizeIterator for IntTableIter<'_> {}
impl FusedIterator for IntTableIter<'_> {}
