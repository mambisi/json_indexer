//! Zero-copy [`DocIds`], 3-state [`PresenceView`] bitmaps, inverse [`RankIndex`],
//! and shared range-complement helpers.

use std::iter::FusedIterator;
use std::ops::Range;

use super::encoding::{
    count_bitmap_bits, get_bitmap_bit, partition_point, read_u16_le, read_u32_le, read_u64_le,
};
use super::{RANK_FLAG_U16, RANK_FLAG_U32};

// ============================================================================
// Zero-Copy DocId Slice & Iterator
// ============================================================================

/// Zero-copy view over a contiguous array of little-endian `u32` document IDs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DocIds<'a> {
    bytes: &'a [u8],
}

impl<'a> DocIds<'a> {
    /// Creates an empty `DocIds` slice.
    #[inline]
    pub const fn empty() -> Self {
        Self { bytes: &[] }
    }

    /// Constructs a `DocIds` from a byte slice whose length is a multiple of 4.
    #[inline]
    pub(crate) fn from_bytes(bytes: &'a [u8]) -> Self {
        debug_assert!(bytes.len().is_multiple_of(4));
        Self { bytes }
    }

    /// Returns the number of document IDs in this slice.
    #[inline]
    pub const fn len(&self) -> usize {
        self.bytes.len() / 4
    }

    /// Returns `true` if this slice contains no document IDs.
    #[inline]
    pub const fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    /// Returns the document ID at `index`, or `None` if out of bounds.
    #[inline]
    pub fn get(&self, index: usize) -> Option<u32> {
        let off = index.checked_mul(4)?;
        if off + 4 <= self.bytes.len() {
            Some(read_u32_le(self.bytes, off))
        } else {
            None
        }
    }

    /// Returns a sub-slice of document IDs for `range`.
    #[inline]
    pub fn slice(&self, range: Range<usize>) -> Self {
        let len = self.len();
        let start = range.start.min(len);
        let end = range.end.min(len);
        if start >= end {
            Self::empty()
        } else {
            Self::from_bytes(&self.bytes[start * 4..end * 4])
        }
    }

    /// Returns a double-ended, exact-size iterator over the document IDs.
    #[inline]
    pub fn iter(&self) -> DocIdsIter<'a> {
        DocIdsIter { bytes: self.bytes }
    }

    /// Materializes all document IDs into a new `Vec<u32>`.
    pub fn to_vec(self) -> Vec<u32> {
        let mut out = Vec::with_capacity(self.len());
        self.copy_into(&mut out);
        out
    }

    /// Appends all document IDs into `out`, reserving exact capacity upfront.
    pub fn copy_into(&self, out: &mut Vec<u32>) {
        out.reserve(self.len());
        let (chunks, _) = self.bytes.as_chunks::<4>();
        for &chunk in chunks {
            out.push(u32::from_le_bytes(chunk));
        }
    }

    /// Binary searches a sorted ascending run of `doc_ids` for the first position
    /// whose `doc_id > after_doc_id` (used for keyset pagination).
    #[inline]
    pub(crate) fn first_gt_in_range(&self, range: Range<usize>, after_doc_id: u32) -> usize {
        let lo = range.start;
        let len = range.end.saturating_sub(lo);
        lo + partition_point(len, |i| read_u32_le(self.bytes, (lo + i) * 4) <= after_doc_id)
    }
}

impl<'a> IntoIterator for DocIds<'a> {
    type Item = u32;
    type IntoIter = DocIdsIter<'a>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        self.iter()
    }
}

/// Double-ended, zero-copy iterator yielding `u32` document IDs from [`DocIds`].
#[derive(Debug, Clone)]
pub struct DocIdsIter<'a> {
    bytes: &'a [u8],
}

impl Iterator for DocIdsIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        if self.bytes.len() < 4 {
            return None;
        }
        let val = read_u32_le(self.bytes, 0);
        self.bytes = &self.bytes[4..];
        Some(val)
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.bytes.len() / 4;
        (n, Some(n))
    }
}

impl DoubleEndedIterator for DocIdsIter<'_> {
    #[inline]
    fn next_back(&mut self) -> Option<u32> {
        if self.bytes.len() < 4 {
            return None;
        }
        let split = self.bytes.len() - 4;
        let val = read_u32_le(self.bytes, split);
        self.bytes = &self.bytes[..split];
        Some(val)
    }
}

impl ExactSizeIterator for DocIdsIter<'_> {
    #[inline]
    fn len(&self) -> usize {
        self.bytes.len() / 4
    }
}

impl FusedIterator for DocIdsIter<'_> {}

// ============================================================================
// 3-State Presence View (`present` vs `null` vs `missing`) & Bitmap Iterators
// ============================================================================

#[derive(Debug, Clone, Copy)]
pub(crate) enum PresentStorage<'a> {
    All,
    None,
    Bitmap(&'a [u8]),
}

/// Zero-copy 3-state presence metadata (`present` vs `null` vs `missing`) and
/// multi-value flag for a single indexed field.
#[derive(Debug, Clone, Copy)]
pub struct PresenceView<'a> {
    doc_count: u32,
    present: PresentStorage<'a>,
    null_bitmap: Option<&'a [u8]>,
    is_multivalue: bool,
}

impl<'a> PresenceView<'a> {
    #[inline]
    pub(crate) const fn new(
        doc_count: u32,
        present: PresentStorage<'a>,
        null_bitmap: Option<&'a [u8]>,
        is_multivalue: bool,
    ) -> Self {
        Self {
            doc_count,
            present,
            null_bitmap,
            is_multivalue,
        }
    }

    /// Returns total document count of the SSTable.
    #[inline]
    pub const fn doc_count(&self) -> u32 {
        self.doc_count
    }

    /// Returns `true` if this field indexes multi-valued JSON arrays.
    #[inline]
    pub const fn is_multivalue(&self) -> bool {
        self.is_multivalue
    }

    /// Returns `true` if every document `0..doc_count` has a present non-null value.
    #[inline]
    pub const fn is_all_present(&self) -> bool {
        matches!(self.present, PresentStorage::All)
    }

    /// Returns `true` if any document in this table has an explicit JSON `null`.
    #[inline]
    pub const fn has_nulls(&self) -> bool {
        self.null_bitmap.is_some()
    }

    /// Returns the raw `present_bitmap` slice if stored explicitly on disk.
    #[inline]
    pub const fn present_bitmap_bytes(&self) -> Option<&'a [u8]> {
        match self.present {
            PresentStorage::Bitmap(b) => Some(b),
            _ => None,
        }
    }

    /// Returns the raw `null_bitmap` slice if stored explicitly on disk.
    #[inline]
    pub const fn null_bitmap_bytes(&self) -> Option<&'a [u8]> {
        self.null_bitmap
    }

    /// Returns `true` if `doc_id` has an explicit JSON `null` for this field.
    #[inline]
    pub fn is_null(&self, doc_id: u32) -> bool {
        doc_id < self.doc_count
            && self
                .null_bitmap
                .is_some_and(|bits| get_bitmap_bit(bits, doc_id))
    }

    /// Returns `true` if `doc_id` has a present non-null scalar or array (including `[]`).
    #[inline]
    pub fn is_present(&self, doc_id: u32) -> bool {
        if doc_id >= self.doc_count {
            return false;
        }
        match self.present {
            PresentStorage::All => true,
            PresentStorage::None => false,
            PresentStorage::Bitmap(bits) => get_bitmap_bit(bits, doc_id),
        }
    }

    /// Returns `true` if `doc_id` omits this field completely (neither present nor `null`).
    #[inline]
    pub fn is_missing(&self, doc_id: u32) -> bool {
        doc_id < self.doc_count && !self.is_present(doc_id) && !self.is_null(doc_id)
    }

    /// Returns the number of documents where this field is present and non-null.
    #[inline]
    pub fn present_doc_count(&self) -> usize {
        match self.present {
            PresentStorage::All => self.doc_count as usize,
            PresentStorage::None => 0,
            PresentStorage::Bitmap(bits) => count_bitmap_bits(bits, self.doc_count as usize),
        }
    }

    /// Returns the number of documents where this field is explicit JSON `null`.
    #[inline]
    pub fn null_doc_count(&self) -> usize {
        match self.null_bitmap {
            None => 0,
            Some(bits) => count_bitmap_bits(bits, self.doc_count as usize),
        }
    }

    /// Returns the number of documents where this field is absent (`IS_MISSING`).
    #[inline]
    pub fn missing_doc_count(&self) -> usize {
        (self.doc_count as usize)
            .saturating_sub(self.present_doc_count())
            .saturating_sub(self.null_doc_count())
    }

    /// Returns an ascending iterator of all `doc_id`s where this field is present non-null.
    #[inline]
    pub fn iter_present_doc_ids(&self) -> BitmapDocIdIter<'a> {
        match self.present {
            PresentStorage::All => BitmapDocIdIter::all(self.doc_count),
            PresentStorage::None => BitmapDocIdIter::empty(),
            PresentStorage::Bitmap(bits) => BitmapDocIdIter::from_bitmap(bits, self.doc_count),
        }
    }

    /// Returns an ascending iterator of all `doc_id`s where this field is explicit JSON `null`.
    #[inline]
    pub fn iter_null_doc_ids(&self) -> BitmapDocIdIter<'a> {
        match self.null_bitmap {
            None => BitmapDocIdIter::empty(),
            Some(bits) => BitmapDocIdIter::from_bitmap(bits, self.doc_count),
        }
    }

    /// Returns an ascending iterator of all `doc_id`s where this field is absent (`IS_MISSING`).
    #[inline]
    pub fn iter_missing_doc_ids(&self) -> MissingDocIdIter<'a> {
        MissingDocIdIter::new(*self)
    }
}

/// Zero-allocation ascending iterator over set bits in a presence or null bitmap.
#[derive(Debug, Clone)]
pub struct BitmapDocIdIter<'a> {
    mode: BitmapIterMode<'a>,
}

#[derive(Debug, Clone)]
enum BitmapIterMode<'a> {
    All {
        next: u32,
        end: u32,
    },
    Bits {
        bytes: &'a [u8],
        doc_count: u32,
        word_idx: usize,
        cur_word: u64,
    },
}

impl<'a> BitmapDocIdIter<'a> {
    #[inline]
    const fn empty() -> Self {
        Self {
            mode: BitmapIterMode::All { next: 0, end: 0 },
        }
    }

    #[inline]
    const fn all(doc_count: u32) -> Self {
        Self {
            mode: BitmapIterMode::All {
                next: 0,
                end: doc_count,
            },
        }
    }

    #[inline]
    fn from_bitmap(bytes: &'a [u8], doc_count: u32) -> Self {
        let cur_word = load_bitmap_word(bytes, 0, doc_count);
        Self {
            mode: BitmapIterMode::Bits {
                bytes,
                doc_count,
                word_idx: 0,
                cur_word,
            },
        }
    }
}

#[inline]
fn load_bitmap_word(bytes: &[u8], word_idx: usize, doc_count: u32) -> u64 {
    let base_bit = word_idx * 64;
    if base_bit >= doc_count as usize {
        return 0;
    }
    let byte_off = word_idx * 8;
    let raw = if byte_off + 8 <= bytes.len() {
        read_u64_le(bytes, byte_off)
    } else {
        let mut tmp = [0u8; 8];
        let avail = bytes.len().saturating_sub(byte_off).min(8);
        if avail > 0 {
            tmp[..avail].copy_from_slice(&bytes[byte_off..byte_off + avail]);
        }
        u64::from_le_bytes(tmp)
    };
    let rem = (doc_count as usize) - base_bit;
    if rem < 64 {
        raw & ((1u64 << rem) - 1)
    } else {
        raw
    }
}

impl Iterator for BitmapDocIdIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        match &mut self.mode {
            BitmapIterMode::All { next, end } => {
                if *next < *end {
                    let id = *next;
                    *next += 1;
                    Some(id)
                } else {
                    None
                }
            }
            BitmapIterMode::Bits {
                bytes,
                doc_count,
                word_idx,
                cur_word,
            } => {
                while *cur_word == 0 {
                    *word_idx += 1;
                    if *word_idx * 64 >= *doc_count as usize {
                        return None;
                    }
                    *cur_word = load_bitmap_word(bytes, *word_idx, *doc_count);
                }
                let tz = cur_word.trailing_zeros();
                *cur_word &= *cur_word - 1;
                Some((*word_idx as u32) * 64 + tz)
            }
        }
    }
}

impl FusedIterator for BitmapDocIdIter<'_> {}

/// Zero-allocation ascending iterator yielding `doc_id`s where a field is absent
/// (`!is_present && !is_null`), scanning 64 docs per CPU word.
#[derive(Debug, Clone)]
pub struct MissingDocIdIter<'a> {
    presence: PresenceView<'a>,
    word_idx: usize,
    cur_word: u64,
}

impl<'a> MissingDocIdIter<'a> {
    #[inline]
    fn new(presence: PresenceView<'a>) -> Self {
        let cur_word = Self::load_missing_word(&presence, 0);
        Self {
            presence,
            word_idx: 0,
            cur_word,
        }
    }

    #[inline]
    fn load_missing_word(p: &PresenceView<'_>, word_idx: usize) -> u64 {
        let base_bit = word_idx * 64;
        if base_bit >= p.doc_count as usize || matches!(p.present, PresentStorage::All) {
            return 0;
        }
        let rem = (p.doc_count as usize) - base_bit;
        let valid_mask = if rem < 64 {
            (1u64 << rem) - 1
        } else {
            u64::MAX
        };
        let pres_word = match p.present {
            PresentStorage::All => valid_mask,
            PresentStorage::None => 0,
            PresentStorage::Bitmap(bits) => load_bitmap_word(bits, word_idx, p.doc_count),
        };
        let null_word = match p.null_bitmap {
            None => 0,
            Some(bits) => load_bitmap_word(bits, word_idx, p.doc_count),
        };
        !(pres_word | null_word) & valid_mask
    }
}

impl Iterator for MissingDocIdIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        while self.cur_word == 0 {
            self.word_idx += 1;
            if self.word_idx * 64 >= self.presence.doc_count as usize {
                return None;
            }
            self.cur_word = Self::load_missing_word(&self.presence, self.word_idx);
        }
        let tz = self.cur_word.trailing_zeros();
        self.cur_word &= self.cur_word - 1;
        Some((self.word_idx as u32) * 64 + tz)
    }
}

impl FusedIterator for MissingDocIdIter<'_> {}

// ============================================================================
// FieldTable Enum & Shared Range Complement Helper
// ============================================================================

/// Builds the complementary rank intervals within `0..limit` from sorted,
/// non-overlapping `excluded` ranges.
pub(crate) fn complement_ranges(excluded: &[Range<usize>], limit: usize) -> Vec<Range<usize>> {
    let mut out = Vec::with_capacity(excluded.len() + 1);
    let mut cursor = 0usize;
    for r in excluded {
        if r.start > cursor {
            out.push(cursor..r.start.min(limit));
        }
        cursor = cursor.max(r.end);
    }
    if cursor < limit {
        out.push(cursor..limit);
    }
    out
}


// ============================================================================
// Inverse Rank Array (IntTable & FloatTable)
// ============================================================================

#[derive(Debug, Clone, Copy)]
pub(crate) enum RankIndex<'a> {
    None,
    U16(&'a [u8]),
    U32(&'a [u8]),
}

impl<'a> RankIndex<'a> {
    #[inline]
    pub(crate) fn from_flag(rank_flag: u8, bytes: &'a [u8]) -> Option<Self> {
        match rank_flag {
            0 => Some(Self::None),
            RANK_FLAG_U16 => Some(Self::U16(bytes)),
            RANK_FLAG_U32 => Some(Self::U32(bytes)),
            _ => None,
        }
    }

    #[inline]
    pub(crate) const fn is_present(&self) -> bool {
        !matches!(self, Self::None)
    }

    #[inline]
    pub(crate) fn rank_of(&self, doc_id: u32, entry_count: usize) -> Option<usize> {
        let idx = doc_id as usize;
        match *self {
            Self::None => None,
            Self::U16(bytes) => {
                let off = idx.checked_mul(2)?;
                if off + 2 > bytes.len() {
                    return None;
                }
                let r = read_u16_le(bytes, off);
                if r == u16::MAX {
                    None
                } else {
                    let ru = r as usize;
                    if ru < entry_count { Some(ru) } else { None }
                }
            }
            Self::U32(bytes) => {
                let off = idx.checked_mul(4)?;
                if off + 4 > bytes.len() {
                    return None;
                }
                let r = read_u32_le(bytes, off);
                if r == u32::MAX {
                    None
                } else {
                    let ru = r as usize;
                    if ru < entry_count { Some(ru) } else { None }
                }
            }
        }
    }
}

