//! Zero-copy sorted SoA [`StringTable`] with [`prefix8`] acceleration,
//! multi-branch `ILIKE`, SWAR `CONTAINS`, keyset pagination, and run-length `GROUP BY`.

use std::cmp::Ordering;
use std::iter::FusedIterator;
use std::ops::Range;

use super::CompactStrRef;
use super::encoding::{
    contains_bytes_swar, galloping_partition_point, glob_match, glob_match_ci, partition_point,
    prefix8, read_u32_le, read_u64_be, read_u64_le,
};
use super::presence::{DocIds, PresenceView, RankIndex, complement_ranges};

/// Internal physical storage of a [`StringTable`].
#[derive(Debug, Clone, Copy)]
pub(crate) enum StringData<'a> {
    /// Default encoding: `prefix8: [u64; N]` (LE) + `str_offsets: [u32; N + 1]` + `blob: [u8]`.
    Blob {
        prefix8s: &'a [u8],
        str_offsets: &'a [u8],
        blob: &'a [u8],
    },
    /// Compact encoding when every string has byte length `<= 8`:
    /// `inline8: [[u8; 8]; N]` (raw UTF-8 zero-padded on right) + `lens: [u8; N]`.
    InlineShort {
        inline8: &'a [u8],
        lens: &'a [u8],
    },
    /// Zero-copy raw-reference encoding for long string columns (`max_len > 8`):
    /// unescaped strings borrow directly from pre-validated UTF-8 `raw_docs`.
    RawRef {
        prefix8s: &'a [u8],
        offsets: &'a [u8],
        lens_and_flags: &'a [u8],
        raw_docs: &'a str,
        escaped_blob: &'a [u8],
    },
}

/// Zero-copy sorted SoA table for UTF-8 string fields.
#[derive(Debug, Clone, Copy)]
pub struct StringTable<'a> {
    pub(crate) data: StringData<'a>,
    pub(crate) doc_ids: DocIds<'a>,
    pub(crate) ranks: RankIndex<'a>,
    pub(crate) presence: PresenceView<'a>,
}

impl<'a> StringTable<'a> {
    /// Returns the number of indexed string entries.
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

    /// Returns the string value for `doc_id` in $O(1)$ time via the inverse rank index
    /// (zero JSON parsing), or `None` if the document is missing, `null`, or multi-valued.
    #[inline]
    pub fn value_for_doc(&self, doc_id: u32) -> Option<&'a str> {
        self.rank_of(doc_id).and_then(|rank| self.str_at(rank))
    }

    #[inline]
    fn prefix8_unchecked(&self, idx: usize) -> u64 {
        match self.data {
            StringData::Blob { prefix8s, .. } | StringData::RawRef { prefix8s, .. } => {
                read_u64_le(prefix8s, idx * 8)
            }
            StringData::InlineShort { inline8, .. } => read_u64_be(inline8, idx * 8),
        }
    }

    /// Returns the inline 8-byte big-endian prefix at `index`, or `None` if out of bounds.
    #[inline]
    pub fn prefix8_at(&self, index: usize) -> Option<u64> {
        if index < self.len() {
            Some(self.prefix8_unchecked(index))
        } else {
            None
        }
    }

    /// Returns the raw UTF-8 bytes of the string at sorted position `index`.
    #[inline]
    pub fn str_bytes_at(&self, index: usize) -> Option<&'a [u8]> {
        if index >= self.len() {
            return None;
        }
        match self.data {
            StringData::Blob {
                str_offsets, blob, ..
            } => {
                let start = read_u32_le(str_offsets, index * 4) as usize;
                let end = read_u32_le(str_offsets, (index + 1) * 4) as usize;
                if start <= end && end <= blob.len() {
                    Some(&blob[start..end])
                } else {
                    None
                }
            }
            StringData::InlineShort { inline8, lens } => {
                let len = *lens.get(index)? as usize;
                if len <= 8 {
                    let start = index * 8;
                    Some(&inline8[start..start + len])
                } else {
                    None
                }
            }
            StringData::RawRef {
                offsets,
                lens_and_flags,
                raw_docs,
                escaped_blob,
                ..
            } => {
                let start = read_u32_le(offsets, index * 4) as usize;
                let lf = read_u32_le(lens_and_flags, index * 4);
                let len = (lf & !CompactStrRef::ESCAPED_FLAG) as usize;
                let end = start.checked_add(len)?;
                if (lf & CompactStrRef::ESCAPED_FLAG) != 0 {
                    escaped_blob.get(start..end)
                } else {
                    raw_docs.as_bytes().get(start..end)
                }
            }
        }
    }

    /// Returns the string slice at sorted position `index`, or `None` if out of bounds.
    #[inline]
    pub fn str_at(&self, index: usize) -> Option<&'a str> {
        if index >= self.len() {
            return None;
        }
        if let StringData::RawRef {
            offsets,
            lens_and_flags,
            raw_docs,
            escaped_blob,
            ..
        } = self.data
        {
            let start = read_u32_le(offsets, index * 4) as usize;
            let lf = read_u32_le(lens_and_flags, index * 4);
            let len = (lf & !CompactStrRef::ESCAPED_FLAG) as usize;
            let end = start.checked_add(len)?;
            return if (lf & CompactStrRef::ESCAPED_FLAG) != 0 {
                std::str::from_utf8(escaped_blob.get(start..end)?).ok()
            } else {
                raw_docs.get(start..end)
            };
        }
        std::str::from_utf8(self.str_bytes_at(index)?).ok()
    }

    /// Returns the lexicographically smallest string key in $O(1)$ time.
    #[inline]
    pub fn min_key(&self) -> Option<&'a str> {
        self.str_at(0)
    }

    /// Returns the lexicographically largest string key in $O(1)$ time.
    #[inline]
    pub fn max_key(&self) -> Option<&'a str> {
        self.len().checked_sub(1).and_then(|i| self.str_at(i))
    }

    /// Returns the `doc_id` at sorted position `index`.
    #[inline]
    pub fn doc_id_at(&self, index: usize) -> Option<u32> {
        self.doc_ids.get(index)
    }

    /// Returns all document IDs in ascending lexicographical `(key, doc_id)` order.
    #[inline]
    pub const fn doc_ids(&self) -> DocIds<'a> {
        self.doc_ids
    }

    /// Returns a double-ended iterator over `(&str, doc_id)` pairs in sorted order.
    #[inline]
    pub fn iter(&self) -> StringTableIter<'a> {
        StringTableIter {
            table: *self,
            front: 0,
            back: self.len(),
        }
    }

    /// Returns the byte length of entry `idx` in $O(1)$ without touching `raw_docs` or `blob`.
    #[inline]
    pub fn str_len_at(&self, idx: usize) -> Option<usize> {
        if idx >= self.len() {
            return None;
        }
        match self.data {
            StringData::Blob { str_offsets, .. } => {
                let start = read_u32_le(str_offsets, idx * 4) as usize;
                let end = read_u32_le(str_offsets, (idx + 1) * 4) as usize;
                end.checked_sub(start)
            }
            StringData::InlineShort { lens, .. } => lens.get(idx).map(|&l| l as usize),
            StringData::RawRef { lens_and_flags, .. } => {
                let lf = read_u32_le(lens_and_flags, idx * 4);
                Some((lf & !CompactStrRef::ESCAPED_FLAG) as usize)
            }
        }
    }

    #[inline]
    fn cmp_entry(&self, idx: usize, needle_p8: u64, needle: &[u8]) -> Ordering {
        match self.prefix8_unchecked(idx).cmp(&needle_p8) {
            Ordering::Equal => {
                if needle.len() <= 8 && (needle.is_empty() || needle[needle.len() - 1] != 0) {
                    self.str_len_at(idx).unwrap_or(0).cmp(&needle.len())
                } else {
                    self.str_bytes_at(idx).unwrap_or(&[]).cmp(needle)
                }
            }
            other => other,
        }
    }

    #[inline]
    fn lower_bound_from(&self, start: usize, needle: &[u8]) -> usize {
        let rem = self.len().saturating_sub(start);
        let p8 = prefix8(needle);
        let short_non_nul =
            needle.len() <= 8 && (needle.is_empty() || needle[needle.len() - 1] != 0);
        if short_non_nul {
            return start
                + match self.data {
                    StringData::Blob { prefix8s, .. } | StringData::RawRef { prefix8s, .. } => {
                        partition_point(rem, |i| read_u64_le(prefix8s, (start + i) * 8) < p8)
                    }
                    StringData::InlineShort { inline8, .. } => {
                        partition_point(rem, |i| read_u64_be(inline8, (start + i) * 8) < p8)
                    }
                };
        }
        start
            + partition_point(rem, |i| {
                self.cmp_entry(start + i, p8, needle) == Ordering::Less
            })
    }

    #[inline]
    fn upper_bound(&self, needle: &[u8]) -> usize {
        let p8 = prefix8(needle);
        partition_point(self.len(), |i| {
            self.cmp_entry(i, p8, needle) != Ordering::Greater
        })
    }

    /// Returns the sorted rank range `lo..hi` where `field == value`.
    #[inline]
    pub fn eq_range(&self, value: &str) -> Range<usize> {
        self.eq_range_from(0, value)
    }

    #[inline]
    fn eq_range_from(&self, start: usize, value: &str) -> Range<usize> {
        let needle = value.as_bytes();
        if matches!(self.data, StringData::InlineShort { .. }) && needle.len() > 8 {
            let pos = self.lower_bound_from(start, needle);
            return pos..pos;
        }
        let p8 = prefix8(needle);
        let lo = self.lower_bound_from(start, needle);
        if lo == self.len() || self.cmp_entry(lo, p8, needle) != Ordering::Equal {
            return lo..lo;
        }
        let next = lo + 1;
        let hi = next
            + galloping_partition_point(self.len() - next, |i| {
                self.cmp_entry(next + i, p8, needle) == Ordering::Equal
            });
        lo..hi
    }

    /// Returns the two complementary rank ranges where `field != value` in $O(\log N)$.
    #[inline]
    pub fn ne_ranges(&self, value: &str) -> (Range<usize>, Range<usize>) {
        let eq = self.eq_range(value);
        (0..eq.start, eq.end..self.len())
    }

    /// Returns sorted, disjoint rank ranges for `sorted_unique_keys` using
    /// monotonic narrowing binary search.
    pub fn in_ranges_sorted(&self, sorted_unique_keys: &[&str]) -> Vec<Range<usize>> {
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
    pub fn not_in_ranges_sorted(&self, sorted_unique_keys: &[&str]) -> Vec<Range<usize>> {
        let excluded = self.in_ranges_sorted(sorted_unique_keys);
        complement_ranges(&excluded, self.len())
    }

    /// Computes the index range `lo..hi` of all entries starting with `prefix`.
    pub fn prefix_range_indices(&self, prefix: &str) -> Range<usize> {
        if prefix.is_empty() {
            return 0..self.len();
        }
        let pbytes = prefix.as_bytes();
        if matches!(self.data, StringData::InlineShort { .. }) && pbytes.len() > 8 {
            return 0..0;
        }
        let p8 = prefix8(pbytes);
        let lo = self.lower_bound_from(0, pbytes);
        if lo == self.len() {
            return lo..lo;
        }

        let hi = if pbytes.len() <= 8 {
            let mask = if pbytes.len() == 8 {
                u64::MAX
            } else {
                !0u64 << ((8 - pbytes.len()) * 8)
            };
            lo + galloping_partition_point(self.len() - lo, |i| {
                (self.prefix8_unchecked(lo + i) & mask) == p8
            })
        } else {
            lo + galloping_partition_point(self.len() - lo, |i| {
                let idx = lo + i;
                self.prefix8_unchecked(idx) == p8
                    && self
                        .str_bytes_at(idx)
                        .is_some_and(|s| s.starts_with(pbytes))
            })
        };
        lo..hi
    }

    /// Returns document IDs where `field == value`.
    #[inline]
    pub fn eq(&self, value: &str) -> DocIds<'a> {
        self.doc_ids.slice(self.eq_range(value))
    }

    /// Returns document IDs where `field < value` (lexicographical UTF-8 order).
    #[inline]
    pub fn lt(&self, value: &str) -> DocIds<'a> {
        let hi = self.lower_bound_from(0, value.as_bytes());
        self.doc_ids.slice(0..hi)
    }

    /// Returns document IDs where `field <= value`.
    #[inline]
    pub fn lte(&self, value: &str) -> DocIds<'a> {
        let hi = self.upper_bound(value.as_bytes());
        self.doc_ids.slice(0..hi)
    }

    /// Returns document IDs where `field > value`.
    #[inline]
    pub fn gt(&self, value: &str) -> DocIds<'a> {
        let lo = self.upper_bound(value.as_bytes());
        self.doc_ids.slice(lo..self.len())
    }

    /// Returns document IDs where `field >= value`.
    #[inline]
    pub fn gte(&self, value: &str) -> DocIds<'a> {
        let lo = self.lower_bound_from(0, value.as_bytes());
        self.doc_ids.slice(lo..self.len())
    }

    /// Returns document IDs where `low <= field <= high` (inclusive).
    #[inline]
    pub fn between(&self, low: &str, high: &str) -> DocIds<'a> {
        if low > high {
            return DocIds::empty();
        }
        let lo = self.lower_bound_from(0, low.as_bytes());
        let hi_bytes = high.as_bytes();
        let hi_p8 = prefix8(hi_bytes);
        let hi = lo
            + partition_point(self.len() - lo, |i| {
                self.cmp_entry(lo + i, hi_p8, hi_bytes) != Ordering::Greater
            });
        self.doc_ids.slice(lo..hi)
    }

    /// Returns document IDs for all strings starting with `prefix`.
    #[inline]
    pub fn prefix_range(&self, prefix: &str) -> DocIds<'a> {
        self.doc_ids.slice(self.prefix_range_indices(prefix))
    }

    /// Returns the first index strictly after `(key, after_doc_id)` in `(key ASC, doc_id ASC)` order.
    #[inline]
    pub fn keyset_start_asc(&self, key: &str, after_doc_id: u32) -> usize {
        let eq = self.eq_range(key);
        if eq.is_empty() {
            eq.start
        } else {
            self.doc_ids.first_gt_in_range(eq, after_doc_id)
        }
    }

    /// Computes `(same_key_tail, smaller_keys_end)` for `(key DESC, doc_id ASC)` keyset pagination.
    #[inline]
    pub fn keyset_start_desc(&self, key: &str, after_doc_id: u32) -> (Range<usize>, usize) {
        let eq = self.eq_range(key);
        let tail = if eq.is_empty() {
            0..0
        } else {
            let start = self.doc_ids.first_gt_in_range(eq.clone(), after_doc_id);
            start..eq.end
        };
        (tail, eq.start)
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
            let key_bytes = self.str_bytes_at(end - 1).unwrap_or(&[]);
            let key_p8 = prefix8(key_bytes);
            let run_start = start
                + partition_point(end - start, |i| {
                    self.cmp_entry(start + i, key_p8, key_bytes) == Ordering::Less
                });
            for idx in run_start..end {
                if !f(idx, self.doc_ids.get(idx).unwrap_or(0)) {
                    return;
                }
            }
            end = run_start;
        }
    }

    /// Visits consecutive equal-key runs in ascending lexicographical order (`GROUP BY` pushdown).
    pub fn for_each_key_run(&self, mut f: impl FnMut(&'a str, DocIds<'a>)) {
        let n = self.len();
        let mut i = 0usize;
        while i < n {
            let key = self.str_at(i).unwrap_or("");
            let key_p8 = self.prefix8_unchecked(i);
            let key_bytes = key.as_bytes();
            let mut j = i + 1;
            while j < n && self.cmp_entry(j, key_p8, key_bytes) == Ordering::Equal {
                j += 1;
            }
            f(key, self.doc_ids.slice(i..j));
            i = j;
        }
    }

    /// Returns a lazy, zero-allocation iterator of `doc_id`s matching case-sensitive glob `pattern`.
    pub fn like<'p>(&self, pattern: &'p str) -> LikeIter<'a, 'p> {
        let lit_len = pattern
            .bytes()
            .position(|b| b == b'*' || b == b'?')
            .unwrap_or(pattern.len());
        let literal_prefix = &pattern[..lit_len];
        let rest_pattern = &pattern[lit_len..];

        if rest_pattern.is_empty() {
            LikeIter {
                table: *self,
                range: self.eq_range(literal_prefix),
                mode: LikeMode::MatchAll,
            }
        } else if rest_pattern.bytes().all(|b| b == b'*') {
            LikeIter {
                table: *self,
                range: self.prefix_range_indices(literal_prefix),
                mode: LikeMode::MatchAll,
            }
        } else if !literal_prefix.is_empty() {
            LikeIter {
                table: *self,
                range: self.prefix_range_indices(literal_prefix),
                mode: LikeMode::Glob {
                    skip_prefix_bytes: lit_len,
                    rest_pattern,
                },
            }
        } else {
            LikeIter {
                table: *self,
                range: 0..self.len(),
                mode: LikeMode::Glob {
                    skip_prefix_bytes: 0,
                    rest_pattern: pattern,
                },
            }
        }
    }

    /// Returns a lazy iterator of `doc_id`s matching case-insensitive glob `pattern` (`ILIKE`).
    ///
    /// # Multi-Branch `prefix8` Acceleration (Zero Extra Index Bytes)
    ///
    /// When `pattern` starts with a non-empty ASCII literal prefix, enumerates
    /// up to `2^min(alpha_prefix_len, 4) <= 16` case-variant prefixes (e.g.
    /// `"juma"` .. `"JUMA"`), narrows each via $O(\log N)$ `prefix8` binary
    /// search, and runs [`glob_match_ci`] only on the resulting candidate ranges.
    pub fn ilike<'p>(&self, pattern: &'p str) -> ILikeIter<'a, 'p> {
        let lit_len = pattern
            .bytes()
            .position(|b| b == b'*' || b == b'?')
            .unwrap_or(pattern.len());
        let literal_prefix = &pattern[..lit_len];
        let rest_pattern = &pattern[lit_len..];

        // Pure wildcard ("*", "***"): match every entry without glob work.
        if literal_prefix.is_empty()
            && !rest_pattern.is_empty()
            && rest_pattern.bytes().all(|b| b == b'*')
        {
            return ILikeIter {
                table: *self,
                ranges: Vec::new(),
                range_idx: 0,
                cur_range: 0..self.len(),
                non_ascii_tail: 0..0,
                pattern,
                match_all: true,
            };
        }

        // Multi-branch prefix8 acceleration for non-empty ASCII literal prefixes.
        // Unicode `char::to_lowercase` has two non-ASCII characters whose lowercase starts
        // with an ASCII byte: Kelvin sign `K` (`U+212A` -> `'k'`) and dotted capital I `İ`
        // (`U+0130` -> `'i' + '\u{0307}'`). To stay 100% lossless on Unicode case-folding:
        // - Stop extending the ASCII prefix before any `'k'`/`'i'` at position > 0 (so e.g.
        //   `"ak*"` seeks `"a*"`/`"A*"`, which already covers `"aKite"`), and
        // - When the first character is `'k'`/`'i'` AND the table contains any non-ASCII
        //   leading strings (`last_byte >= 0x80`), also scan the non-ASCII tail
        //   `lower_bound_from(0, &[0x80])..len` with `glob_match_ci`.
        if !literal_prefix.is_empty() && literal_prefix.as_bytes()[0].is_ascii() {
            let mut prefix_buf = [0u8; 8];
            let mut prefix_len = 0usize;
            let mut alpha_positions = [0usize; 4];
            let mut alpha_count = 0usize;

            for &b in literal_prefix.as_bytes() {
                if !b.is_ascii() || prefix_len >= 8 {
                    break;
                }
                let lower = b.to_ascii_lowercase();
                if prefix_len > 0 && matches!(lower, b'k' | b'i') {
                    break;
                }
                if b.is_ascii_alphabetic() {
                    if alpha_count >= 4 {
                        break;
                    }
                    alpha_positions[alpha_count] = prefix_len;
                    alpha_count += 1;
                }
                prefix_buf[prefix_len] = lower;
                prefix_len += 1;
            }

            if prefix_len > 0 {
                let branch_count = 1usize << alpha_count;
                let mut ranges = Vec::with_capacity(branch_count);
                let pure_prefix_covered = prefix_len == lit_len
                    && !rest_pattern.is_empty()
                    && rest_pattern.bytes().all(|b| b == b'*');

                for mask in 0..branch_count {
                    let mut variant = prefix_buf;
                    for (bit, &pos) in alpha_positions[..alpha_count].iter().enumerate() {
                        if (mask & (1 << bit)) != 0 {
                            variant[pos] = variant[pos].to_ascii_uppercase();
                        }
                    }
                    // Safe: every byte in `variant[..prefix_len]` is ASCII.
                    let var_str = std::str::from_utf8(&variant[..prefix_len])
                        .expect("ASCII prefix is valid UTF-8");
                    let r = self.prefix_range_indices(var_str);
                    if !r.is_empty() {
                        ranges.push(r);
                    }
                }
                ranges.sort_unstable_by_key(|r| r.start);

                let non_ascii_tail = if matches!(prefix_buf[0], b'k' | b'i')
                    && !self.is_empty()
                    && (self.prefix8_unchecked(self.len() - 1) >> 56) >= 0x80
                {
                    let start = self.lower_bound_from(0, &[0x80]);
                    start..self.len()
                } else {
                    0..0
                };

                return ILikeIter {
                    table: *self,
                    ranges,
                    range_idx: 0,
                    cur_range: 0..0,
                    non_ascii_tail,
                    pattern,
                    match_all: pure_prefix_covered,
                };
            }
        }

        // Leading wildcard or non-ASCII start: full table scan with `glob_match_ci`.
        ILikeIter {
            table: *self,
            ranges: Vec::new(),
            range_idx: 0,
            cur_range: 0..self.len(),
            non_ascii_tail: 0..0,
            pattern,
            match_all: false,
        }
    }

    /// Returns `true` if `ilike(pattern)` can narrow candidates via `prefix8`
    /// multi-branch binary search rather than a full table scan (used by `EXPLAIN`).
    #[inline]
    pub fn ilike_uses_prefix_branches(pattern: &str) -> bool {
        let lit_len = pattern
            .bytes()
            .position(|b| b == b'*' || b == b'?')
            .unwrap_or(pattern.len());
        lit_len > 0 && pattern.as_bytes()[0].is_ascii()
    }

    /// Returns a lazy, zero-allocation iterator of `doc_id`s whose string value
    /// contains `needle` as a case-sensitive substring (`CONTAINS`).
    ///
    /// Skips strings shorter than `needle.len()` in $O(1)$ without touching
    /// `raw_docs` or `string_blob`, then scans candidates via [`contains_bytes_swar`].
    #[inline]
    pub fn contains<'p>(&self, needle: &'p str) -> ContainsIter<'a, 'p> {
        ContainsIter {
            table: *self,
            range: 0..self.len(),
            needle: needle.as_bytes(),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum LikeMode<'p> {
    MatchAll,
    Glob {
        skip_prefix_bytes: usize,
        rest_pattern: &'p str,
    },
}

/// Lazy, zero-allocation iterator of matching `doc_id`s produced by [`StringTable::like`].
#[derive(Debug, Clone)]
pub struct LikeIter<'a, 'p> {
    table: StringTable<'a>,
    range: Range<usize>,
    mode: LikeMode<'p>,
}

impl Iterator for LikeIter<'_, '_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        match self.mode {
            LikeMode::MatchAll => {
                let idx = self.range.next()?;
                self.table.doc_ids.get(idx)
            }
            LikeMode::Glob {
                skip_prefix_bytes,
                rest_pattern,
            } => {
                for idx in self.range.by_ref() {
                    if let Some(s) = self.table.str_at(idx)
                        && s.len() >= skip_prefix_bytes
                        && glob_match(rest_pattern, &s[skip_prefix_bytes..])
                    {
                        return self.table.doc_ids.get(idx);
                    }
                }
                None
            }
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let remaining = self.range.len();
        match self.mode {
            LikeMode::MatchAll => (remaining, Some(remaining)),
            LikeMode::Glob { .. } => (0, Some(remaining)),
        }
    }
}

impl FusedIterator for LikeIter<'_, '_> {}

/// Lazy iterator of matching `doc_id`s produced by [`StringTable::ilike`].
#[derive(Debug, Clone)]
pub struct ILikeIter<'a, 'p> {
    table: StringTable<'a>,
    ranges: Vec<Range<usize>>,
    range_idx: usize,
    cur_range: Range<usize>,
    non_ascii_tail: Range<usize>,
    pattern: &'p str,
    match_all: bool,
}

impl Iterator for ILikeIter<'_, '_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        loop {
            if let Some(idx) = self.cur_range.next() {
                if self.match_all {
                    return self.table.doc_ids.get(idx);
                }
                if let Some(s) = self.table.str_at(idx)
                    && glob_match_ci(self.pattern, s)
                {
                    return self.table.doc_ids.get(idx);
                }
                continue;
            }
            if self.range_idx < self.ranges.len() {
                self.cur_range = self.ranges[self.range_idx].clone();
                self.range_idx += 1;
                continue;
            }
            for idx in self.non_ascii_tail.by_ref() {
                if let Some(s) = self.table.str_at(idx)
                    && glob_match_ci(self.pattern, s)
                {
                    return self.table.doc_ids.get(idx);
                }
            }
            return None;
        }
    }
}

impl FusedIterator for ILikeIter<'_, '_> {}

/// Lazy, zero-allocation iterator of matching `doc_id`s produced by [`StringTable::contains`].
#[derive(Debug, Clone)]
pub struct ContainsIter<'a, 'p> {
    table: StringTable<'a>,
    range: Range<usize>,
    needle: &'p [u8],
}

impl Iterator for ContainsIter<'_, '_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        let nlen = self.needle.len();
        if nlen == 0 {
            let idx = self.range.next()?;
            return self.table.doc_ids.get(idx);
        }
        for idx in self.range.by_ref() {
            if self.table.str_len_at(idx).unwrap_or(0) < nlen {
                continue;
            }
            if let Some(bytes) = self.table.str_bytes_at(idx)
                && contains_bytes_swar(bytes, self.needle)
            {
                return self.table.doc_ids.get(idx);
            }
        }
        None
    }
}

impl FusedIterator for ContainsIter<'_, '_> {}

/// Double-ended iterator over `(&str, u32)` entries in a [`StringTable`].
#[derive(Debug, Clone)]
pub struct StringTableIter<'a> {
    table: StringTable<'a>,
    front: usize,
    back: usize,
}

impl<'a> Iterator for StringTableIter<'a> {
    type Item = (&'a str, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        let idx = self.front;
        self.front += 1;
        Some((
            self.table.str_at(idx).unwrap_or(""),
            self.table.doc_ids.get(idx)?,
        ))
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.back - self.front;
        (n, Some(n))
    }
}

impl<'a> DoubleEndedIterator for StringTableIter<'a> {
    #[inline]
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.front >= self.back {
            return None;
        }
        self.back -= 1;
        let idx = self.back;
        Some((
            self.table.str_at(idx).unwrap_or(""),
            self.table.doc_ids.get(idx)?,
        ))
    }
}

impl ExactSizeIterator for StringTableIter<'_> {}
impl FusedIterator for StringTableIter<'_> {}
