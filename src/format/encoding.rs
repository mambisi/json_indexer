//! Low-level encoding, binary search, glob/substring matching, bitmap, footer,
//! and 64-bit integrity checksum primitives for the `JIDX0004` SSTable format.

use crate::error::{Error, Result};

use super::{
    DocSpansMode, FOOTER_FLAG_DOC_OFFSETS_U32, FOOTER_FLAG_SPANS_U32, FOOTER_FLAG_SPANS_U64,
    FOOTER_SIZE, FORMAT_VERSION, HeaderInfo, KNOWN_FOOTER_FLAGS, MAGIC,
};

// ============================================================================
// Alignment, Bitmap & Safe Little-Endian / Big-Endian Decoders
// ============================================================================

/// Rounds `value` up to the next multiple of 8 bytes, returning `None` on overflow.
#[inline]
pub(crate) const fn align8_checked(value: usize) -> Option<usize> {
    match value.checked_add(7) {
        Some(v) => Some(v & !7),
        None => None,
    }
}

/// Rounds a `u64` up to the next multiple of 8 bytes, returning `None` on overflow.
#[inline]
pub(crate) const fn align8_u64_checked(value: u64) -> Option<u64> {
    match value.checked_add(7) {
        Some(v) => Some(v & !7),
        None => None,
    }
}

/// Appends zero bytes to `buf` until `buf.len()` is a multiple of 8.
#[inline]
pub(crate) fn pad_to_8(buf: &mut Vec<u8>) {
    let rem = buf.len() & 7;
    if rem != 0 {
        buf.resize(buf.len() + (8 - rem), 0);
    }
}

/// Returns the minimum byte length needed to store a 1-bit-per-doc bitmap for `doc_count` docs.
#[inline]
pub const fn bitmap_byte_len(doc_count: usize) -> usize {
    doc_count.div_ceil(8)
}

/// Returns the 8-byte aligned byte length of a 1-bit-per-doc bitmap for `doc_count` docs.
#[inline]
pub const fn bitmap_padded_len(doc_count: usize) -> Option<usize> {
    align8_checked(bitmap_byte_len(doc_count))
}

/// Sets bit `doc_id` (LSB-first) inside a presence or null bitmap.
#[inline]
pub fn set_bitmap_bit(bits: &mut [u8], doc_id: u32) {
    let idx = (doc_id as usize) >> 3;
    if let Some(byte) = bits.get_mut(idx) {
        *byte |= 1u8 << (doc_id & 7);
    }
}

/// Returns `true` if bit `doc_id` (LSB-first) is set inside `bits`.
#[inline]
pub fn get_bitmap_bit(bits: &[u8], doc_id: u32) -> bool {
    let idx = (doc_id as usize) >> 3;
    bits.get(idx)
        .is_some_and(|&byte| (byte & (1u8 << (doc_id & 7))) != 0)
}

/// Counts set bits in the first `doc_count` bit positions of `bits` using 64-bit `count_ones`.
#[inline]
pub(crate) fn count_bitmap_bits(bits: &[u8], doc_count: usize) -> usize {
    let full_bytes = doc_count >> 3;
    let rem_bits = doc_count & 7;
    let slice = &bits[..full_bytes.min(bits.len())];
    let (words, tail) = slice.as_chunks::<8>();
    let mut total = 0usize;
    for &w in words {
        total += u64::from_le_bytes(w).count_ones() as usize;
    }
    for &b in tail {
        total += b.count_ones() as usize;
    }
    if rem_bits > 0
        && let Some(&last) = bits.get(full_bytes)
    {
        let mask = (1u8 << rem_bits) - 1;
        total += (last & mask).count_ones() as usize;
    }
    total
}

#[inline]
pub(crate) fn read_u16_le(bytes: &[u8], off: usize) -> u16 {
    let arr: [u8; 2] = bytes[off..off + 2]
        .try_into()
        .expect("read_u16_le bounds verified");
    u16::from_le_bytes(arr)
}

#[inline]
pub(crate) fn read_u32_le(bytes: &[u8], off: usize) -> u32 {
    let arr: [u8; 4] = bytes[off..off + 4]
        .try_into()
        .expect("read_u32_le bounds verified");
    u32::from_le_bytes(arr)
}

#[inline]
pub(crate) fn read_i32_le(bytes: &[u8], off: usize) -> i32 {
    let arr: [u8; 4] = bytes[off..off + 4]
        .try_into()
        .expect("read_i32_le bounds verified");
    i32::from_le_bytes(arr)
}

#[inline]
pub(crate) fn read_u64_le(bytes: &[u8], off: usize) -> u64 {
    let arr: [u8; 8] = bytes[off..off + 8]
        .try_into()
        .expect("read_u64_le bounds verified");
    u64::from_le_bytes(arr)
}

#[inline]
pub(crate) fn read_u64_be(bytes: &[u8], off: usize) -> u64 {
    let arr: [u8; 8] = bytes[off..off + 8]
        .try_into()
        .expect("read_u64_be bounds verified");
    u64::from_be_bytes(arr)
}

#[inline]
pub(crate) fn read_i64_le(bytes: &[u8], off: usize) -> i64 {
    let arr: [u8; 8] = bytes[off..off + 8]
        .try_into()
        .expect("read_i64_le bounds verified");
    i64::from_le_bytes(arr)
}

// ============================================================================
// Branchless & Galloping Binary Search
// ============================================================================

/// Branchless binary search over a virtual sorted sequence of length `len`.
///
/// Returns the smallest index `i` in `0..=len` where `pred(i)` is `false`.
#[inline]
pub(crate) fn partition_point(len: usize, mut pred: impl FnMut(usize) -> bool) -> usize {
    let mut size = len;
    let mut base = 0usize;
    while size > 1 {
        let half = size / 2;
        let mid = base + half;
        base = if pred(mid) { mid } else { base };
        size -= half;
    }
    if size == 1 && pred(base) {
        base + 1
    } else {
        base
    }
}

/// Galloping (exponential) binary search optimized for short matching runs.
#[inline]
pub(crate) fn galloping_partition_point(len: usize, mut pred: impl FnMut(usize) -> bool) -> usize {
    if len == 0 || !pred(0) {
        return 0;
    }
    let mut lo = 0usize;
    let mut step = 1usize;
    loop {
        let next = lo.saturating_add(step);
        if next >= len {
            let start = lo + 1;
            return start + partition_point(len - start, |i| pred(start + i));
        }
        if !pred(next) {
            let start = lo + 1;
            return start + partition_point(next - start, |i| pred(start + i));
        }
        lo = next;
        step = step.saturating_mul(2);
    }
}

// ============================================================================
// Inline Prefix8, Glob (`LIKE` / `ILIKE`), and SWAR Substring (`CONTAINS`)
// ============================================================================

/// Packs the first 8 bytes of `s` into a big-endian `u64`, zero-padded on the right.
///
/// Big-endian byte order matches byte-by-byte lexicographical order, so
/// `prefix8(a) < prefix8(b)` guarantees `a < b` and `prefix8(a) > prefix8(b)`
/// guarantees `a > b`.
#[inline]
pub fn prefix8(s: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = s.len().min(8);
    buf[..n].copy_from_slice(&s[..n]);
    u64::from_be_bytes(buf)
}

/// Returns the byte length of a UTF-8 character given its leading byte.
#[inline]
const fn utf8_char_len(lead: u8) -> usize {
    if lead < 0x80 {
        1
    } else if lead < 0xE0 {
        2
    } else if lead < 0xF0 {
        3
    } else {
        4
    }
}

/// Matches `text` against a case-sensitive glob `pattern` (`*` and `?` wildcards).
///
/// Uses non-recursive $O(|text| \times |pattern|)$ two-pointer backtracking with
/// $O(1)$ stack and heap memory.
pub fn glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let mut pi = 0usize;
    let mut ti = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            while pi < p.len() && p[pi] == b'*' {
                pi += 1;
            }
            if pi == p.len() {
                return true;
            }
            star_pi = Some(pi);
            star_ti = ti;
        } else if pi < p.len() && p[pi] == b'?' {
            let ch_len = utf8_char_len(t[ti]);
            pi += 1;
            ti = (ti + ch_len).min(t.len());
        } else if pi < p.len() && p[pi] == t[ti] {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            let ch_len = utf8_char_len(t[star_ti]);
            star_ti = (star_ti + ch_len).min(t.len());
            ti = star_ti;
            pi = sp;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Matches `text` against a case-insensitive glob `pattern` (`*` and `?` wildcards)
/// for `ILIKE`.
///
/// Uses a zero-allocation ASCII fast path when both strings are ASCII and falls
/// back to full Unicode case-folding (`char::to_lowercase`) for non-ASCII inputs.
pub fn glob_match_ci(pattern: &str, text: &str) -> bool {
    if pattern.is_ascii() && text.is_ascii() {
        return glob_match_ascii_ci(pattern.as_bytes(), text.as_bytes());
    }
    let p_chars: Vec<char> = pattern.chars().flat_map(char::to_lowercase).collect();
    let t_chars: Vec<char> = text.chars().flat_map(char::to_lowercase).collect();
    let mut pi = 0usize;
    let mut ti = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t_chars.len() {
        if pi < p_chars.len() && p_chars[pi] == '*' {
            while pi < p_chars.len() && p_chars[pi] == '*' {
                pi += 1;
            }
            if pi == p_chars.len() {
                return true;
            }
            star_pi = Some(pi);
            star_ti = ti;
        } else if pi < p_chars.len() && (p_chars[pi] == '?' || p_chars[pi] == t_chars[ti]) {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp;
        } else {
            return false;
        }
    }
    while pi < p_chars.len() && p_chars[pi] == '*' {
        pi += 1;
    }
    pi == p_chars.len()
}

/// Zero-allocation case-insensitive glob matcher for pure ASCII byte slices.
#[inline]
fn glob_match_ascii_ci(p: &[u8], t: &[u8]) -> bool {
    let mut pi = 0usize;
    let mut ti = 0usize;
    let mut star_pi: Option<usize> = None;
    let mut star_ti = 0usize;

    while ti < t.len() {
        if pi < p.len() && p[pi] == b'*' {
            while pi < p.len() && p[pi] == b'*' {
                pi += 1;
            }
            if pi == p.len() {
                return true;
            }
            star_pi = Some(pi);
            star_ti = ti;
        } else if pi < p.len() && (p[pi] == b'?' || p[pi].eq_ignore_ascii_case(&t[ti])) {
            pi += 1;
            ti += 1;
        } else if let Some(sp) = star_pi {
            star_ti += 1;
            ti = star_ti;
            pi = sp;
        } else {
            return false;
        }
    }
    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

/// Fast SWAR 8-byte word-at-a-time substring search (`CONTAINS`) with zero `unsafe`.
///
/// Scans 8 candidate start positions per iteration looking for `needle[0]`,
/// checks `needle[n - 1]` as a single-byte guard, and only compares the full
/// inner slice on a double-anchor hit.
#[inline]
pub fn contains_bytes_swar(haystack: &[u8], needle: &[u8]) -> bool {
    let n = needle.len();
    if n == 0 {
        return true;
    }
    if n > haystack.len() {
        return false;
    }
    let first = needle[0];
    if n == 1 {
        return haystack.contains(&first);
    }

    let last = needle[n - 1];
    let last_start = haystack.len() - n;
    let search_limit = last_start + 1;
    let first_splat = u64::from_ne_bytes([first; 8]);
    let ones = 0x0101_0101_0101_0101u64;
    let highs = 0x8080_8080_8080_8080u64;

    let mut pos = 0usize;
    while pos + 8 <= search_limit {
        let word = u64::from_le_bytes([
            haystack[pos],
            haystack[pos + 1],
            haystack[pos + 2],
            haystack[pos + 3],
            haystack[pos + 4],
            haystack[pos + 5],
            haystack[pos + 6],
            haystack[pos + 7],
        ]);
        let x = word ^ first_splat;
        let mut mask = x.wrapping_sub(ones) & !x & highs;
        while mask != 0 {
            let lane = (mask.trailing_zeros() >> 3) as usize;
            let idx = pos + lane;
            if haystack[idx + n - 1] == last
                && haystack[idx + 1..idx + n - 1] == needle[1..n - 1]
            {
                return true;
            }
            mask &= mask - 1;
        }
        pos += 8;
    }

    while pos < search_limit {
        if haystack[pos] == first
            && haystack[pos + n - 1] == last
            && haystack[pos + 1..pos + n - 1] == needle[1..n - 1]
        {
            return true;
        }
        pos += 1;
    }
    false
}

/// Case-insensitive substring check (`haystack` contains `needle`).
#[inline]
pub fn contains_ci(haystack: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return true;
    }
    if haystack.is_ascii() && needle.is_ascii() {
        let h = haystack.as_bytes();
        let nd = needle.as_bytes();
        if nd.len() > h.len() {
            return false;
        }
        let f_lo = nd[0].to_ascii_lowercase();
        let l_lo = nd[nd.len() - 1].to_ascii_lowercase();
        for start in 0..=h.len() - nd.len() {
            if h[start].to_ascii_lowercase() == f_lo
                && h[start + nd.len() - 1].to_ascii_lowercase() == l_lo
                && h[start..start + nd.len()].eq_ignore_ascii_case(nd)
            {
                return true;
            }
        }
        return false;
    }
    let h_lo = haystack.to_lowercase();
    let n_lo = needle.to_lowercase();
    contains_bytes_swar(h_lo.as_bytes(), n_lo.as_bytes())
}

// ============================================================================
// Fast 256 KiB Chunked 8-Lane Parallel / Streaming 64-Bit Integrity Checksum
// ============================================================================

/// Fixed block size (256 KiB) for independent block hashing so streaming
/// [`Checksum64`] and multi-threaded [`checksum64`] produce identical digests.
pub(crate) const CHECKSUM_BLOCK_SIZE: usize = 256 * 1024;

pub(crate) const CS_PRIME1: u64 = 0x9E37_79B1_85EB_CA87;
pub(crate) const CS_PRIME2: u64 = 0xC2B2_AE3D_27D4_EB4F;
pub(crate) const CS_PRIME3: u64 = 0x1656_67B1_9E37_79F9;
pub(crate) const CS_PRIME4: u64 = 0x85EB_CA77_C2B2_AE63;
pub(crate) const CS_PRIME5: u64 = 0x27D4_EB2F_1656_67C5;

#[inline(always)]
pub(crate) const fn cs_avalanche(mut h: u64) -> u64 {
    h ^= h >> 33;
    h = h.wrapping_mul(CS_PRIME2);
    h ^= h >> 29;
    h = h.wrapping_mul(CS_PRIME3);
    h ^ (h >> 32)
}

#[inline(always)]
pub(crate) const fn cs_combine_block(acc: u64, block_hash: u64, block_idx: u64) -> u64 {
    let mixed = block_hash.wrapping_add(block_idx.wrapping_mul(CS_PRIME4));
    (acc ^ mixed)
        .wrapping_mul(CS_PRIME1)
        .rotate_left(27)
        .wrapping_add(CS_PRIME5)
}

/// 8-lane unrolled block hasher operating over 64-byte stripes (~38 GB/s per core).
#[derive(Debug, Clone)]
pub(crate) struct BlockHasher8 {
    s0: u64,
    s1: u64,
    s2: u64,
    s3: u64,
    s4: u64,
    s5: u64,
    s6: u64,
    s7: u64,
    len: usize,
    buf: [u8; 64],
    buf_len: usize,
}

impl BlockHasher8 {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            s0: CS_PRIME1,
            s1: CS_PRIME2,
            s2: CS_PRIME3,
            s3: CS_PRIME4,
            s4: CS_PRIME5,
            s5: CS_PRIME1 ^ CS_PRIME3,
            s6: CS_PRIME2 ^ CS_PRIME4,
            s7: CS_PRIME3 ^ CS_PRIME5,
            len: 0,
            buf: [0u8; 64],
            buf_len: 0,
        }
    }

    #[inline(always)]
    fn absorb_64(&mut self, b: &[u8; 64]) {
        let (ws, _) = b.as_chunks::<8>();
        self.s0 = self.s0.wrapping_add(u64::from_le_bytes(ws[0])).wrapping_mul(CS_PRIME1);
        self.s1 = self.s1.wrapping_add(u64::from_le_bytes(ws[1])).wrapping_mul(CS_PRIME2);
        self.s2 = self.s2.wrapping_add(u64::from_le_bytes(ws[2])).wrapping_mul(CS_PRIME3);
        self.s3 = self.s3.wrapping_add(u64::from_le_bytes(ws[3])).wrapping_mul(CS_PRIME1);
        self.s4 = self.s4.wrapping_add(u64::from_le_bytes(ws[4])).wrapping_mul(CS_PRIME2);
        self.s5 = self.s5.wrapping_add(u64::from_le_bytes(ws[5])).wrapping_mul(CS_PRIME3);
        self.s6 = self.s6.wrapping_add(u64::from_le_bytes(ws[6])).wrapping_mul(CS_PRIME1);
        self.s7 = self.s7.wrapping_add(u64::from_le_bytes(ws[7])).wrapping_mul(CS_PRIME2);
    }

    #[inline]
    pub(crate) fn update(&mut self, mut input: &[u8]) {
        self.len += input.len();
        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            if input.len() < need {
                self.buf[self.buf_len..self.buf_len + input.len()].copy_from_slice(input);
                self.buf_len += input.len();
                return;
            }
            self.buf[self.buf_len..64].copy_from_slice(&input[..need]);
            let block = self.buf;
            self.absorb_64(&block);
            self.buf_len = 0;
            input = &input[need..];
        }

        let (stripes, tail) = input.as_chunks::<64>();
        let mut s0 = self.s0;
        let mut s1 = self.s1;
        let mut s2 = self.s2;
        let mut s3 = self.s3;
        let mut s4 = self.s4;
        let mut s5 = self.s5;
        let mut s6 = self.s6;
        let mut s7 = self.s7;
        for stripe in stripes {
            let (ws, _) = stripe.as_chunks::<8>();
            s0 = s0.wrapping_add(u64::from_le_bytes(ws[0])).wrapping_mul(CS_PRIME1);
            s1 = s1.wrapping_add(u64::from_le_bytes(ws[1])).wrapping_mul(CS_PRIME2);
            s2 = s2.wrapping_add(u64::from_le_bytes(ws[2])).wrapping_mul(CS_PRIME3);
            s3 = s3.wrapping_add(u64::from_le_bytes(ws[3])).wrapping_mul(CS_PRIME1);
            s4 = s4.wrapping_add(u64::from_le_bytes(ws[4])).wrapping_mul(CS_PRIME2);
            s5 = s5.wrapping_add(u64::from_le_bytes(ws[5])).wrapping_mul(CS_PRIME3);
            s6 = s6.wrapping_add(u64::from_le_bytes(ws[6])).wrapping_mul(CS_PRIME1);
            s7 = s7.wrapping_add(u64::from_le_bytes(ws[7])).wrapping_mul(CS_PRIME2);
        }
        self.s0 = s0;
        self.s1 = s1;
        self.s2 = s2;
        self.s3 = s3;
        self.s4 = s4;
        self.s5 = s5;
        self.s6 = s6;
        self.s7 = s7;

        if !tail.is_empty() {
            self.buf[..tail.len()].copy_from_slice(tail);
            self.buf_len = tail.len();
        }
    }

    #[inline]
    pub(crate) fn finish(self) -> u64 {
        let mut h = self.s0.rotate_left(1)
            ^ self.s1.rotate_left(7)
            ^ self.s2.rotate_left(13)
            ^ self.s3.rotate_left(19)
            ^ self.s4.rotate_left(29)
            ^ self.s5.rotate_left(37)
            ^ self.s6.rotate_left(43)
            ^ self.s7.rotate_left(53);

        let tail = &self.buf[..self.buf_len];
        let (words, rem) = tail.as_chunks::<8>();
        for &w in words {
            h = h.wrapping_add(u64::from_le_bytes(w)).wrapping_mul(CS_PRIME1);
            h = h.rotate_left(27).wrapping_add(CS_PRIME4);
        }
        for &b in rem {
            h = h.wrapping_add(b as u64).wrapping_mul(CS_PRIME5);
            h = h.rotate_left(11).wrapping_mul(CS_PRIME1);
        }
        cs_avalanche(h ^ (self.len as u64))
    }

    #[inline]
    pub(crate) fn hash_slice(bytes: &[u8]) -> u64 {
        let mut h = Self::new();
        h.update(bytes);
        h.finish()
    }
}

/// Streaming 64-bit integrity checksum matching [`checksum64`] bit-for-bit.
#[derive(Debug, Clone)]
pub(crate) struct Checksum64 {
    acc: u64,
    block_idx: u64,
    total_len: u64,
    block: BlockHasher8,
}

impl Checksum64 {
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            acc: CS_PRIME5,
            block_idx: 0,
            total_len: 0,
            block: BlockHasher8::new(),
        }
    }

    #[inline]
    pub(crate) fn update(&mut self, mut input: &[u8]) {
        self.total_len = self.total_len.wrapping_add(input.len() as u64);
        while !input.is_empty() {
            let room = CHECKSUM_BLOCK_SIZE - self.block.len;
            if input.len() < room {
                self.block.update(input);
                return;
            }
            let (take, rest) = input.split_at(room);
            self.block.update(take);
            let completed = std::mem::replace(&mut self.block, BlockHasher8::new());
            let bh = completed.finish();
            self.acc = cs_combine_block(self.acc, bh, self.block_idx);
            self.block_idx += 1;
            input = rest;
        }
    }

    #[inline]
    pub(crate) fn finish(self) -> u64 {
        let mut acc = self.acc;
        if self.block.len > 0 || self.total_len == 0 {
            let bh = self.block.finish();
            acc = cs_combine_block(acc, bh, self.block_idx);
        }
        cs_avalanche(acc ^ self.total_len)
    }
}

/// Computes the 64-bit full-file integrity checksum over `bytes` in pure safe Rust.
///
/// Splits `bytes` into fixed 256 KiB blocks hashed with an 8-lane unrolled
/// accumulator (parallelized across `main + (threads - 1)` workers for
/// buffers `>= 1 MiB`), matching streaming [`super::stream_unified_parts`] bit-for-bit.
pub fn checksum64(bytes: &[u8]) -> u64 {
    if bytes.is_empty() {
        let bh = BlockHasher8::hash_slice(&[]);
        return cs_avalanche(cs_combine_block(CS_PRIME5, bh, 0));
    }
    let n_blocks = bytes.len().div_ceil(CHECKSUM_BLOCK_SIZE);
    let max_threads = if bytes.len() < 16 * 1024 * 1024 { 4 } else { 8 };
    let threads = if n_blocks < 4 {
        1
    } else {
        std::thread::available_parallelism()
            .map(|n| n.get())
            .unwrap_or(1)
            .min(max_threads)
            .min(n_blocks)
    };
    if threads <= 1 {
        let mut acc = CS_PRIME5;
        for (idx, chunk) in bytes.chunks(CHECKSUM_BLOCK_SIZE).enumerate() {
            let bh = BlockHasher8::hash_slice(chunk);
            acc = cs_combine_block(acc, bh, idx as u64);
        }
        return cs_avalanche(acc ^ (bytes.len() as u64));
    }

    let mut block_hashes = vec![0u64; n_blocks];
    let blocks_per_thread = n_blocks.div_ceil(threads);
    std::thread::scope(|scope| {
        let mut rem_hashes = block_hashes.as_mut_slice();
        let mut t = 0usize;
        while t + 1 < threads && t * blocks_per_thread < n_blocks {
            let b_start = t * blocks_per_thread;
            let b_end = (b_start + blocks_per_thread).min(n_blocks);
            let (out_slice, next_rem) = rem_hashes.split_at_mut(b_end - b_start);
            rem_hashes = next_rem;
            let byte_start = b_start * CHECKSUM_BLOCK_SIZE;
            let byte_end = (b_end * CHECKSUM_BLOCK_SIZE).min(bytes.len());
            let slice = &bytes[byte_start..byte_end];
            scope.spawn(move || {
                for (dst, chunk) in out_slice.iter_mut().zip(slice.chunks(CHECKSUM_BLOCK_SIZE)) {
                    *dst = BlockHasher8::hash_slice(chunk);
                }
            });
            t += 1;
        }
        let b_start = t * blocks_per_thread;
        if b_start < n_blocks {
            let slice = &bytes[b_start * CHECKSUM_BLOCK_SIZE..];
            for (dst, chunk) in rem_hashes.iter_mut().zip(slice.chunks(CHECKSUM_BLOCK_SIZE)) {
                *dst = BlockHasher8::hash_slice(chunk);
            }
        }
    });

    let mut acc = CS_PRIME5;
    for (idx, bh) in block_hashes.into_iter().enumerate() {
        acc = cs_combine_block(acc, bh, idx as u64);
    }
    cs_avalanche(acc ^ (bytes.len() as u64))
}

/// Hashes logical 256 KiB block `block_idx` of `[raw_bytes | 0..7 zero pad | tables_prefix]`.
#[inline]
pub(crate) fn hash_split_block(
    raw_bytes: &[u8],
    tables_off: usize,
    tables_prefix: &[u8],
    total_len: usize,
    block_idx: usize,
) -> u64 {
    let b_start = block_idx * CHECKSUM_BLOCK_SIZE;
    let b_end = (b_start + CHECKSUM_BLOCK_SIZE).min(total_len);
    let raw_len = raw_bytes.len();
    if b_end <= raw_len {
        BlockHasher8::hash_slice(&raw_bytes[b_start..b_end])
    } else if b_start >= tables_off {
        BlockHasher8::hash_slice(&tables_prefix[b_start - tables_off..b_end - tables_off])
    } else {
        let mut h = BlockHasher8::new();
        if b_start < raw_len {
            h.update(&raw_bytes[b_start..raw_len]);
        }
        let pad_start = b_start.max(raw_len);
        let pad_end = b_end.min(tables_off);
        if pad_start < pad_end {
            let zeros = [0u8; 8];
            h.update(&zeros[..pad_end - pad_start]);
        }
        if b_end > tables_off {
            let t_start = b_start.saturating_sub(tables_off);
            let t_end = b_end - tables_off;
            h.update(&tables_prefix[t_start..t_end]);
        }
        h.finish()
    }
}

// ============================================================================
// Footer Encode / Decode Helpers
// ============================================================================

/// Encodes the 56-byte prefix of the `JIDX0005` trailing 64-byte footer.
#[inline]
#[allow(clippy::too_many_arguments)]
pub(crate) fn encode_footer_prefix(
    doc_count: u32,
    field_count: u32,
    mode: DocSpansMode,
    has_extensions: bool,
    raw_docs_len: u64,
    tables_off: u64,
    tables_len: u64,
    field_dir_off: u64,
) -> [u8; 56] {
    let mut flags = mode.to_flags();
    if has_extensions {
        flags |= super::FOOTER_FLAG_HAS_EXTENSIONS;
    }
    let mut prefix = [0u8; 56];
    prefix[0..8].copy_from_slice(MAGIC);
    prefix[8..12].copy_from_slice(&FORMAT_VERSION.to_le_bytes());
    prefix[12..16].copy_from_slice(&doc_count.to_le_bytes());
    prefix[16..20].copy_from_slice(&field_count.to_le_bytes());
    prefix[20..24].copy_from_slice(&flags.to_le_bytes());
    prefix[24..32].copy_from_slice(&raw_docs_len.to_le_bytes());
    prefix[32..40].copy_from_slice(&tables_off.to_le_bytes());
    prefix[40..48].copy_from_slice(&tables_len.to_le_bytes());
    prefix[48..56].copy_from_slice(&field_dir_off.to_le_bytes());
    prefix
}

/// Decodes and validates footer flags into `(DocSpansMode, has_extensions)`.
fn decode_footer_flags(flags: u32) -> Result<(DocSpansMode, bool)> {
    if (flags & !KNOWN_FOOTER_FLAGS) != 0 {
        return Err(Error::InvalidFormat(format!(
            "unknown SSTable footer flags: 0x{flags:08x}"
        )));
    }
    let has_extensions = (flags & super::FOOTER_FLAG_HAS_EXTENSIONS) != 0;
    let mode_flags = flags & super::DOC_SPANS_MODE_FLAGS_MASK;
    let mode = match mode_flags {
        0 => DocSpansMode::ContiguousU64,
        FOOTER_FLAG_DOC_OFFSETS_U32 => DocSpansMode::ContiguousU32,
        FOOTER_FLAG_SPANS_U32 => DocSpansMode::SpansU32,
        FOOTER_FLAG_SPANS_U64 => DocSpansMode::SpansU64,
        _ => {
            return Err(Error::InvalidFormat(format!(
                "conflicting SSTable footer flags: 0x{flags:08x}"
            )));
        }
    };
    Ok((mode, has_extensions))
}

/// Parses and validates a 64-byte `JIDX0005` footer slice.
pub(crate) fn parse_footer(footer: &[u8]) -> Result<HeaderInfo> {
    if footer.len() != FOOTER_SIZE {
        return Err(Error::InvalidFormat(format!(
            "invalid SSTable footer size: {} bytes (expected {FOOTER_SIZE})",
            footer.len()
        )));
    }
    if &footer[0..8] != MAGIC {
        return Err(Error::InvalidFormat("invalid SSTable magic bytes".to_string()));
    }
    let version = read_u32_le(footer, 8);
    if version != FORMAT_VERSION {
        return Err(Error::InvalidFormat(format!(
            "unsupported SSTable format version {version} (expected {FORMAT_VERSION})"
        )));
    }
    let doc_count = read_u32_le(footer, 12);
    let field_count = read_u32_le(footer, 16);
    let flags = read_u32_le(footer, 20);
    let (doc_spans_mode, has_extensions) = decode_footer_flags(flags)?;

    let raw_docs_len_u64 = read_u64_le(footer, 24);
    let tables_off_u64 = read_u64_le(footer, 32);
    let tables_len_u64 = read_u64_le(footer, 40);
    let field_dir_off_u64 = read_u64_le(footer, 48);
    let checksum = read_u64_le(footer, 56);

    let expected_tables_off = align8_u64_checked(raw_docs_len_u64)
        .ok_or_else(|| Error::InvalidFormat("raw_docs_len alignment overflow".to_string()))?;
    if tables_off_u64 != expected_tables_off {
        return Err(Error::InvalidFormat(format!(
            "SSTable tables_off ({tables_off_u64}) does not match align8(raw_docs_len) ({expected_tables_off})"
        )));
    }
    if !tables_len_u64.is_multiple_of(8) {
        return Err(Error::InvalidFormat(format!(
            "SSTable tables_len ({tables_len_u64}) is not 8-byte aligned"
        )));
    }
    if !field_dir_off_u64.is_multiple_of(8) || field_dir_off_u64 > tables_len_u64 {
        return Err(Error::InvalidFormat(format!(
            "SSTable field_dir_off ({field_dir_off_u64}) is unaligned or exceeds tables_len ({tables_len_u64})"
        )));
    }

    Ok(HeaderInfo {
        doc_count,
        field_count,
        raw_docs_len: usize::try_from(raw_docs_len_u64)
            .map_err(|_| Error::InvalidFormat("raw_docs_len overflows usize".to_string()))?,
        tables_off: usize::try_from(tables_off_u64)
            .map_err(|_| Error::InvalidFormat("tables_off overflows usize".to_string()))?,
        tables_len: usize::try_from(tables_len_u64)
            .map_err(|_| Error::InvalidFormat("tables_len overflows usize".to_string()))?,
        field_dir_off: usize::try_from(field_dir_off_u64)
            .map_err(|_| Error::InvalidFormat("field_dir_off overflows usize".to_string()))?,
        doc_spans_mode,
        has_extensions,
        checksum,
    })
}
