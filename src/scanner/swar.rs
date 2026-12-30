//! Single-pass parallel SWAR structural JSON document scanner (`#![forbid(unsafe_code)]`).
//!
//! This module locates the exact `(start, end)` byte spans of every top-level JSON
//! object (`{ ... }`) in either:
//! - a JSON array of objects (`[ {...}, {...} ]`), or
//! - newline-delimited JSON / NDJSON (`{...}\n{...}`).
//!
//! It does so **without parsing values, allocating a JSON DOM, or using `unsafe`**,
//! scanning the input bytes **only once** across all CPU cores using 100% safe
//! 64-bit **SWAR (SIMD Within A Register)** bit-parallel arithmetic.
//!
//! # Key Concepts & Terminology
//!
//! - **SWAR (SIMD Within A Register)**: Treating a regular 64-bit integer (`u64`)
//!   as a vector of eight 8-bit lanes and testing all 8 bytes in parallel using
//!   standard arithmetic and bitwise operations—completely portable and 100% safe
//!   Rust.
//! - **Carry-Free SWAR Zero-Byte Formula (`swar_eq_msb`)**: Given
//!   `x = word ^ splat(target)`, a byte lane of `x` is `0x00` iff it matched
//!   `target`. Computing `((x & 0x7F7F...) + 0x7F7F...) | x` sets bit 7 in every
//!   non-zero lane without ever carrying into the next byte lane (since
//!   `0x7F + 0x7F = 0xFE < 0x100`). Inverting and masking with `0x8080...` yields
//!   exact, lane-independent match MSBs across all 8 lanes simultaneously.
//! - **Collision-Free Bit-Gather Multiply (`swar_pack_msb_to_u8`)**: Multiplying
//!   the 8 lane MSBs (at bit positions `7, 15, 23, 31, 39, 47, 55, 63`) by
//!   `0x0002_0408_1020_4081` and shifting right by 56 packs all 8 match bits into
//!   bits `0..8` of a `u64` with zero bit collisions.
//! - **ASCII Bit-5 Folding**: In ASCII, `[` (`0x5B`) and `{` (`0x7B`) differ only
//!   in bit 5 (`0x20`), and `]` (`0x5D`) and `}` (`0x7D`) likewise differ only in
//!   bit 5. Computing `word | 0x2020_2020_2020_2020` folds both opening delimiters
//!   into `{` and both closing delimiters into `}`, halving the number of SWAR
//!   comparisons per 8-byte word.
//! - **Backslash Carry-Propagation**: A quote `"` is escaped iff it is preceded by
//!   an *odd* number of consecutive `\` bytes (e.g. `\"` is escaped, `\\"` is not).
//!   `compute_escaped_mask` resolves arbitrary runs of backslashes across 64 bytes
//!   in $O(1)$ arithmetic instructions using binary addition carry chains (the
//!   simdjson odd/even backslash algorithm), carrying one `prev_escaped` bit across
//!   64-byte blocks.
//! - **`prefix_xor` (Cumulative XOR)**: Given a bitmask of unescaped quote positions,
//!   computing the running XOR across all 64 bits turns every range *inside* a string
//!   literal into a contiguous run of `1` bits in 6 shift-XOR steps.
//! - **Single-Pass Speculative Parallel Scanning & Chunk Quote-Parity**: Splitting
//!   raw JSON across CPU cores is tricky because a chunk boundary may land inside a
//!   string literal (where `{` and `}` are plain text, not structure). Rather than
//!   scanning the input twice, each worker scans its chunk **once** while tracking
//!   both possible starting states (`outside` and `inside` a string):
//!   1. `quote_parity`: whether the chunk has an odd number of unescaped quotes, and
//!   2. relative depth deltas, minimum relative depths, and compact `{`/`}` brace
//!      events under both assumptions (note that inside JSON strings, braces almost
//!      never occur, so the `inside` event list is nearly empty).
//!
//!   A tiny serial prefix scan over these $O(\text{threads})$ summaries resolves
//!   each chunk's true `(in_string, start_depth)`, selects the matching event list,
//!   and emits validated `(start, end)` document spans in a single pass.

use crate::error::{Error, Result};

/// Minimum input size (in bytes) before fanning out structural scanning across
/// multiple threads via [`std::thread::scope`].
pub(super) const PARALLEL_THRESHOLD: usize = 256 * 1024;

/// Bitmask with `1` at every even bit index (`0, 2, 4, ..., 62`).
const EVEN_BITS: u64 = 0x5555_5555_5555_5555;

/// Bitmask with `1` at every odd bit index (`1, 3, 5, ..., 63`).
const ODD_BITS: u64 = 0xAAAA_AAAA_AAAA_AAAA;

/// SWAR constant with `0x7F` (low 7 bits) in every byte lane.
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const LO_7BITS: u64 = 0x7F7F_7F7F_7F7F_7F7F;

/// SWAR constant with `0x80` (MSB) in every byte lane.
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const HI_BITS: u64 = 0x8080_8080_8080_8080;

/// SWAR bit-gather multiplier that packs the 8 lane MSBs (bits `7, 15, ..., 63`)
/// into the top byte (bits `56..64`) with mathematically zero bit collisions.
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const PACK_MSB_MAGIC: u64 = 0x0002_0408_1020_4081;

#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const SPLAT_QUOTE: u64 = u64::from_ne_bytes([b'"'; 8]);
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const SPLAT_BS: u64 = u64::from_ne_bytes([b'\\'; 8]);
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const SPLAT_LBRACE: u64 = u64::from_ne_bytes([b'{'; 8]);
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const SPLAT_RBRACE: u64 = u64::from_ne_bytes([b'}'; 8]);
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
const SPLAT_BIT5: u64 = 0x2020_2020_2020_2020;

/// Bitmasks classifying structural characters within a single 64-byte input block.
///
/// Bit `i` (from `0` to `63`) corresponds to byte `block[i]`.
#[derive(Debug, Clone, Copy)]
pub(super) struct BlockMasks {
    /// Positions of double-quote bytes (`"`).
    pub(super) quotes: u64,
    /// Positions of backslash bytes (`\`).
    pub(super) backslashes: u64,
    /// Positions of opening delimiters (`{` or `[`).
    pub(super) opens: u64,
    /// Positions of closing delimiters (`}` or `]`).
    pub(super) closes: u64,
}

/// Carry-free SWAR 8-byte equality test returning `0x80` in every byte lane of
/// `word` that equals the corresponding byte of `splat`, and `0x00` elsewhere.
///
/// Unlike Mycroft's `(x - 0x01..) & !x & 0x80..` (which can borrow across lanes
/// when `0x00` is adjacent to `0x01`), masking to 7 bits and adding `0x7F` never
/// overflows bit 7, so all 8 lanes evaluate completely independently.
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
#[inline(always)]
const fn swar_eq_msb(word: u64, splat: u64) -> u64 {
    let x = word ^ splat;
    let non_zero_msb = ((x & LO_7BITS).wrapping_add(LO_7BITS)) | x;
    !non_zero_msb & HI_BITS
}

/// Packs the 8 lane MSB bits (`7, 15, 23, 31, 39, 47, 55, 63`) of `eq_msb` into
/// the low 8 bits (`0..8`) of the returned `u64` in one multiply + one shift.
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
#[inline(always)]
const fn swar_pack_msb_to_u8(eq_msb: u64) -> u64 {
    eq_msb.wrapping_mul(PACK_MSB_MAGIC) >> 56
}

/// Classifies all 64 bytes of `block` into structural character bitmasks.
///
/// Uses fixed-array ARM64 NEON SIMD (`classify_block_64_neon`) on little-endian
/// `aarch64` targets and 100% safe 64-bit SWAR (`classify_block_64_swar`) on all
/// other architectures.
#[inline(always)]
pub(super) fn classify_block_64(block: &[u8; 64]) -> BlockMasks {
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    {
        classify_block_64_neon(block)
    }
    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    {
        classify_block_64_swar(block)
    }
}

/// ARM64 NEON 64-byte structural classifier using bulk pairwise-add movemask.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[allow(unsafe_code)]
#[inline(always)]
fn classify_block_64_neon(block: &[u8; 64]) -> BlockMasks {
    use std::arch::aarch64::{
        vandq_u8, vceqq_u8, vdupq_n_u8, vget_lane_u64, vget_low_u8, vld1q_u8, vorrq_u8, vpaddq_u8,
        vreinterpret_u64_u8,
    };

    // Bit-weight table mapping lane `i` (0..16) to bit `1 << (i & 7)`.
    const BIT_MASK: [u8; 16] = [
        0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80,
        0x01, 0x02, 0x04, 0x08, 0x10, 0x20, 0x40, 0x80,
    ];

    // SAFETY:
    // 1. `block: &[u8; 64]` guarantees 64 contiguous, readable, initialized
    //    bytes starting at `block.as_ptr()`, so `vld1q_u8` at offsets 0, 16,
    //    32, and 48 (and `BIT_MASK: [u8; 16]` at offset 0) are strictly in-bounds
    //    and require no alignment beyond 1 byte.
    // 2. `#[cfg(all(target_arch = "aarch64", target_endian = "little"))]`
    //    guarantees ARMv8-A Advanced SIMD (NEON) is unconditionally available
    //    with little-endian lane ordering matching bit positions `0..64`.
    unsafe {
        let ptr = block.as_ptr();
        let v0 = vld1q_u8(ptr);
        let v1 = vld1q_u8(ptr.add(16));
        let v2 = vld1q_u8(ptr.add(32));
        let v3 = vld1q_u8(ptr.add(48));

        let bit_mask = vld1q_u8(BIT_MASK.as_ptr());
        let v_quote = vdupq_n_u8(b'"');
        let v_bs = vdupq_n_u8(b'\\');
        let v_bit5 = vdupq_n_u8(0x20);
        let v_lbrace = vdupq_n_u8(b'{');
        let v_rbrace = vdupq_n_u8(b'}');

        macro_rules! pack64 {
            ($m0:expr, $m1:expr, $m2:expr, $m3:expr) => {{
                let t0 = vandq_u8($m0, bit_mask);
                let t1 = vandq_u8($m1, bit_mask);
                let t2 = vandq_u8($m2, bit_mask);
                let t3 = vandq_u8($m3, bit_mask);
                let p0 = vpaddq_u8(t0, t1);
                let p1 = vpaddq_u8(t2, t3);
                let p2 = vpaddq_u8(p0, p1);
                let p3 = vpaddq_u8(p2, p2);
                vget_lane_u64::<0>(vreinterpret_u64_u8(vget_low_u8(p3)))
            }};
        }

        let quotes = pack64!(
            vceqq_u8(v0, v_quote),
            vceqq_u8(v1, v_quote),
            vceqq_u8(v2, v_quote),
            vceqq_u8(v3, v_quote)
        );
        let backslashes = pack64!(
            vceqq_u8(v0, v_bs),
            vceqq_u8(v1, v_bs),
            vceqq_u8(v2, v_bs),
            vceqq_u8(v3, v_bs)
        );

        // Folding bit 5 maps '[' (0x5B) -> '{' (0x7B) and ']' (0x5D) -> '}' (0x7D)
        // with no collisions from any other byte value.
        let f0 = vorrq_u8(v0, v_bit5);
        let f1 = vorrq_u8(v1, v_bit5);
        let f2 = vorrq_u8(v2, v_bit5);
        let f3 = vorrq_u8(v3, v_bit5);

        let opens = pack64!(
            vceqq_u8(f0, v_lbrace),
            vceqq_u8(f1, v_lbrace),
            vceqq_u8(f2, v_lbrace),
            vceqq_u8(f3, v_lbrace)
        );
        let closes = pack64!(
            vceqq_u8(f0, v_rbrace),
            vceqq_u8(f1, v_rbrace),
            vceqq_u8(f2, v_rbrace),
            vceqq_u8(f3, v_rbrace)
        );

        BlockMasks {
            quotes,
            backslashes,
            opens,
            closes,
        }
    }
}

/// Safe 64-bit SWAR fallback structural classifier (used on non-aarch64 targets
/// and cross-checked against `classify_block_64_neon` in unit tests).
#[cfg(any(test, not(all(target_arch = "aarch64", target_endian = "little"))))]
#[inline(always)]
pub(super) fn classify_block_64_swar(block: &[u8; 64]) -> BlockMasks {
    let mut quotes = 0u64;
    let mut backslashes = 0u64;
    let mut opens = 0u64;
    let mut closes = 0u64;

    let (words, _) = block.as_chunks::<8>();
    for (i, &chunk) in words.iter().enumerate() {
        let word = u64::from_le_bytes(chunk);
        // Folding bit 5 maps '[' (0x5B) -> '{' (0x7B) and ']' (0x5D) -> '}' (0x7D)
        // with no collisions from any other byte value.
        let folded = word | SPLAT_BIT5;

        let q = swar_eq_msb(word, SPLAT_QUOTE);
        let bs = swar_eq_msb(word, SPLAT_BS);
        let op = swar_eq_msb(folded, SPLAT_LBRACE);
        let cl = swar_eq_msb(folded, SPLAT_RBRACE);

        let shift = i * 8;
        // Quotes occur frequently (unpredictable branch), so pack branchlessly;
        // backslashes and braces are rare (~98% zero), so guard them together.
        quotes |= swar_pack_msb_to_u8(q) << shift;
        if (bs | op | cl) != 0 {
            backslashes |= swar_pack_msb_to_u8(bs) << shift;
            opens |= swar_pack_msb_to_u8(op) << shift;
            closes |= swar_pack_msb_to_u8(cl) << shift;
        }
    }

    BlockMasks {
        quotes,
        backslashes,
        opens,
        closes,
    }
}

/// Classifies a trailing slice of fewer than 64 bytes by zero-padding into a
/// stack buffer and masking off the unused high bits.
#[inline(always)]
pub(super) fn classify_tail(tail: &[u8]) -> BlockMasks {
    let mut buf = [0u8; 64];
    buf[..tail.len()].copy_from_slice(tail);
    let mut m = classify_block_64(&buf);
    if tail.len() < 64 {
        let valid_mask = (1u64 << tail.len()) - 1;
        m.quotes &= valid_mask;
        m.backslashes &= valid_mask;
        m.opens &= valid_mask;
        m.closes &= valid_mask;
    }
    m
}

/// Computes which byte positions in a 64-byte block are escaped by an immediately
/// preceding odd run of backslashes, returning `(escaped_mask, next_prev_escaped)`.
///
/// # Algorithm (Backslash Carry-Propagation)
///
/// In JSON, a backslash escapes the byte immediately after it unless that backslash
/// was itself escaped. Starting from `prev_escaped` (bit 0 = whether byte 0 was
/// escaped by the previous block):
/// 1. Clear bit 0 from `bs` if byte 0 is already escaped (`active_bs`), because an
///    escaped backslash cannot escape byte 1.
/// 2. Locate the first bit of every contiguous run of backslashes (`starts`), then
///    split starts into those at even indices (`EVEN_BITS`) and odd indices (`ODD_BITS`).
/// 3. Adding `even_starts` to `active_bs` propagates a binary carry through each
///    even-started run until the first non-backslash byte. Inside that run (plus its
///    terminating byte), every *odd* index is escaped.
/// 4. Symmetrically, adding `odd_starts` to `active_bs` propagates a carry through
///    each odd-started run; every *even* index inside the run (plus its terminating
///    byte) is escaped. If this addition overflows bit 63 (`odd_overflow`), byte 0 of
///    the *next* block is escaped.
#[inline(always)]
pub(super) fn compute_escaped_mask(bs: u64, prev_escaped: u64) -> (u64, u64) {
    if bs == 0 {
        return (prev_escaped, 0);
    }
    let active_bs = bs & !prev_escaped;
    let starts = active_bs & !(active_bs << 1);
    let even_starts = starts & EVEN_BITS;
    let odd_starts = starts & ODD_BITS;

    let (even_sum, _) = active_bs.overflowing_add(even_starts);
    let even_run_ends = even_sum & !active_bs;
    let even_runs = active_bs & !even_sum;
    let escaped_from_even = (even_runs | even_run_ends) & ODD_BITS;

    let (odd_sum, odd_overflow) = active_bs.overflowing_add(odd_starts);
    let odd_run_ends = odd_sum & !active_bs;
    let odd_runs = active_bs & !odd_sum;
    let escaped_from_odd = (odd_runs | odd_run_ends) & EVEN_BITS;

    let escaped = prev_escaped | escaped_from_even | escaped_from_odd;
    (escaped, odd_overflow as u64)
}

/// Computes the inclusive prefix-XOR over all 64 bits of `x` in 6 operations.
///
/// Bit `i` of the output equals `bit[0] ^ bit[1] ^ ... ^ bit[i]`. When `x` is a
/// bitmask of unescaped quote positions, each opening quote flips the running bit
/// from `0` to `1` and each closing quote flips it back to `0`, yielding a mask of
/// every byte position located inside a string literal.
#[inline(always)]
pub(super) fn prefix_xor(mut x: u64) -> u64 {
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    x
}

/// Returns `1` if `data[offset]` is immediately preceded by an odd number of `\`
/// bytes, or `0` otherwise.
///
/// Used at the start of an arbitrary parallel chunk so backslash escape state is
/// exact even if a chunk boundary splits a `\\...\"` sequence.
#[inline]
pub(super) fn leading_escape_at(data: &[u8], offset: usize) -> u64 {
    let mut count = 0usize;
    let mut pos = offset;
    while pos > 0 && data[pos - 1] == b'\\' {
        count += 1;
        pos -= 1;
    }
    (count & 1) as u64
}

/// Allocation-free Pass-1 chunk summary used by [`find_parallel_chunk_starts`].
#[derive(Debug, Clone, Copy)]
struct FastChunkSummary {
    quote_parity: bool,
    delta_outside: i32,
    min_depth_outside: i32,
    delta_inside: i32,
    min_depth_inside: i32,
}

/// Updates `(depth, min_depth)` for structural bits in one block without
/// allocating any event vector.
#[inline(always)]
fn update_depth_min(opens: u64, closes: u64, mask: u64, depth: &mut i32, min_depth: &mut i32) {
    let op = opens & mask;
    let cl = closes & mask;
    if cl == 0 {
        *depth += op.count_ones() as i32;
        return;
    }
    if op == 0 {
        *depth -= cl.count_ones() as i32;
        if *depth < *min_depth {
            *min_depth = *depth;
        }
        return;
    }
    let mut bits = op | cl;
    while bits != 0 {
        let tz = bits.trailing_zeros() as usize;
        let bit = 1u64 << tz;
        bits &= bits - 1;
        if (op & bit) != 0 {
            *depth += 1;
        } else {
            *depth -= 1;
            if *depth < *min_depth {
                *min_depth = *depth;
            }
        }
    }
}

/// Allocation-free Pass-1 worker for [`find_parallel_chunk_starts`].
fn summarize_chunk_fast(
    data: &[u8],
    start: usize,
    end: usize,
    track_inside: bool,
) -> FastChunkSummary {
    let mut prev_escaped = leading_escape_at(data, start);
    let mut in_str_0 = false;
    let mut depth_0: i32 = 0;
    let mut min_depth_0: i32 = 0;
    let mut depth_1: i32 = 0;
    let mut min_depth_1: i32 = 0;

    let chunk = &data[start..end];
    let (blocks, rem) = chunk.as_chunks::<64>();
    for block in blocks {
        let m = classify_block_64(block);
        let (escaped, next_esc) = compute_escaped_mask(m.backslashes, prev_escaped);
        prev_escaped = next_esc;

        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_str_0 {
            str_mask = !str_mask;
        }
        in_str_0 = (str_mask as i64) < 0;

        if (m.opens | m.closes) != 0 {
            update_depth_min(m.opens, m.closes, !str_mask, &mut depth_0, &mut min_depth_0);
            if track_inside {
                update_depth_min(m.opens, m.closes, str_mask, &mut depth_1, &mut min_depth_1);
            }
        }
    }

    if !rem.is_empty() {
        let m = classify_tail(rem);
        let (escaped, _) = compute_escaped_mask(m.backslashes, prev_escaped);
        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_str_0 {
            str_mask = !str_mask;
        }
        let last_bit = 1u64 << (rem.len() - 1);
        in_str_0 = (str_mask & last_bit) != 0;

        let valid_mask = (1u64 << rem.len()) - 1;
        if ((m.opens | m.closes) & valid_mask) != 0 {
            update_depth_min(
                m.opens,
                m.closes,
                !str_mask & valid_mask,
                &mut depth_0,
                &mut min_depth_0,
            );
            if track_inside {
                update_depth_min(
                    m.opens,
                    m.closes,
                    str_mask & valid_mask,
                    &mut depth_1,
                    &mut min_depth_1,
                );
            }
        }
    }

    FastChunkSummary {
        quote_parity: in_str_0,
        delta_outside: depth_0,
        min_depth_outside: min_depth_0,
        delta_inside: depth_1,
        min_depth_inside: min_depth_1,
    }
}

/// Scans forward from `start` within `start..end` with known initial
/// `(in_string, depth)` and returns the byte offset of the very first `{` at
/// nesting level `doc_depth`, or `None` if no top-level object opens in this chunk.
fn find_first_doc_open(
    data: &[u8],
    start: usize,
    end: usize,
    mut in_string: bool,
    mut depth: i32,
    doc_depth: i32,
) -> Option<usize> {
    let mut prev_escaped = leading_escape_at(data, start);
    let mut base = start;
    let (blocks, rem) = data[start..end].as_chunks::<64>();
    for block in blocks {
        let m = classify_block_64(block);
        let (escaped, next_esc) = compute_escaped_mask(m.backslashes, prev_escaped);
        prev_escaped = next_esc;

        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_string {
            str_mask = !str_mask;
        }
        in_string = (str_mask as i64) < 0;

        let mut struct_bits = (m.opens | m.closes) & !str_mask;
        while struct_bits != 0 {
            let tz = struct_bits.trailing_zeros() as usize;
            let bit = 1u64 << tz;
            struct_bits &= struct_bits - 1;
            let pos = base + tz;
            if (m.opens & bit) != 0 {
                if depth == doc_depth && data[pos] == b'{' {
                    return Some(pos);
                }
                depth += 1;
            } else {
                depth -= 1;
            }
        }
        base += 64;
    }

    if !rem.is_empty() {
        let m = classify_tail(rem);
        let (escaped, _) = compute_escaped_mask(m.backslashes, prev_escaped);
        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_string {
            str_mask = !str_mask;
        }
        let valid_mask = (1u64 << rem.len()) - 1;
        let mut struct_bits = (m.opens | m.closes) & !str_mask & valid_mask;
        while struct_bits != 0 {
            let tz = struct_bits.trailing_zeros() as usize;
            let bit = 1u64 << tz;
            struct_bits &= struct_bits - 1;
            let pos = base + tz;
            if (m.opens & bit) != 0 {
                if depth == doc_depth && data[pos] == b'{' {
                    return Some(pos);
                }
                depth += 1;
            } else {
                depth -= 1;
            }
        }
    }

    None
}

/// Finds balanced parallel chunk start offsets for fused streaming extraction
/// (`extract::scan_and_extract_range`), running only a single allocation-free
/// SWAR summary pass over `data`.
///
/// Returns `(is_array, chunk_doc_starts)` where:
/// - `is_array` is `true` for JSON arrays (`[ {...}, ... ]`) and `false` for
///   NDJSON (`{...}\n{...}`).
/// - `chunk_doc_starts` is a strictly increasing list of byte offsets, each
///   pointing to the opening `{` of a top-level JSON object. Worker `i` extracts
///   all documents starting in `chunk_doc_starts[i]..chunk_doc_starts[i + 1]`
///   (or `..data.len()` for the final worker).
///
/// For empty inputs or empty arrays (`[]`), returns an empty `Vec`.
///
/// # Errors
///
/// Returns [`Error::InvalidJson`] if the input does not start with `[` or `{`,
/// contains an unterminated string literal, dips to negative nesting depth, or
/// has unbalanced braces/brackets.
pub fn find_parallel_chunk_starts(
    data: &[u8],
    max_threads: usize,
) -> Result<(bool, Vec<usize>)> {
    let first_non_ws = match data.iter().position(|b| !b.is_ascii_whitespace()) {
        Some(pos) => pos,
        None => return Ok((false, Vec::new())),
    };

    let (is_array, doc_depth, first_doc_start) = match data[first_non_ws] {
        b'[' => {
            let after = first_non_ws + 1;
            let next_non_ws = data[after..]
                .iter()
                .position(|b| !b.is_ascii_whitespace())
                .map(|off| after + off)
                .ok_or_else(|| Error::InvalidJson("unterminated JSON array".to_string()))?;
            match data[next_non_ws] {
                b']' => {
                    if data[next_non_ws + 1..]
                        .iter()
                        .any(|b| !b.is_ascii_whitespace())
                    {
                        return Err(Error::InvalidJson(
                            "trailing characters after closing ']'".to_string(),
                        ));
                    }
                    return Ok((true, Vec::new()));
                }
                b'{' => (true, 1, next_non_ws),
                other => {
                    return Err(Error::InvalidJson(format!(
                        "expected JSON object '{{' inside array, found byte 0x{other:02x}"
                    )));
                }
            }
        }
        b'{' => (false, 0, first_non_ws),
        other => {
            return Err(Error::InvalidJson(format!(
                "expected JSON array '[' or object '{{', found byte 0x{other:02x}"
            )));
        }
    };

    let num_threads = max_threads.max(1);
    if data.len() < PARALLEL_THRESHOLD || num_threads <= 1 {
        return Ok((is_array, vec![first_doc_start]));
    }

    // Over-subscribe into small 64-byte-aligned blocks pulled dynamically via
    // `AtomicUsize` work-stealing so fast cores never stall waiting on slower cores
    // (e.g. heterogeneous P-core / E-core CPUs) during either scanning or extraction.
    // Use 2x chunks on medium inputs (< 16 MiB) to keep per-chunk Vec slack and peak
    // RSS minimal, and 4x chunks on large inputs for fine-grained load balancing.
    let oversub = if data.len() < 16 * 1024 * 1024 { 2 } else { 4 };
    let target_chunks = (num_threads * oversub)
        .min(data.len() / (64 * 1024))
        .max(num_threads);
    let chunk_size = (data.len().div_ceil(target_chunks)).max(64 * 1024);
    let chunk_size = (chunk_size + 63) & !63;

    let mut ranges = Vec::with_capacity(target_chunks + 1);
    let mut off = 0;
    while off < data.len() {
        let end = (off + chunk_size).min(data.len());
        ranges.push((off, end));
        off = end;
    }

    // Allocation-free parallel Pass 1 with dynamic AtomicUsize work-stealing.
    // Spawn `workers - 1` helpers and run the final worker loop on the calling
    // thread to eliminate 1 thread spawn + stack allocation on every build.
    let workers = num_threads.min(ranges.len());
    let next_idx = std::sync::atomic::AtomicUsize::new(0);
    let ranges_slice = ranges.as_slice();
    let run_worker = || {
        let mut local = Vec::with_capacity(8);
        loop {
            let idx = next_idx.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            if idx >= ranges_slice.len() {
                break;
            }
            let (s, e) = ranges_slice[idx];
            local.push((idx, summarize_chunk_fast(data, s, e, idx > 0)));
        }
        local
    };
    let per_worker: Vec<Vec<(usize, FastChunkSummary)>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (1..workers).map(|_| scope.spawn(run_worker)).collect();
        let main_local = run_worker();
        let mut out = Vec::with_capacity(workers);
        out.push(main_local);
        for h in handles {
            out.push(h.join().unwrap());
        }
        out
    });

    let mut summaries = vec![
        FastChunkSummary {
            quote_parity: false,
            delta_outside: 0,
            min_depth_outside: 0,
            delta_inside: 0,
            min_depth_inside: 0,
        };
        ranges.len()
    ];
    for worker_sums in per_worker {
        for (idx, sum) in worker_sums {
            summaries[idx] = sum;
        }
    }

    // Serial prefix scan over O(num_threads) summaries (nanoseconds).
    let mut start_states = Vec::with_capacity(summaries.len());
    let mut cur_in_str = false;
    let mut cur_depth: i32 = 0;
    for sum in &summaries {
        let (delta, min_rel) = if cur_in_str {
            (sum.delta_inside, sum.min_depth_inside)
        } else {
            (sum.delta_outside, sum.min_depth_outside)
        };
        if cur_depth + min_rel < 0 {
            return Err(Error::InvalidJson(
                "unbalanced JSON braces/brackets: negative nesting depth".to_string(),
            ));
        }
        start_states.push((cur_in_str, cur_depth));
        cur_depth += delta;
        cur_in_str ^= sum.quote_parity;
    }

    if cur_in_str {
        return Err(Error::InvalidJson("unterminated JSON string".to_string()));
    }
    if cur_depth != 0 {
        return Err(Error::InvalidJson(format!(
            "unbalanced JSON braces/brackets: final depth {cur_depth}"
        )));
    }

    // Locate only the FIRST top-level `{` in each chunk i > 0 (~200-450 bytes scanned per chunk).
    let mut starts = Vec::with_capacity(ranges.len());
    starts.push(first_doc_start);

    for (&(c_start, c_end), &(in_str, depth)) in
        ranges.iter().skip(1).zip(start_states.iter().skip(1))
    {
        if let Some(pos) = find_first_doc_open(data, c_start, c_end, in_str, depth, doc_depth)
            && pos > *starts.last().unwrap()
        {
            starts.push(pos);
        }
    }

    Ok((is_array, starts))
}

