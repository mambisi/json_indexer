//! Compact zero-copy binary inverted index format ([`FullTextWriter`] and [`FullTextView`]).
//!
//! # Binary Layout (`JFTX0001`, Little-Endian, 8-Byte Aligned)
//!
//! ```text
//! [0..48]   Header (magic="JFTX0001", version=1, term_count, doc_count, non_empty_docs,
//!                   total_tokens: u64, posting_count, position_count, term_blob_len, reserved)
//! [aligned] prefix8:          [u64; term_count]         (big-endian 8-byte inline term prefixes)
//! [aligned] term_offsets:     [u32; term_count + 1]     (byte offsets into term_blob)
//! [aligned] posting_offsets:  [u32; term_count + 1]     (index ranges into postings SoA arrays)
//! [aligned] posting_doc_ids:  [u32; posting_count]      (sorted ascending per term)
//! [aligned] posting_tfs:      [u32; posting_count]      (term frequency == position count)
//! [aligned] posting_pos_offs: [u32; posting_count]      (start index into positions array)
//! [aligned] positions:        [u32; position_count]     (sorted ascending 0-based positions)
//! [aligned] doc_lens:         [u32; doc_count]          (token count per doc_id)
//! [aligned] term_blob:        [u8;  term_blob_len]      (valid UTF-8 concatenated unique terms)
//! ```

use std::cmp::Ordering;
use std::ops::Range;

use crate::ds::FlatMap;
use crate::error::{Error, Result};
use crate::set_ops::{intersect_sorted, union_sorted};

use super::bm25::{ScoredDoc, bm25_idf, bm25_tf_component};
use super::tokenizer::{tokenize, tokenize_unique, tokenize_vec};

/// 8-byte magic header identifying a serialized full-text inverted index.
pub const FULLTEXT_MAGIC: &[u8; 8] = b"JFTX0001";

/// Binary format version of [`FULLTEXT_MAGIC`].
pub const FULLTEXT_VERSION: u32 = 1;

const HEADER_LEN: usize = 48;

#[inline]
const fn align8(n: usize) -> usize {
    (n + 7) & !7
}

#[inline]
fn term_prefix8(s: &[u8]) -> u64 {
    let mut buf = [0u8; 8];
    let n = s.len().min(8);
    buf[..n].copy_from_slice(&s[..n]);
    u64::from_be_bytes(buf)
}

#[inline]
fn read_u32_le(bytes: &[u8], off: usize) -> u32 {
    u32::from_le_bytes([bytes[off], bytes[off + 1], bytes[off + 2], bytes[off + 3]])
}

#[inline]
fn read_u64_le(bytes: &[u8], off: usize) -> u64 {
    u64::from_le_bytes([
        bytes[off],
        bytes[off + 1],
        bytes[off + 2],
        bytes[off + 3],
        bytes[off + 4],
        bytes[off + 5],
        bytes[off + 6],
        bytes[off + 7],
    ])
}

fn push_pad8(buf: &mut Vec<u8>) {
    let rem = buf.len() & 7;
    if rem != 0 {
        buf.resize(buf.len() + (8 - rem), 0);
    }
}

/// A single posting entry decoded from [`FullTextView`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FullTextPosting {
    /// Document identifier (`0..doc_count`).
    pub doc_id: u32,
    /// Number of occurrences of this term in `doc_id` (equals `pos_len`).
    pub tf: u32,
    /// Start offset into the view's flat `positions` array.
    pub pos_off: u32,
    /// Number of positions (`== tf`).
    pub pos_len: u32,
}

type TermPostings = Vec<(u32, Vec<u32>)>;

/// Builder that serializes tokenized documents into a compact immutable `JFTX0001` inverted index.
#[derive(Debug, Default)]
pub struct FullTextWriter {
    terms: FlatMap<String, TermPostings>,
    doc_lens: Vec<u32>,
    total_tokens: u64,
    non_empty_docs: u32,
}

impl FullTextWriter {
    /// Creates an empty [`FullTextWriter`].
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a [`FullTextWriter`] pre-sized for `doc_count` documents.
    pub fn with_doc_count(doc_count: u32) -> Self {
        Self {
            terms: FlatMap::new(),
            doc_lens: vec![0; doc_count as usize],
            total_tokens: 0,
            non_empty_docs: 0,
        }
    }

    /// Ensures `doc_lens` covers at least `doc_count` document slots (`0..doc_count`).
    pub fn set_doc_count(&mut self, doc_count: u32) {
        let target = doc_count as usize;
        if self.doc_lens.len() < target {
            self.doc_lens.resize(target, 0);
        }
    }

    /// Tokenizes `text` and indexes all terms and positions under `doc_id`.
    pub fn add_doc(&mut self, doc_id: u32, text: &str) {
        let mut local: FlatMap<String, Vec<u32>> = FlatMap::new();
        let mut doc_len = 0u32;
        tokenize(text, |tok, pos| {
            doc_len = doc_len.saturating_add(1);
            if let Some(positions) = local.get_mut(tok) {
                positions.push(pos);
            } else {
                local.insert(tok.to_string(), vec![pos]);
            }
        });
        self.add_doc_tokens(doc_id, doc_len, local);
    }

    /// Inserts pre-tokenized `(term, positions)` pairs for `doc_id` without re-tokenizing
    /// (used when flushing [`super::LiveFullText`] to an immutable SSTable).
    pub fn add_doc_tokens(
        &mut self,
        doc_id: u32,
        doc_len: u32,
        term_positions: impl IntoIterator<Item = (String, Vec<u32>)>,
    ) {
        let idx = doc_id as usize;
        if idx >= self.doc_lens.len() {
            self.doc_lens.resize(idx + 1, 0);
        }
        if doc_len > 0 && self.doc_lens[idx] == 0 {
            self.non_empty_docs = self.non_empty_docs.saturating_add(1);
        }
        self.total_tokens = self
            .total_tokens
            .saturating_sub(u64::from(self.doc_lens[idx]))
            .saturating_add(u64::from(doc_len));
        self.doc_lens[idx] = doc_len;

        for (term, mut positions) in term_positions {
            if positions.is_empty() {
                continue;
            }
            positions.sort_unstable();
            self.terms
                .entry(term)
                .or_default()
                .push((doc_id, positions));
        }
    }

    /// Serializes the inverted index into an 8-byte aligned `JFTX0001` byte buffer.
    pub fn finish(self) -> Result<Vec<u8>> {
        let mut entries: Vec<(String, TermPostings)> = self.terms.into_iter().collect();
        entries.sort_by(|a, b| a.0.as_bytes().cmp(b.0.as_bytes()));

        let term_count = u32::try_from(entries.len())
            .map_err(|_| Error::CapacityExceeded("fulltext term count exceeds u32::MAX".into()))?;
        let doc_count = u32::try_from(self.doc_lens.len())
            .map_err(|_| Error::CapacityExceeded("fulltext doc count exceeds u32::MAX".into()))?;

        let mut posting_count: usize = 0;
        let mut position_count: usize = 0;
        let mut term_blob_len: usize = 0;
        for (term, postings) in &mut entries {
            postings.sort_unstable_by_key(|(doc_id, _)| *doc_id);
            term_blob_len = term_blob_len
                .checked_add(term.len())
                .ok_or_else(|| Error::CapacityExceeded("fulltext term blob overflow".into()))?;
            posting_count = posting_count
                .checked_add(postings.len())
                .ok_or_else(|| Error::CapacityExceeded("fulltext posting count overflow".into()))?;
            for (_, pos_list) in postings.iter() {
                position_count = position_count.checked_add(pos_list.len()).ok_or_else(|| {
                    Error::CapacityExceeded("fulltext position count overflow".into())
                })?;
            }
        }

        let posting_count_u32 = u32::try_from(posting_count)
            .map_err(|_| Error::CapacityExceeded("fulltext postings exceed u32::MAX".into()))?;
        let position_count_u32 = u32::try_from(position_count)
            .map_err(|_| Error::CapacityExceeded("fulltext positions exceed u32::MAX".into()))?;
        let term_blob_len_u32 = u32::try_from(term_blob_len)
            .map_err(|_| Error::CapacityExceeded("fulltext term blob exceeds u32::MAX".into()))?;

        let est_bytes = HEADER_LEN
            + align8(entries.len() * 8)
            + align8((entries.len() + 1) * 4) * 2
            + align8(posting_count * 4) * 3
            + align8(position_count * 4)
            + align8(self.doc_lens.len() * 4)
            + align8(term_blob_len);
        let mut out = Vec::with_capacity(est_bytes);

        // 48-byte header
        out.extend_from_slice(FULLTEXT_MAGIC);
        out.extend_from_slice(&FULLTEXT_VERSION.to_le_bytes());
        out.extend_from_slice(&term_count.to_le_bytes());
        out.extend_from_slice(&doc_count.to_le_bytes());
        out.extend_from_slice(&self.non_empty_docs.to_le_bytes());
        out.extend_from_slice(&self.total_tokens.to_le_bytes());
        out.extend_from_slice(&posting_count_u32.to_le_bytes());
        out.extend_from_slice(&position_count_u32.to_le_bytes());
        out.extend_from_slice(&term_blob_len_u32.to_le_bytes());
        out.extend_from_slice(&0u32.to_le_bytes());
        debug_assert_eq!(out.len(), HEADER_LEN);

        // 1. prefix8: [u64; term_count]
        for (term, _) in &entries {
            out.extend_from_slice(&term_prefix8(term.as_bytes()).to_le_bytes());
        }
        push_pad8(&mut out);

        // 2. term_offsets: [u32; term_count + 1]
        let mut term_off = 0u32;
        out.extend_from_slice(&term_off.to_le_bytes());
        for (term, _) in &entries {
            term_off += term.len() as u32;
            out.extend_from_slice(&term_off.to_le_bytes());
        }
        push_pad8(&mut out);

        // 3. posting_offsets: [u32; term_count + 1]
        let mut post_off = 0u32;
        out.extend_from_slice(&post_off.to_le_bytes());
        for (_, postings) in &entries {
            post_off += postings.len() as u32;
            out.extend_from_slice(&post_off.to_le_bytes());
        }
        push_pad8(&mut out);

        // 4a. posting_doc_ids: [u32; posting_count]
        for (_, postings) in &entries {
            for (doc_id, _) in postings {
                out.extend_from_slice(&doc_id.to_le_bytes());
            }
        }
        push_pad8(&mut out);

        // 4b. posting_tfs: [u32; posting_count]
        for (_, postings) in &entries {
            for (_, pos_list) in postings {
                out.extend_from_slice(&(pos_list.len() as u32).to_le_bytes());
            }
        }
        push_pad8(&mut out);

        // 4c. posting_pos_offs: [u32; posting_count]
        let mut cur_pos_off = 0u32;
        for (_, postings) in &entries {
            for (_, pos_list) in postings {
                out.extend_from_slice(&cur_pos_off.to_le_bytes());
                cur_pos_off += pos_list.len() as u32;
            }
        }
        push_pad8(&mut out);

        // 5. positions: [u32; position_count]
        for (_, postings) in &entries {
            for (_, pos_list) in postings {
                for &p in pos_list {
                    out.extend_from_slice(&p.to_le_bytes());
                }
            }
        }
        push_pad8(&mut out);

        // 6. doc_lens: [u32; doc_count]
        for &dl in &self.doc_lens {
            out.extend_from_slice(&dl.to_le_bytes());
        }
        push_pad8(&mut out);

        // 7. term_blob: [u8; term_blob_len]
        for (term, _) in &entries {
            out.extend_from_slice(term.as_bytes());
        }
        push_pad8(&mut out);

        Ok(out)
    }
}

/// Zero-copy read-only view over a serialized `JFTX0001` full-text inverted index.
#[derive(Debug, Clone, Copy)]
pub struct FullTextView<'a> {
    term_count: usize,
    doc_count: u32,
    non_empty_docs: u32,
    total_tokens: u64,
    posting_count: usize,
    position_count: usize,
    prefix8_bytes: &'a [u8],
    term_offsets_bytes: &'a [u8],
    posting_offsets_bytes: &'a [u8],
    posting_doc_ids_bytes: &'a [u8],
    posting_tfs_bytes: &'a [u8],
    posting_pos_offs_bytes: &'a [u8],
    positions_bytes: &'a [u8],
    doc_lens_bytes: &'a [u8],
    term_blob: &'a str,
}

impl<'a> FullTextView<'a> {
    /// Parses and validates a `JFTX0001` byte slice with zero heap allocation.
    pub fn parse(bytes: &'a [u8]) -> Result<Self> {
        if bytes.len() < HEADER_LEN {
            return Err(Error::InvalidFormat(
                "truncated full-text header".to_string(),
            ));
        }
        if &bytes[0..8] != FULLTEXT_MAGIC {
            return Err(Error::InvalidFormat(
                "invalid full-text magic bytes".to_string(),
            ));
        }
        let version = read_u32_le(bytes, 8);
        if version != FULLTEXT_VERSION {
            return Err(Error::InvalidFormat(format!(
                "unsupported full-text version {version}"
            )));
        }
        let term_count = read_u32_le(bytes, 12) as usize;
        let doc_count = read_u32_le(bytes, 16);
        let non_empty_docs = read_u32_le(bytes, 20);
        let total_tokens = read_u64_le(bytes, 24);
        let posting_count = read_u32_le(bytes, 32) as usize;
        let position_count = read_u32_le(bytes, 36) as usize;
        let term_blob_len = read_u32_le(bytes, 40) as usize;

        let mut off = HEADER_LEN;
        let take = |off: &mut usize, raw_len: usize, label: &str| -> Result<&'a [u8]> {
            let end = off
                .checked_add(raw_len)
                .ok_or_else(|| Error::InvalidFormat(format!("fulltext {label} overflow")))?;
            let aligned_end = align8(end);
            if aligned_end > bytes.len() {
                return Err(Error::InvalidFormat(format!(
                    "truncated fulltext {label} section"
                )));
            }
            let slice = &bytes[*off..end];
            *off = aligned_end;
            Ok(slice)
        };

        let prefix8_bytes = take(&mut off, term_count.saturating_mul(8), "prefix8")?;
        let term_offsets_bytes = take(
            &mut off,
            term_count.saturating_add(1).saturating_mul(4),
            "term_offsets",
        )?;
        let posting_offsets_bytes = take(
            &mut off,
            term_count.saturating_add(1).saturating_mul(4),
            "posting_offsets",
        )?;
        let posting_doc_ids_bytes =
            take(&mut off, posting_count.saturating_mul(4), "posting_doc_ids")?;
        let posting_tfs_bytes = take(&mut off, posting_count.saturating_mul(4), "posting_tfs")?;
        let posting_pos_offs_bytes = take(
            &mut off,
            posting_count.saturating_mul(4),
            "posting_pos_offs",
        )?;
        let positions_bytes = take(&mut off, position_count.saturating_mul(4), "positions")?;
        let doc_lens_bytes = take(
            &mut off,
            (doc_count as usize).saturating_mul(4),
            "doc_lens",
        )?;
        let term_blob_raw = take(&mut off, term_blob_len, "term_blob")?;
        let term_blob = std::str::from_utf8(term_blob_raw)
            .map_err(|_| Error::InvalidFormat("fulltext term_blob is not valid UTF-8".into()))?;

        // Validate terminal offsets match declared section lengths.
        if read_u32_le(term_offsets_bytes, 0) != 0
            || read_u32_le(term_offsets_bytes, term_count * 4) as usize != term_blob_len
        {
            return Err(Error::InvalidFormat(
                "fulltext term_offsets bounds mismatch".to_string(),
            ));
        }
        if read_u32_le(posting_offsets_bytes, 0) != 0
            || read_u32_le(posting_offsets_bytes, term_count * 4) as usize != posting_count
        {
            return Err(Error::InvalidFormat(
                "fulltext posting_offsets bounds mismatch".to_string(),
            ));
        }

        // Validate every term offset is monotonic and a valid UTF-8 char boundary.
        let mut prev_t = 0usize;
        for i in 1..=term_count {
            let cur = read_u32_le(term_offsets_bytes, i * 4) as usize;
            if cur < prev_t || cur > term_blob_len || !term_blob.is_char_boundary(cur) {
                return Err(Error::InvalidFormat(
                    "invalid fulltext term offset".to_string(),
                ));
            }
            prev_t = cur;
        }
        let mut prev_p = 0usize;
        for i in 1..=term_count {
            let cur = read_u32_le(posting_offsets_bytes, i * 4) as usize;
            if cur < prev_p || cur > posting_count {
                return Err(Error::InvalidFormat(
                    "invalid fulltext posting offset".to_string(),
                ));
            }
            prev_p = cur;
        }
        for i in 0..posting_count {
            let po = read_u32_le(posting_pos_offs_bytes, i * 4) as usize;
            let tf = read_u32_le(posting_tfs_bytes, i * 4) as usize;
            if po.saturating_add(tf) > position_count {
                return Err(Error::InvalidFormat(
                    "fulltext posting position range out of bounds".to_string(),
                ));
            }
        }

        Ok(Self {
            term_count,
            doc_count,
            non_empty_docs,
            total_tokens,
            posting_count,
            position_count,
            prefix8_bytes,
            term_offsets_bytes,
            posting_offsets_bytes,
            posting_doc_ids_bytes,
            posting_tfs_bytes,
            posting_pos_offs_bytes,
            positions_bytes,
            doc_lens_bytes,
            term_blob,
        })
    }

    /// Number of unique indexed terms.
    #[inline]
    pub const fn term_count(&self) -> usize {
        self.term_count
    }

    /// Total document slots covered by `doc_lens`.
    #[inline]
    pub const fn doc_count(&self) -> u32 {
        self.doc_count
    }

    /// Number of documents with at least one indexed token.
    #[inline]
    pub const fn non_empty_docs(&self) -> u32 {
        self.non_empty_docs
    }

    /// Sum of token counts across all documents.
    #[inline]
    pub const fn total_tokens(&self) -> u64 {
        self.total_tokens
    }

    /// Average token length per document (returns `1.0` for empty indexes).
    #[inline]
    pub fn avg_doc_len(&self) -> f64 {
        if self.doc_count == 0 || self.total_tokens == 0 {
            1.0
        } else {
            self.total_tokens as f64 / f64::from(self.doc_count)
        }
    }

    /// Returns the token length of `doc_id`, or `0` if out of bounds / empty.
    #[inline]
    pub fn doc_len(&self, doc_id: u32) -> u32 {
        let idx = doc_id as usize;
        if idx >= self.doc_count as usize {
            return 0;
        }
        read_u32_le(self.doc_lens_bytes, idx * 4)
    }

    /// Returns the `term_idx`-th term string in lexicographical order.
    #[inline]
    pub fn term_at(&self, term_idx: usize) -> Option<&'a str> {
        if term_idx >= self.term_count {
            return None;
        }
        let s = read_u32_le(self.term_offsets_bytes, term_idx * 4) as usize;
        let e = read_u32_le(self.term_offsets_bytes, (term_idx + 1) * 4) as usize;
        self.term_blob.get(s..e)
    }

    /// Binary-searches for an exact lowercase `term` using inline `prefix8` comparison first.
    pub fn find_term(&self, term: &str) -> Option<usize> {
        let needle = term.as_bytes();
        let needle_p8 = term_prefix8(needle);
        let mut lo = 0usize;
        let mut hi = self.term_count;
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            let p8 = read_u64_le(self.prefix8_bytes, mid * 8);
            let ord = match p8.cmp(&needle_p8) {
                Ordering::Equal => {
                    let s = read_u32_le(self.term_offsets_bytes, mid * 4) as usize;
                    let e = read_u32_le(self.term_offsets_bytes, (mid + 1) * 4) as usize;
                    self.term_blob.as_bytes()[s..e].cmp(needle)
                }
                other => other,
            };
            match ord {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return Some(mid),
            }
        }
        None
    }

    /// Returns the posting index range `lo..hi` for `term_idx`.
    #[inline]
    pub fn posting_range(&self, term_idx: usize) -> Range<usize> {
        if term_idx >= self.term_count {
            return 0..0;
        }
        let lo = read_u32_le(self.posting_offsets_bytes, term_idx * 4) as usize;
        let hi = read_u32_le(self.posting_offsets_bytes, (term_idx + 1) * 4) as usize;
        lo..hi
    }

    /// Document frequency (`df`) for `term_idx`.
    #[inline]
    pub fn df(&self, term_idx: usize) -> u32 {
        let r = self.posting_range(term_idx);
        (r.end - r.start) as u32
    }

    /// Reads the `posting_idx`-th posting entry.
    #[inline]
    pub fn posting_at(&self, posting_idx: usize) -> Option<FullTextPosting> {
        if posting_idx >= self.posting_count {
            return None;
        }
        let off = posting_idx * 4;
        let doc_id = read_u32_le(self.posting_doc_ids_bytes, off);
        let tf = read_u32_le(self.posting_tfs_bytes, off);
        let pos_off = read_u32_le(self.posting_pos_offs_bytes, off);
        Some(FullTextPosting {
            doc_id,
            tf,
            pos_off,
            pos_len: tf,
        })
    }

    /// Invokes `f` for every posting of `term_idx` in ascending `doc_id` order.
    #[inline]
    pub fn for_each_posting(&self, term_idx: usize, mut f: impl FnMut(FullTextPosting)) {
        let range = self.posting_range(term_idx);
        for idx in range {
            if let Some(p) = self.posting_at(idx) {
                f(p);
            }
        }
    }

    /// Collects sorted `doc_id`s for `term_idx`.
    fn doc_ids_for_term(&self, term_idx: usize) -> Vec<u32> {
        let range = self.posting_range(term_idx);
        let mut out = Vec::with_capacity(range.end - range.start);
        for idx in range {
            out.push(read_u32_le(self.posting_doc_ids_bytes, idx * 4));
        }
        out
    }

    /// Binary-searches `term_idx`'s posting list for `doc_id`.
    fn find_posting_for_doc(&self, term_idx: usize, doc_id: u32) -> Option<FullTextPosting> {
        let range = self.posting_range(term_idx);
        let mut lo = range.start;
        let mut hi = range.end;
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            let cur = read_u32_le(self.posting_doc_ids_bytes, mid * 4);
            match cur.cmp(&doc_id) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return self.posting_at(mid),
            }
        }
        None
    }

    /// Returns `true` if `target_pos` exists in the sorted position slice `[pos_off..pos_off+pos_len)`.
    #[inline]
    fn has_position(&self, pos_off: u32, pos_len: u32, target_pos: u32) -> bool {
        let start = pos_off as usize;
        let mut lo = 0usize;
        let mut hi = (pos_len as usize).min(self.position_count.saturating_sub(start));
        while lo < hi {
            let mid = lo + ((hi - lo) >> 1);
            let cur = read_u32_le(self.positions_bytes, (start + mid) * 4);
            match cur.cmp(&target_pos) {
                Ordering::Less => lo = mid + 1,
                Ordering::Greater => hi = mid,
                Ordering::Equal => return true,
            }
        }
        false
    }

    /// Matches all documents containing **every** unique token in `query` (AND semantics),
    /// returning sorted `doc_id`s.
    pub fn match_all(&self, query: &str) -> Vec<u32> {
        let terms = tokenize_unique(query);
        if terms.is_empty() {
            return Vec::new();
        }
        let mut term_ids: Vec<(usize, u32)> = Vec::with_capacity(terms.len());
        for t in &terms {
            let Some(tid) = self.find_term(t) else {
                return Vec::new();
            };
            term_ids.push((tid, self.df(tid)));
        }
        // Intersect rarest posting lists first.
        term_ids.sort_unstable_by_key(|&(_, df)| df);

        let mut acc = self.doc_ids_for_term(term_ids[0].0);
        for &(tid, _) in &term_ids[1..] {
            if acc.is_empty() {
                break;
            }
            let rhs = self.doc_ids_for_term(tid);
            acc = intersect_sorted(&acc, &rhs);
        }
        acc
    }

    /// Matches all documents containing **any** token in `query` (OR semantics), returning sorted
    /// deduplicated `doc_id`s.
    pub fn match_any(&self, query: &str) -> Vec<u32> {
        let terms = tokenize_unique(query);
        if terms.is_empty() {
            return Vec::new();
        }
        let mut acc = Vec::new();
        for t in &terms {
            if let Some(tid) = self.find_term(t) {
                let ids = self.doc_ids_for_term(tid);
                if acc.is_empty() {
                    acc = ids;
                } else {
                    acc = union_sorted(&acc, &ids);
                }
            }
        }
        acc
    }

    /// Matches all documents containing the exact adjacent token sequence of `phrase`
    /// (`pos[i + 1] == pos[i] + 1`), returning sorted deduplicated `doc_id`s.
    pub fn match_phrase(&self, phrase: &str) -> Vec<u32> {
        let tokens = tokenize_vec(phrase);
        if tokens.is_empty() {
            return Vec::new();
        }
        let mut term_ids: Vec<usize> = Vec::with_capacity(tokens.len());
        for t in &tokens {
            let Some(tid) = self.find_term(t) else {
                return Vec::new();
            };
            term_ids.push(tid);
        }
        if term_ids.len() == 1 {
            return self.doc_ids_for_term(term_ids[0]);
        }

        // Candidate docs must contain every unique term in the phrase (rarest first).
        let mut by_df: Vec<(usize, u32)> = term_ids
            .iter()
            .map(|&tid| (tid, self.df(tid)))
            .collect();
        by_df.sort_unstable_by_key(|&(_, df)| df);
        by_df.dedup_by_key(|x| x.0);

        let mut candidates = self.doc_ids_for_term(by_df[0].0);
        for &(tid, _) in &by_df[1..] {
            if candidates.is_empty() {
                return Vec::new();
            }
            let rhs = self.doc_ids_for_term(tid);
            candidates = intersect_sorted(&candidates, &rhs);
        }

        let mut out = Vec::new();
        let mut doc_postings: Vec<FullTextPosting> = Vec::with_capacity(term_ids.len());
        for doc_id in candidates {
            doc_postings.clear();
            let mut all_found = true;
            for &tid in &term_ids {
                if let Some(p) = self.find_posting_for_doc(tid, doc_id) {
                    doc_postings.push(p);
                } else {
                    all_found = false;
                    break;
                }
            }
            if !all_found {
                continue;
            }
            let first = doc_postings[0];
            let first_start = first.pos_off as usize;
            let first_len = (first.pos_len as usize).min(self.position_count.saturating_sub(first_start));
            let mut matched = false;
            for idx in 0..first_len {
                let p0 = read_u32_le(self.positions_bytes, (first_start + idx) * 4);
                let mut ok = true;
                for (offset, p) in doc_postings.iter().enumerate().skip(1) {
                    let Some(expected_pos) = p0.checked_add(offset as u32) else {
                        ok = false;
                        break;
                    };
                    if !self.has_position(p.pos_off, p.pos_len, expected_pos) {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    matched = true;
                    break;
                }
            }
            if matched {
                out.push(doc_id);
            }
        }
        out
    }

    /// Scores matching documents using Okapi BM25 (`k1 = 1.2, b = 0.75`), optionally restricted to
    /// a sorted `filter` slice of allowed `doc_id`s, returning up to `limit` hits sorted by
    /// `(score DESC, doc_id ASC)`.
    pub fn search_bm25(
        &self,
        query: &str,
        limit: usize,
        filter: Option<&[u32]>,
    ) -> Vec<ScoredDoc> {
        if limit == 0 || self.doc_count == 0 {
            return Vec::new();
        }
        if let Some(f) = filter
            && f.is_empty()
        {
            return Vec::new();
        }
        let terms = tokenize_unique(query);
        if terms.is_empty() {
            return Vec::new();
        }

        let avgdl = self.avg_doc_len();
        let total_docs = u64::from(self.doc_count);
        let mut scores: FlatMap<u32, f64> = FlatMap::new();

        for term in &terms {
            let Some(tid) = self.find_term(term) else {
                continue;
            };
            let idf = bm25_idf(total_docs, u64::from(self.df(tid)));
            let range = self.posting_range(tid);
            for idx in range {
                let doc_id = read_u32_le(self.posting_doc_ids_bytes, idx * 4);
                if let Some(allowed) = filter
                    && allowed.binary_search(&doc_id).is_err()
                {
                    continue;
                }
                let tf = read_u32_le(self.posting_tfs_bytes, idx * 4);
                let dl = self.doc_len(doc_id);
                let delta = idf * bm25_tf_component(tf, dl, avgdl);
                *scores.entry(doc_id).or_insert(0.0) += delta;
            }
        }

        let mut ranked: Vec<ScoredDoc> = scores
            .into_iter()
            .map(|(doc_id, score)| ScoredDoc {
                doc_id: u64::from(doc_id),
                score,
            })
            .collect();
        ranked.sort_by(ScoredDoc::cmp_rank);
        ranked.truncate(limit);
        ranked
    }
}
