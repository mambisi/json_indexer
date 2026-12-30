//! Live mutable inverted index ([`LiveFullText`]) for `MemTable` and `ConcurrentIndex`.
//!
//! Uses `std::sync::RwLock` over hand-rolled `crate::ds::FlatMap` (zero standard-library map/set
//! collections, zero `unsafe`), tokenizing outside the lock so write-lock hold times stay minimal, supporting
//! MVCC visibility filtering on all queries, and flushing directly to [`FullTextWriter`] in O(N)
//! without re-tokenizing documents.

use std::sync::RwLock;

use crate::ds::FlatMap;
use crate::error::Result;
use crate::set_ops::{intersect_sorted, union_sorted};

use super::bm25::{ScoredDoc, bm25_idf, bm25_tf_component};
use super::inverted::FullTextWriter;
use super::tokenizer::{tokenize, tokenize_unique, tokenize_vec};

/// A single in-memory posting entry inside [`LiveFullText`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LivePosting {
    /// Segment-local document identifier.
    pub doc_id: u32,
    /// Sorted 0-based token positions of this term within `doc_id`.
    pub positions: Vec<u32>,
}

#[derive(Debug, Default)]
struct LiveState {
    postings: FlatMap<String, Vec<LivePosting>>,
    doc_lens: Vec<u32>,
    total_tokens: u64,
    non_empty_docs: u32,
}

/// Thread-safe live mutable full-text inverted index for active and frozen `MemTable`s.
#[derive(Debug, Default)]
pub struct LiveFullText {
    state: RwLock<LiveState>,
}

impl LiveFullText {
    /// Creates an empty [`LiveFullText`] index.
    pub fn new() -> Self {
        Self::default()
    }

    /// Tokenizes `text` outside the lock and inserts its terms and positions under `local_id`.
    pub fn insert(&self, local_id: u32, text: &str) {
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

        let mut guard = self.state.write().unwrap_or_else(|e| e.into_inner());
        let idx = local_id as usize;
        if idx >= guard.doc_lens.len() {
            guard.doc_lens.resize(idx + 1, 0);
        }
        if doc_len > 0 && guard.doc_lens[idx] == 0 {
            guard.non_empty_docs = guard.non_empty_docs.saturating_add(1);
        }
        let prev_len = guard.doc_lens[idx];
        guard.total_tokens = guard
            .total_tokens
            .saturating_sub(u64::from(prev_len))
            .saturating_add(u64::from(doc_len));
        guard.doc_lens[idx] = doc_len;

        for (term, positions) in local {
            let list = guard.postings.entry(term).or_default();
            // Common case: local_ids arrive monotonically increasing.
            if list.last().is_none_or(|last| last.doc_id < local_id) {
                list.push(LivePosting {
                    doc_id: local_id,
                    positions,
                });
            } else {
                match list.binary_search_by_key(&local_id, |p| p.doc_id) {
                    Ok(i) => list[i].positions = positions,
                    Err(i) => list.insert(
                        i,
                        LivePosting {
                            doc_id: local_id,
                            positions,
                        },
                    ),
                }
            }
        }
    }

    /// Number of document slots tracked in `doc_lens`.
    pub fn doc_count(&self) -> u32 {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        guard.doc_lens.len() as u32
    }

    /// Returns `true` if no tokens have been indexed yet.
    pub fn is_empty(&self) -> bool {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        guard.postings.is_empty()
    }

    /// Returns the token length of `local_id`, or `0` if absent/empty.
    pub fn doc_len(&self, local_id: u32) -> u32 {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        guard
            .doc_lens
            .get(local_id as usize)
            .copied()
            .unwrap_or(0)
    }

    /// Total tokens across all inserted documents in this live segment.
    pub fn total_tokens(&self) -> u64 {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        guard.total_tokens
    }

    /// Number of inserted documents with at least one token.
    pub fn non_empty_docs(&self) -> u32 {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        guard.non_empty_docs
    }

    /// Sums `(live_docs_with_len, total_live_tokens)` over `0..limit_docs` where `is_live(id)` is
    /// true (for exact corpus-wide MVCC BM25 statistics).
    pub fn live_corpus_stats(&self, limit_docs: u32, is_live: impl Fn(u32) -> bool) -> (u64, u64) {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let cap = (limit_docs as usize).min(guard.doc_lens.len());
        let mut live_tokens = 0u64;
        let mut live_docs = 0u64;
        for (i, &dl) in guard.doc_lens[..cap].iter().enumerate() {
            if is_live(i as u32) {
                live_docs += 1;
                live_tokens += u64::from(dl);
            }
        }
        (live_docs, live_tokens)
    }

    /// Invokes `f(local_id, tf, doc_len)` for every posting of `term` (exact lowercase) passing
    /// `is_live(local_id)`.
    pub fn for_each_live_posting(
        &self,
        term: &str,
        is_live: impl Fn(u32) -> bool,
        mut f: impl FnMut(u32, u32, u32),
    ) {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        if let Some(list) = guard.postings.get(term) {
            for p in list {
                if is_live(p.doc_id) {
                    let dl = guard
                        .doc_lens
                        .get(p.doc_id as usize)
                        .copied()
                        .unwrap_or(0);
                    f(p.doc_id, p.positions.len() as u32, dl);
                }
            }
        }
    }

    /// Matches all documents containing every unique token in `query` (unfiltered).
    pub fn match_all(&self, query: &str) -> Vec<u32> {
        self.match_all_filtered(query, |_| true)
    }

    /// Matches all visible documents (`is_live(id) == true`) containing every unique token in `query`.
    pub fn match_all_filtered(&self, query: &str, is_live: impl Fn(u32) -> bool) -> Vec<u32> {
        let terms = tokenize_unique(query);
        if terms.is_empty() {
            return Vec::new();
        }
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut lists: Vec<&[LivePosting]> = Vec::with_capacity(terms.len());
        for t in &terms {
            let Some(list) = guard.postings.get(t.as_str()) else {
                return Vec::new();
            };
            lists.push(list.as_slice());
        }
        lists.sort_unstable_by_key(|l| l.len());

        let mut acc: Vec<u32> = lists[0]
            .iter()
            .filter_map(|p| is_live(p.doc_id).then_some(p.doc_id))
            .collect();
        for list in &lists[1..] {
            if acc.is_empty() {
                break;
            }
            let rhs: Vec<u32> = list
                .iter()
                .filter_map(|p| is_live(p.doc_id).then_some(p.doc_id))
                .collect();
            acc = intersect_sorted(&acc, &rhs);
        }
        acc
    }

    /// Matches all documents containing any token in `query` (unfiltered).
    pub fn match_any(&self, query: &str) -> Vec<u32> {
        self.match_any_filtered(query, |_| true)
    }

    /// Matches all visible documents containing any token in `query`.
    pub fn match_any_filtered(&self, query: &str, is_live: impl Fn(u32) -> bool) -> Vec<u32> {
        let terms = tokenize_unique(query);
        if terms.is_empty() {
            return Vec::new();
        }
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut acc = Vec::new();
        for t in &terms {
            if let Some(list) = guard.postings.get(t.as_str()) {
                let ids: Vec<u32> = list
                    .iter()
                    .filter_map(|p| is_live(p.doc_id).then_some(p.doc_id))
                    .collect();
                if acc.is_empty() {
                    acc = ids;
                } else {
                    acc = union_sorted(&acc, &ids);
                }
            }
        }
        acc
    }

    /// Matches all documents containing the exact adjacent token sequence of `phrase` (unfiltered).
    pub fn match_phrase(&self, phrase: &str) -> Vec<u32> {
        self.match_phrase_filtered(phrase, |_| true)
    }

    /// Matches all visible documents containing the exact adjacent token sequence of `phrase`.
    pub fn match_phrase_filtered(&self, phrase: &str, is_live: impl Fn(u32) -> bool) -> Vec<u32> {
        let tokens = tokenize_vec(phrase);
        if tokens.is_empty() {
            return Vec::new();
        }
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut lists: Vec<&[LivePosting]> = Vec::with_capacity(tokens.len());
        for t in &tokens {
            let Some(list) = guard.postings.get(t.as_str()) else {
                return Vec::new();
            };
            lists.push(list.as_slice());
        }
        if lists.len() == 1 {
            return lists[0]
                .iter()
                .filter_map(|p| is_live(p.doc_id).then_some(p.doc_id))
                .collect();
        }

        let mut by_len = lists.clone();
        by_len.sort_unstable_by_key(|l| l.len());
        let mut candidates: Vec<u32> = by_len[0]
            .iter()
            .filter_map(|p| is_live(p.doc_id).then_some(p.doc_id))
            .collect();
        for list in &by_len[1..] {
            if candidates.is_empty() {
                return Vec::new();
            }
            let rhs: Vec<u32> = list
                .iter()
                .filter_map(|p| is_live(p.doc_id).then_some(p.doc_id))
                .collect();
            candidates = intersect_sorted(&candidates, &rhs);
        }

        let mut out = Vec::new();
        let mut pos_slices: Vec<&[u32]> = Vec::with_capacity(lists.len());
        for doc_id in candidates {
            pos_slices.clear();
            let mut all_found = true;
            for list in &lists {
                if let Ok(i) = list.binary_search_by_key(&doc_id, |p| p.doc_id) {
                    pos_slices.push(list[i].positions.as_slice());
                } else {
                    all_found = false;
                    break;
                }
            }
            if !all_found {
                continue;
            }
            let mut matched = false;
            for &p0 in pos_slices[0] {
                let mut ok = true;
                for (offset, slice) in pos_slices.iter().enumerate().skip(1) {
                    let Some(target) = p0.checked_add(offset as u32) else {
                        ok = false;
                        break;
                    };
                    if slice.binary_search(&target).is_err() {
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

    /// Single-segment BM25 search over visible documents in this [`LiveFullText`].
    pub fn search_bm25(
        &self,
        query: &str,
        limit: usize,
        is_live: impl Fn(u32) -> bool,
    ) -> Vec<ScoredDoc> {
        if limit == 0 {
            return Vec::new();
        }
        let terms = tokenize_unique(query);
        if terms.is_empty() {
            return Vec::new();
        }
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut live_docs = 0u64;
        let mut live_tokens = 0u64;
        for (i, &dl) in guard.doc_lens.iter().enumerate() {
            if is_live(i as u32) {
                live_docs += 1;
                live_tokens += u64::from(dl);
            }
        }
        if live_docs == 0 {
            return Vec::new();
        }
        let avgdl = if live_tokens == 0 {
            1.0
        } else {
            live_tokens as f64 / live_docs as f64
        };

        let mut scores: FlatMap<u32, f64> = FlatMap::new();
        for term in &terms {
            let Some(list) = guard.postings.get(term.as_str()) else {
                continue;
            };
            let live_postings: Vec<&LivePosting> =
                list.iter().filter(|p| is_live(p.doc_id)).collect();
            if live_postings.is_empty() {
                continue;
            }
            let idf = bm25_idf(live_docs, live_postings.len() as u64);
            for p in live_postings {
                let dl = guard.doc_lens.get(p.doc_id as usize).copied().unwrap_or(0);
                let delta = idf * bm25_tf_component(p.positions.len() as u32, dl, avgdl);
                *scores.entry(p.doc_id).or_insert(0.0) += delta;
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

    /// Flushes all live documents (mapped via `doc_id_map(local_id) -> Option<compacted_id>`)
    /// directly into a serialized `JFTX0001` buffer without re-tokenizing text.
    pub fn flush_to_bytes(
        &self,
        doc_id_map: impl Fn(u32) -> Option<u32>,
        live_doc_count: u32,
    ) -> Result<Vec<u8>> {
        let guard = self.state.read().unwrap_or_else(|e| e.into_inner());
        let mut writer = FullTextWriter::with_doc_count(live_doc_count);

        for (local_id, &dl) in guard.doc_lens.iter().enumerate() {
            if let Some(new_id) = doc_id_map(local_id as u32) {
                writer.add_doc_tokens(new_id, dl, std::iter::empty());
            }
        }

        for (term, list) in guard.postings.iter() {
            for p in list {
                if let Some(new_id) = doc_id_map(p.doc_id) {
                    let dl = guard.doc_lens.get(p.doc_id as usize).copied().unwrap_or(0);
                    writer.add_doc_tokens(
                        new_id,
                        dl,
                        std::iter::once((term.clone(), p.positions.clone())),
                    );
                }
            }
        }

        writer.finish()
    }
}
