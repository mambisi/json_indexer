//! Okapi BM25 relevance scoring across single-segment and multi-segment inverted indexes.
//!
//! # Okapi BM25 Formula
//!
//! Given corpus size $N$ (`total_docs`), average document token length $\text{avgdl}$
//! (`avg_doc_len`), term document frequency $\text{df}(t)$, document term frequency
//! $\text{tf}(t, d)$, and document length $|d|$ (`doc_len`), with standard tuning constants
//! $k_1 = 1.2$ and $b = 0.75$:
//!
//! - **Inverse document frequency**:
//!   $\text{IDF}(t) = \ln\!\left(\frac{N - \text{df}(t) + 0.5}{\text{df}(t) + 0.5} + 1\right)$
//! - **Length-normalized term saturation**:
//!   $S(t, d) = \frac{\text{tf} \cdot (k_1 + 1)}{\text{tf} + k_1 \cdot \left(1 - b + b \cdot \frac{|d|}{\text{avgdl}}\right)}$
//! - **Total relevance score**: $\text{BM25}(q, d) = \sum_{t \in q} \text{IDF}(t) \cdot S(t, d)$.
//!
//! Ties are broken deterministically by `doc_id ASC`.

use std::cmp::Ordering;

use crate::ds::FlatMap;
use crate::num::encode_f64;

use super::tokenizer::tokenize_unique;

/// Standard Okapi BM25 term-frequency saturation parameter ($k_1 = 1.2$).
pub const BM25_K1: f64 = 1.2;

/// Standard Okapi BM25 document-length normalization parameter ($b = 0.75$).
pub const BM25_B: f64 = 0.75;

/// A ranked full-text search hit pairing a document ID with its Okapi BM25 score.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct ScoredDoc {
    /// Global (or segment-local) document identifier.
    pub doc_id: u64,
    /// Okapi BM25 relevance score (higher is more relevant).
    pub score: f64,
}

impl ScoredDoc {
    /// Deterministic ranking comparator: higher `score` first, ties broken by `doc_id ASC`.
    #[inline]
    pub fn cmp_rank(&self, other: &Self) -> Ordering {
        encode_f64(other.score)
            .cmp(&encode_f64(self.score))
            .then_with(|| self.doc_id.cmp(&other.doc_id))
    }
}

/// Corpus-wide statistics required for exact Okapi BM25 scoring across one or more segments.
#[derive(Debug, Clone, Copy, Default)]
pub struct Bm25Stats {
    /// Total number of live documents in the corpus ($N$).
    pub total_docs: u64,
    /// Sum of token lengths across all live documents in the corpus.
    pub total_tokens: u64,
}

impl Bm25Stats {
    /// Computes the corpus average document length ($\text{avgdl}$), returning `1.0` for empty
    /// corpora to avoid division by zero.
    #[inline]
    pub fn avg_doc_len(&self) -> f64 {
        if self.total_docs == 0 || self.total_tokens == 0 {
            1.0
        } else {
            self.total_tokens as f64 / self.total_docs as f64
        }
    }
}

/// Computes the Lucene/Robertson-Sparck Jones non-negative BM25 IDF weight for a term appearing
/// in `doc_freq` out of `total_docs` documents.
#[inline]
pub fn bm25_idf(total_docs: u64, doc_freq: u64) -> f64 {
    if doc_freq == 0 || total_docs == 0 {
        return 0.0;
    }
    let n = total_docs as f64;
    let df = (doc_freq.min(total_docs)) as f64;
    (((n - df + 0.5) / (df + 0.5)) + 1.0).ln()
}

/// Computes the Okapi BM25 length-normalized term-frequency saturation component for a single
/// `(term, doc)` posting.
#[inline]
pub fn bm25_tf_component(tf: u32, doc_len: u32, avg_doc_len: f64) -> f64 {
    if tf == 0 {
        return 0.0;
    }
    let tf_f = tf as f64;
    let dl_f = doc_len as f64;
    let avg = if avg_doc_len > 0.0 { avg_doc_len } else { 1.0 };
    (tf_f * (BM25_K1 + 1.0)) / (tf_f + BM25_K1 * (1.0 - BM25_B + BM25_B * (dl_f / avg)))
}

/// A single visible `(doc_id, tf, doc_len)` posting gathered from any segment during
/// multi-segment BM25 scoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SegmentTermPostings {
    /// Global document identifier.
    pub doc_id: u64,
    /// Term frequency within this document.
    pub tf: u32,
    /// Total token count of this document's indexed full-text field.
    pub doc_len: u32,
}

/// Computes exact corpus-wide Okapi BM25 scores across arbitrary segments (SSTables + frozen and
/// active `MemTable`s).
///
/// For each unique query term `t`, invokes `collect_term(t, &mut buf)` to gather all live visible
/// postings across all segments, sums global `df = buf.len()`, computes exact corpus-wide IDF
/// using `stats.total_docs` and `stats.avg_doc_len()`, accumulates per-document scores, and
/// returns the top `limit` hits sorted by `(score DESC, doc_id ASC)`.
pub fn score_multi_segment_bm25(
    query: &str,
    stats: Bm25Stats,
    limit: usize,
    mut collect_term: impl FnMut(&str, &mut Vec<SegmentTermPostings>),
) -> Vec<ScoredDoc> {
    if limit == 0 || stats.total_docs == 0 {
        return Vec::new();
    }
    let terms = tokenize_unique(query);
    if terms.is_empty() {
        return Vec::new();
    }

    let avgdl = stats.avg_doc_len();
    let mut scores: FlatMap<u64, f64> = FlatMap::new();
    let mut buf: Vec<SegmentTermPostings> = Vec::new();

    for term in &terms {
        buf.clear();
        collect_term(term.as_str(), &mut buf);
        if buf.is_empty() {
            continue;
        }
        let df = buf.len() as u64;
        let idf = bm25_idf(stats.total_docs, df);
        for p in &buf {
            let delta = idf * bm25_tf_component(p.tf, p.doc_len, avgdl);
            *scores.entry(p.doc_id).or_insert(0.0) += delta;
        }
    }

    let mut ranked: Vec<ScoredDoc> = scores
        .into_iter()
        .map(|(doc_id, score)| ScoredDoc { doc_id, score })
        .collect();
    ranked.sort_by(ScoredDoc::cmp_rank);
    ranked.truncate(limit);
    ranked
}
