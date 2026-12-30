//! Tokenized full-text inverted index and Okapi BM25 ranking engine.
//!
//! Provides both a zero-copy immutable binary format ([`FullTextWriter`] / [`FullTextView`])
//! embedded inside SSTables and a live mutable in-memory index ([`LiveFullText`]) for
//! `MemTable` / `ConcurrentIndex`, supporting `match_all`, `match_any`, exact positional
//! `match_phrase`, and single- or multi-segment Okapi BM25 ranking ([`ScoredDoc`]).

#![forbid(unsafe_code)]

#[allow(dead_code)]
mod bm25;
#[allow(dead_code)]
mod inverted;
#[allow(dead_code)]
mod live;
#[allow(dead_code)]
mod tokenizer;

#[cfg(test)]
mod tests;

#[allow(unused_imports)]
pub use bm25::{
    BM25_B, BM25_K1, Bm25Stats, ScoredDoc, SegmentTermPostings, bm25_idf, bm25_tf_component,
    score_multi_segment_bm25,
};
#[allow(unused_imports)]
pub use inverted::{
    FULLTEXT_MAGIC, FULLTEXT_VERSION, FullTextPosting, FullTextView, FullTextWriter,
};
#[allow(unused_imports)]
pub use live::{LiveFullText, LivePosting};
#[allow(unused_imports)]
pub use tokenizer::{tokenize, tokenize_unique, tokenize_vec};
