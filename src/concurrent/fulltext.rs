//! Multi-segment full-text search (`match_all`, `match_any`, `match_phrase`)
//! and exact corpus-wide Okapi BM25 ranking (`search_bm25`) across `JIDX0005`
//! [`crate::fulltext::FullTextView`]s and live [`crate::fulltext::LiveFullText`]
//! `MemTable` indexes.

use crate::error::{Error, Result};
use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields};
use crate::fulltext::{
    Bm25Stats, FullTextView, FullTextWriter, SegmentTermPostings, score_multi_segment_bm25,
};
use crate::query::{OwnedScoredHit, PlanStep, PlanStrategy, ScoredHit};

use super::mvcc::{MemSegment, Version, is_doc_visible_at};
use super::query::{ConcurrentQuery, SnapshotQuery};
use super::snapshot::Snapshot;
use super::store::ConcurrentIndex;

/// Full-text matching mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FullTextMode {
    All,
    Any,
    Phrase,
}

impl FullTextMode {
    #[inline]
    pub(super) const fn plan_strategy(self) -> PlanStrategy {
        match self {
            Self::All => PlanStrategy::FullTextMatchAll,
            Self::Any => PlanStrategy::FullTextMatchAny,
            Self::Phrase => PlanStrategy::FullTextMatchPhrase,
        }
    }

    #[inline]
    pub(super) const fn op_label(self) -> &'static str {
        match self {
            Self::All => "FULLTEXT_ALL",
            Self::Any => "FULLTEXT_ANY",
            Self::Phrase => "FULLTEXT_PHRASE",
        }
    }

    #[inline]
    pub(super) const fn detail_label(self) -> &'static str {
        match self {
            Self::All => "MATCH_ALL",
            Self::Any => "MATCH_ANY",
            Self::Phrase => "MATCH_PHRASE",
        }
    }
}

#[inline]
fn has_fulltext_field(ver: &Version, field: &str) -> bool {
    ver.fulltext_fields.iter().any(|f| f == field)
}

/// Evaluates `match_all`, `match_any`, or `match_phrase` across all SSTables
/// and frozen/active `MemTable`s, returning sorted deduplicated global IDs.
pub(super) fn eval_fulltext_multi(
    snap: &Snapshot,
    field: &str,
    query: &str,
    mode: FullTextMode,
) -> Vec<u64> {
    let ver = &snap.version;
    if !has_fulltext_field(ver, field) {
        return Vec::new();
    }
    let snap_seq = snap.snap_seq;
    let mut out = Vec::new();

    for seg in &ver.sstables {
        let view = seg.index.view();
        let Some(bytes) = view.fulltext_bytes(field) else {
            continue;
        };
        let Ok(ft) = FullTextView::parse(bytes) else {
            continue;
        };
        let lids = match mode {
            FullTextMode::All => ft.match_all(query),
            FullTextMode::Any => ft.match_any(query),
            FullTextMode::Phrase => ft.match_phrase(query),
        };
        for lid in lids {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        }
    }

    let visit_mem = |seg: &MemSegment, dst: &mut Vec<u64>| {
        let Some(live) = seg.table.fulltext(field) else {
            return;
        };
        let is_live = |lid: u32| -> bool {
            seg.local_to_global(lid)
                .is_some_and(|gid| is_doc_visible_at(ver, gid, snap_seq))
        };
        let lids = match mode {
            FullTextMode::All => live.match_all_filtered(query, is_live),
            FullTextMode::Any => live.match_any_filtered(query, is_live),
            FullTextMode::Phrase => live.match_phrase_filtered(query, is_live),
        };
        for lid in lids {
            if let Some(gid) = seg.local_to_global(lid) {
                dst.push(gid);
            }
        }
    };

    for seg in &ver.frozen {
        visit_mem(seg, &mut out);
    }
    ver.active.for_each_non_empty(|_, seg| {
        visit_mem(seg, &mut out);
    });

    out.sort_unstable();
    out.dedup();
    out
}

/// Computes exact corpus-wide Okapi BM25 scores across all SSTables and live
/// `MemTable`s in `snap`.
fn eval_bm25_multi<'a>(
    snap: &'a Snapshot,
    field: &str,
    query: &str,
    limit: usize,
) -> Result<Vec<ScoredHit<'a>>> {
    let ver = &snap.version;
    if !has_fulltext_field(ver, field) {
        return Err(Error::UnknownField(field.to_owned()));
    }
    if limit == 0 {
        return Ok(Vec::new());
    }
    let snap_seq = snap.snap_seq;

    // 1. Parse SSTable FullTextViews once and accumulate exact corpus-wide (N, total_tokens).
    let mut sst_views: Vec<(usize, FullTextView<'_>)> = Vec::with_capacity(ver.sstables.len());
    let mut stats = Bm25Stats::default();

    for (seg_idx, seg) in ver.sstables.iter().enumerate() {
        let view = seg.index.view();
        let Some(bytes) = view.fulltext_bytes(field) else {
            continue;
        };
        let ft = FullTextView::parse(bytes)?;
        let all_born = seg.max_birth_seq <= snap_seq;
        if all_born && ver.mvcc.segment_has_no_deletes(seg) {
            stats.total_docs += ft.non_empty_docs() as u64;
            stats.total_tokens += ft.total_tokens();
        } else {
            for lid in 0..ft.doc_count() {
                let dl = ft.doc_len(lid);
                if dl > 0
                    && let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    stats.total_docs += 1;
                    stats.total_tokens += dl as u64;
                }
            }
        }
        sst_views.push((seg_idx, ft));
    }

    let mut add_mem_stats = |seg: &MemSegment| {
        if let Some(live) = seg.table.fulltext(field) {
            let cap = seg.effective_doc_count();
            let (docs, toks) = live.live_corpus_stats(cap, |lid| {
                seg.local_to_global(lid)
                    .is_some_and(|gid| is_doc_visible_at(ver, gid, snap_seq))
            });
            stats.total_docs += docs;
            stats.total_tokens += toks;
        }
    };
    for seg in &ver.frozen {
        add_mem_stats(seg);
    }
    ver.active.for_each_non_empty(|_, seg| add_mem_stats(seg));

    if stats.total_docs == 0 {
        return Ok(Vec::new());
    }

    // 2. Score corpus-wide using exact global IDF and avgdl across all segments.
    let scored = score_multi_segment_bm25(query, stats, limit, |term, buf| {
        for &(seg_idx, ref ft) in &sst_views {
            let seg = &ver.sstables[seg_idx];
            if let Some(tidx) = ft.find_term(term) {
                ft.for_each_posting(tidx, |p| {
                    if let Some(gid) = seg.local_to_global(p.doc_id)
                        && is_doc_visible_at(ver, gid, snap_seq)
                    {
                        buf.push(SegmentTermPostings {
                            doc_id: gid,
                            tf: p.tf,
                            doc_len: ft.doc_len(p.doc_id),
                        });
                    }
                });
            }
        }

        let mut collect_mem = |seg: &MemSegment| {
            let Some(live) = seg.table.fulltext(field) else {
                return;
            };
            live.for_each_live_posting(
                term,
                |lid| {
                    seg.local_to_global(lid)
                        .is_some_and(|gid| is_doc_visible_at(ver, gid, snap_seq))
                },
                |lid, tf, dl| {
                    if let Some(gid) = seg.local_to_global(lid) {
                        buf.push(SegmentTermPostings {
                            doc_id: gid,
                            tf,
                            doc_len: dl,
                        });
                    }
                },
            );
        };
        for seg in &ver.frozen {
            collect_mem(seg);
        }
        ver.active.for_each_non_empty(|_, seg| collect_mem(seg));
    });

    let mut hits = Vec::with_capacity(scored.len());
    for sd in scored {
        if let Some(doc) = snap.doc_str(sd.doc_id) {
            hits.push(ScoredHit {
                doc_id: sd.doc_id,
                score: sd.score,
                doc,
            });
        }
    }
    Ok(hits)
}

// ============================================================================
// Public Full-Text API on Snapshot, ConcurrentIndex, SnapshotQuery, ConcurrentQuery
// ============================================================================

impl Snapshot {
    /// Starts a [`SnapshotQuery`] matching documents whose full-text `field`
    /// contains ALL query tokens (`MATCH_ALL`).
    pub fn match_all<'a>(&'a self, field: &str, query: &str) -> SnapshotQuery<'a> {
        self.fulltext_query(field, query, FullTextMode::All)
    }

    /// Starts a [`SnapshotQuery`] matching documents whose full-text `field`
    /// contains ANY query token (`MATCH_ANY`).
    pub fn match_any<'a>(&'a self, field: &str, query: &str) -> SnapshotQuery<'a> {
        self.fulltext_query(field, query, FullTextMode::Any)
    }

    /// Starts a [`SnapshotQuery`] matching documents whose full-text `field`
    /// contains the exact adjacent token phrase (`MATCH_PHRASE`).
    pub fn match_phrase<'a>(&'a self, field: &str, phrase: &str) -> SnapshotQuery<'a> {
        self.fulltext_query(field, phrase, FullTextMode::Phrase)
    }

    fn fulltext_query<'a>(
        &'a self,
        field: &str,
        query: &str,
        mode: FullTextMode,
    ) -> SnapshotQuery<'a> {
        let ids = eval_fulltext_multi(self, field, query, mode);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: mode.op_label(),
                field: Some(field.to_owned()),
                strategy: mode.plan_strategy(),
                detail: mode.detail_label().to_owned(),
            },
        )
    }

    /// Executes a corpus-wide Okapi BM25 ranked full-text search on `field`,
    /// returning up to `limit` zero-copy [`ScoredHit`]s sorted by `(score DESC, doc_id ASC)`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` is not registered as a full-text field.
    pub fn search_bm25<'a>(
        &'a self,
        field: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<ScoredHit<'a>>> {
        eval_bm25_multi(self, field, query, limit)
    }
}

impl ConcurrentIndex {
    /// Starts a [`ConcurrentQuery`] matching documents whose full-text `field`
    /// contains ALL query tokens (`MATCH_ALL`).
    #[inline]
    pub fn match_all(&self, field: &str, query: &str) -> ConcurrentQuery {
        self.snapshot().match_all(field, query).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching documents whose full-text `field`
    /// contains ANY query token (`MATCH_ANY`).
    #[inline]
    pub fn match_any(&self, field: &str, query: &str) -> ConcurrentQuery {
        self.snapshot().match_any(field, query).into_owned()
    }

    /// Starts a [`ConcurrentQuery`] matching documents whose full-text `field`
    /// contains the exact adjacent token phrase (`MATCH_PHRASE`).
    #[inline]
    pub fn match_phrase(&self, field: &str, phrase: &str) -> ConcurrentQuery {
        self.snapshot().match_phrase(field, phrase).into_owned()
    }

    /// Executes a corpus-wide Okapi BM25 ranked full-text search on `field`,
    /// returning up to `limit` [`OwnedScoredHit`]s sorted by `(score DESC, doc_id ASC)`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` is not registered as a full-text field.
    pub fn search_bm25(
        &self,
        field: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<OwnedScoredHit>> {
        let snap = self.snapshot();
        let hits = snap.search_bm25(field, query, limit)?;
        Ok(hits
            .into_iter()
            .map(|h| OwnedScoredHit {
                doc_id: h.doc_id,
                score: h.score,
                doc: h.doc.to_owned(),
            })
            .collect())
    }
}

impl SnapshotQuery<'_> {
    /// Intersects the current result set with `MATCH_ALL(field, query)`.
    pub fn and_match_all(mut self, field: &str, query: &str) -> Self {
        let rhs = eval_fulltext_multi(self.snap, field, query, FullTextMode::All);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_FULLTEXT_ALL",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::FullTextMatchAll,
                detail: "MATCH_ALL".to_owned(),
            },
        );
        self
    }

    /// Intersects the current result set with `MATCH_ANY(field, query)`.
    pub fn and_match_any(mut self, field: &str, query: &str) -> Self {
        let rhs = eval_fulltext_multi(self.snap, field, query, FullTextMode::Any);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_FULLTEXT_ANY",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::FullTextMatchAny,
                detail: "MATCH_ANY".to_owned(),
            },
        );
        self
    }

    /// Intersects the current result set with `MATCH_PHRASE(field, phrase)`.
    pub fn and_match_phrase(mut self, field: &str, phrase: &str) -> Self {
        let rhs = eval_fulltext_multi(self.snap, field, phrase, FullTextMode::Phrase);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_FULLTEXT_PHRASE",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::FullTextMatchPhrase,
                detail: "MATCH_PHRASE".to_owned(),
            },
        );
        self
    }
}

impl ConcurrentQuery {
    /// Intersects the current result set with `MATCH_ALL(field, query)`.
    #[inline]
    pub fn and_match_all(self, field: &str, query: &str) -> Self {
        self.map_state(|q| q.and_match_all(field, query))
    }

    /// Intersects the current result set with `MATCH_ANY(field, query)`.
    #[inline]
    pub fn and_match_any(self, field: &str, query: &str) -> Self {
        self.map_state(|q| q.and_match_any(field, query))
    }

    /// Intersects the current result set with `MATCH_PHRASE(field, phrase)`.
    #[inline]
    pub fn and_match_phrase(self, field: &str, phrase: &str) -> Self {
        self.map_state(|q| q.and_match_phrase(field, phrase))
    }
}

/// Rebuilds `JFTX0001` full-text blobs for surviving compacted documents in a
/// single selective `PathTrie` pass over `doc_slices`.
pub(super) fn merge_fulltext_blobs(
    doc_slices: &[&[u8]],
    fulltext_fields: &[String],
) -> Result<Vec<(String, Vec<u8>)>> {
    if fulltext_fields.is_empty() {
        return Ok(Vec::new());
    }
    let path_refs: Vec<&str> = fulltext_fields.iter().map(String::as_str).collect();
    let trie = PathTrie::new(&path_refs);
    let doc_count = u32::try_from(doc_slices.len())
        .map_err(|_| Error::CapacityExceeded("compacted doc count exceeds u32::MAX".into()))?;
    let mut writers: Vec<FullTextWriter> = fulltext_fields
        .iter()
        .map(|_| FullTextWriter::with_doc_count(doc_count))
        .collect();
    let mut slots: Vec<Option<ExtractedValue<'_>>> = vec![None; fulltext_fields.len()];
    let mut joined = String::new();

    for (new_id, raw) in doc_slices.iter().enumerate() {
        slots.fill(None);
        if extract_fields(raw, &trie, &mut slots).is_err() {
            continue;
        }
        let doc_u32 = new_id as u32;
        for (i, slot) in slots.iter_mut().enumerate() {
            match slot.take() {
                Some(ExtractedValue::Str(s)) => {
                    writers[i].add_doc(doc_u32, s.as_ref());
                }
                Some(ExtractedValue::Array(items)) => {
                    joined.clear();
                    for item in items {
                        if let ScalarValue::Str(s) = item {
                            if !joined.is_empty() {
                                joined.push(' ');
                            }
                            joined.push_str(s.as_ref());
                        }
                    }
                    if !joined.is_empty() {
                        writers[i].add_doc(doc_u32, &joined);
                    }
                }
                _ => {}
            }
        }
    }

    let mut out = Vec::with_capacity(fulltext_fields.len());
    for (field, writer) in fulltext_fields.iter().zip(writers.into_iter()) {
        out.push((field.clone(), writer.finish()?));
    }
    Ok(out)
}
