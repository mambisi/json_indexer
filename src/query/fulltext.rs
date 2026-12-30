//! Full-text search (`match_all`, `match_any`, `match_phrase`) and Okapi BM25
//! relevance ranking (`search_bm25`) integration for static [`crate::Index`]
//! and [`crate::Query`].

use crate::error::{Error, Result};
use crate::format::SstableView;
use crate::fulltext::FullTextView;

use super::eval::{InlinePlanStep, MatchSet, PlanDetail, PlanLog};
use super::exec::Query;
use super::order::PageSpec;
use super::types::{PlanStrategy, ScoredHit};

/// Full-text matching semantics.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FullTextMode {
    /// Document must contain every unique token in the query.
    All,
    /// Document must contain at least one token in the query.
    Any,
    /// Document must contain the exact adjacent token sequence (`pos[i+1] == pos[i] + 1`).
    Phrase,
}

impl FullTextMode {
    #[inline]
    pub(crate) const fn strategy(self) -> PlanStrategy {
        match self {
            Self::All => PlanStrategy::FullTextMatchAll,
            Self::Any => PlanStrategy::FullTextMatchAny,
            Self::Phrase => PlanStrategy::FullTextMatchPhrase,
        }
    }

    #[inline]
    pub(crate) const fn detail(self) -> PlanDetail {
        match self {
            Self::All => PlanDetail::FullTextAll,
            Self::Any => PlanDetail::FullTextAny,
            Self::Phrase => PlanDetail::FullTextPhrase,
        }
    }
}

/// Evaluates a full-text predicate on `field` against its embedded `JFTX0001`
/// inverted index inside `view`.
pub(crate) fn eval_fulltext_predicate<'a>(
    view: &SstableView<'a>,
    field: &str,
    mode: FullTextMode,
    query: &str,
) -> Result<(MatchSet<'a>, PlanStrategy)> {
    let bytes = view
        .fulltext_bytes(field)
        .ok_or_else(|| Error::UnknownField(field.to_owned()))?;
    let ft = FullTextView::parse(bytes)?;
    let ids = match mode {
        FullTextMode::All => ft.match_all(query),
        FullTextMode::Any => ft.match_any(query),
        FullTextMode::Phrase => ft.match_phrase(query),
    };
    Ok((
        MatchSet::Vec {
            ids,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        mode.strategy(),
    ))
}

/// Runs Okapi BM25 ranking on `field`, optionally restricted to `filter`
/// (sorted `doc_id` slice).
pub(crate) fn run_bm25_search<'a>(
    view: &SstableView<'a>,
    field: &str,
    query: &str,
    limit: usize,
    filter: Option<&[u32]>,
) -> Result<Vec<ScoredHit<'a>>> {
    let bytes = view
        .fulltext_bytes(field)
        .ok_or_else(|| Error::UnknownField(field.to_owned()))?;
    let ft = FullTextView::parse(bytes)?;
    let scored = ft.search_bm25(query, limit, filter);
    let mut out = Vec::with_capacity(scored.len());
    for sd in scored {
        let doc = view.doc_str(sd.doc_id as u32).unwrap_or("");
        out.push(ScoredHit {
            doc_id: sd.doc_id,
            score: sd.score,
            doc,
        });
    }
    Ok(out)
}

impl<'a> Query<'a> {
    pub(crate) fn from_fulltext(
        view: SstableView<'a>,
        field: &str,
        mode: FullTextMode,
        query: &str,
    ) -> Result<Self> {
        let (matches, strategy) = eval_fulltext_predicate(&view, field, mode, query)?;
        let field_id = view.field_id(field);
        Ok(Self {
            view,
            matches,
            order: None,
            page: PageSpec::empty(),
            plan: PlanLog::one(InlinePlanStep {
                op: "FULLTEXT",
                field_id,
                strategy,
                detail: mode.detail(),
            }),
            composite: None,
        })
    }

    /// Intersects the current query with a full-text `match_all` predicate on `field`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn and_match_all(self, field: &str, query: &str) -> Result<Self> {
        let (rhs, strat) = eval_fulltext_predicate(&self.view, field, FullTextMode::All, query)?;
        let fid = self.view.field_id(field);
        Ok(self.intersect_with(fid, rhs, strat, PlanDetail::FullTextAll))
    }

    /// Intersects the current query with a full-text `match_any` predicate on `field`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn and_match_any(self, field: &str, query: &str) -> Result<Self> {
        let (rhs, strat) = eval_fulltext_predicate(&self.view, field, FullTextMode::Any, query)?;
        let fid = self.view.field_id(field);
        Ok(self.intersect_with(fid, rhs, strat, PlanDetail::FullTextAny))
    }

    /// Intersects the current query with an exact adjacent `match_phrase` predicate on `field`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn and_match_phrase(self, field: &str, phrase: &str) -> Result<Self> {
        let (rhs, strat) =
            eval_fulltext_predicate(&self.view, field, FullTextMode::Phrase, phrase)?;
        let fid = self.view.field_id(field);
        Ok(self.intersect_with(fid, rhs, strat, PlanDetail::FullTextPhrase))
    }

    /// Ranks documents matching this query by Okapi BM25 relevance on full-text
    /// `field`, returning at most `limit` hits ordered by `(score DESC, doc_id ASC)`.
    ///
    /// # Errors
    /// Returns [`Error::UnknownField`] if `field` has no full-text index.
    pub fn search_bm25(
        &self,
        field: &str,
        query: &str,
        limit: usize,
    ) -> Result<Vec<ScoredHit<'a>>> {
        if matches!(self.matches, MatchSet::All) {
            return run_bm25_search(&self.view, field, query, limit, None);
        }
        let sorted = self.matches.clone().into_sorted_doc_ids(&self.view);
        run_bm25_search(&self.view, field, query, limit, Some(&sorted))
    }
}
