//! One BM25 corpus across all shards. Filters narrow hits without changing
//! term weights. The working set for a bounded page is at most twice its end.
use super::{Error, Filter, Hit, Query, Result, predicate::Test};
use crate::inverted::{MatchMode, Words};

/// A borrowed result and its BM25 relevance score.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct ScoredHit<'a> {
    /// Live document and primary key.
    pub hit: Hit<'a>,
    /// Higher is more relevant. Ties use ascending primary key.
    pub score: f64,
}

impl<'a> Query<'a, '_> {
    fn words(self, path: &str, text: &str, mode: MatchMode) -> Result<Self> {
        let column = self.scope.at(0).schema.field(path)?;
        Ok(self.push(Filter {
            column,
            test: Test::Words(Words::new(text, mode)?),
            exclude: false,
            negated: false,
        }))
    }

    /// Require every distinct word in an indexed string field.
    pub fn match_all(self, path: &str, text: &str) -> Result<Self> {
        self.words(path, text, MatchMode::All)
    }

    /// Require at least one word in an indexed string field.
    pub fn match_any(self, path: &str, text: &str) -> Result<Self> {
        self.words(path, text, MatchMode::Any)
    }

    /// Match consecutive tokens in order. Punctuation separates words.
    pub fn match_phrase(self, path: &str, text: &str) -> Result<Self> {
        self.words(path, text, MatchMode::Phrase)
    }

    /// Rank text hits satisfying the entire current filter by BM25. Apply
    /// offset and limit to the ranked stream. Explicit field sorting and
    /// keyset cursors are incompatible with relevance ordering.
    pub fn ranked(&self, path: &str, text: &str, mode: MatchMode) -> Result<Vec<ScoredHit<'a>>> {
        if self.sort.is_some() || self.after.is_some() {
            return Err(Error::InvalidQuery("Ranking requires relevance order"));
        }
        let column = self.scope.at(0).schema.field(path)?;
        let words = Words::new(text, mode)?;
        if self.limit == 0 {
            return Ok(Vec::new());
        }
        let parts: Vec<_> = (0..self.scope.len())
            .map(|i| {
                let index = self.scope.at(i);
                (index, index.columns[column].inverted(&index.rows))
            })
            .collect();
        let docs = parts.iter().map(|(_, inv)| inv.docs as f64).sum::<f64>();
        let total = parts.iter().map(|(_, inv)| inv.total as f64).sum::<f64>();
        if total == 0.0 {
            return Ok(Vec::new());
        }
        let avg = total / docs;
        let mut unique: Vec<_> = words.terms.iter().collect();
        unique.sort_unstable();
        unique.dedup();
        let weights: Vec<_> = unique
            .into_iter()
            .map(|t| {
                let df = parts.iter().map(|(_, inv)| inv.df(t) as f64).sum::<f64>();
                (t, ((docs - df + 0.5) / (df + 0.5)).ln_1p())
            })
            .collect();
        let mut best = Vec::new();
        let bound = self.offset.saturating_add(self.limit);
        let compare = |a: &ScoredHit<'_>, b: &ScoredHit<'_>| {
            b.score
                .total_cmp(&a.score)
                .then_with(|| a.hit.id.cmp(b.hit.id))
        };
        for (index, inv) in parts {
            let postings: Vec<_> = weights
                .iter()
                .filter_map(|(word, idf)| inv.term(word).map(|term| (term, *idf)))
                .collect();
            inv.visit(&words, |row| {
                if !self.matches(index, row) {
                    return true;
                }
                let norm = 1.2 * (0.25 + 0.75 * inv.len(row) as f64 / avg);
                let score = postings
                    .iter()
                    .map(|(t, idf)| {
                        let tf = t.frequency(row) as f64;
                        idf * tf * 2.2 / (tf + norm)
                    })
                    .sum();
                best.push(ScoredHit {
                    hit: index.rows.hit(row),
                    score,
                });
                if best.len() == bound.saturating_mul(2) {
                    best.select_nth_unstable_by(bound, compare);
                    best.truncate(bound);
                }
                true
            });
        }
        best.sort_unstable_by(compare);
        Ok(best
            .into_iter()
            .skip(self.offset)
            .take(self.limit)
            .collect())
    }
}
