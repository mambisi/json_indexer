//! Plan one driving access per conjunction. A source may be a superset
//! (for instance a trigram signature). Only exact sources can skip rechecks.
use super::{
    Candidate, Filter, Index, Op, Query,
    predicate::{Test, interval},
};
use crate::posting::Posting;
use crate::{Cell, Column, order::Ranks, text::TextIndex};
use std::ops::Range;

/// How rows are found for a group of predicates.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// Walk live rows with no secondary restriction.
    Rows,
    /// Seek a leading tuple of a named composite index.
    Composite,
    /// Seek one ordered interval.
    Range,
    /// Visit positional token postings.
    Inverted,
    /// Read disjoint equality intervals.
    Union,
    /// Read the gaps between excluded intervals or postings.
    Complement,
    /// Combine scalar entries with the object and array sets.
    Present,
    /// Read only absent paths from the non-scalar list.
    Missing,
    /// Start with the smallest array posting list.
    ArrayPosting,
    /// Check only rows passing a lossy trigram prefilter.
    TextSignature,
    /// The pattern has no usable trigram. Check the text range.
    TextScan,
    /// Evaluate predicates while walking an ordered index.
    Ordered,
}

/// Selected ordering algorithm for returning hits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SortStrategy {
    /// Stream candidates in natural traversal order.
    Unordered,
    /// Stream the ordered column directly.
    Index,
    /// Merge one ordered stream per shard.
    Merge,
    /// Select a bounded window and sort the survivors.
    TopK,
    /// Sort all candidates for an unbounded request.
    Sort,
}

/// A candidate source within one shard.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PlanStep {
    /// Zero-based partition.
    pub shard: usize,
    /// Zero-based OR branch, or None for a single ordered walk of all branches.
    pub branch: Option<usize>,
    /// Path of the driving index, if any.
    pub field: Option<String>,
    /// Name of the selected composite, when applicable.
    pub index_name: Option<String>,
    /// Consecutive composite fields fixed by equality.
    pub equality_prefix: usize,
    /// The field narrowed by inequalities after the fixed prefix.
    pub range_field: Option<String>,
    /// Selected lookup strategy.
    pub access: Access,
    /// Upper bound before residual checks, offset and limit.
    pub candidates: usize,
    /// Whether a candidate still needs a predicate check.
    pub residual: bool,
    /// Whether a second exact interval uses an inverse rank lookup.
    pub rank_intersection: bool,
}

/// Physical plan for collecting this query, without reading any JSON documents.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct QueryPlan {
    /// Sources in shard and branch order.
    pub steps: Vec<PlanStep>,
    /// Strategy for producing the requested order.
    pub sort: SortStrategy,
    /// True if the query resumes after a cursor.
    pub keyset: bool,
    /// Rows skipped after cursor filtering.
    pub offset: usize,
    /// Maximum number of returned rows, if bounded.
    pub limit: Option<usize>,
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Extra {
    None,
    Containers,
    Missing,
    Both,
}

impl Extra {
    pub(super) fn len(self, c: &Column) -> usize {
        let non_scalar = c.cells.len() - c.order.len();
        match self {
            Self::None => 0,
            Self::Containers => c.container_count(),
            Self::Missing => non_scalar - c.container_count(),
            Self::Both => non_scalar,
        }
    }

    fn scan(self, index: &Index, c: &Column, visit: impl FnMut(u32) -> bool) -> bool {
        match self {
            Self::None => true,
            Self::Containers => c.containers().all(visit),
            Self::Missing | Self::Both => c
                .order
                .missing(&index.rows, &c.cells, None)
                .filter(|&r| self == Self::Both || matches!(c.cells[r as usize], Cell::Missing))
                .all(visit),
        }
    }
}

pub(super) enum Source<'a> {
    Composite(super::compound::Lookup<'a>),
    Rows,
    Range(Range<usize>),
    Ranges(Vec<Range<usize>>, Extra),
    Intersection(Vec<&'a Posting>),
    Posting(Option<&'a Posting>, bool),
    Words,
    Signature(u64),
}

pub(super) struct Plan<'f, 'q, 'a> {
    pub driver: Option<&'f Filter<'q>>,
    pub source: Source<'a>,
    pub access: Access,
    pub len: usize,
    pub exact: bool,
    pub intersection: Option<(&'a Ranks, Range<usize>)>,
}

// Empty hits are discarded. Adjacent runs can be coalesced since their
// corresponding keys are already sorted and unique.
fn append(ranges: &mut Vec<Range<usize>>, range: Range<usize>) {
    if !range.is_empty() {
        if let Some(last) = ranges.last_mut()
            && last.end == range.start
        {
            last.end = range.end;
        } else {
            ranges.push(range)
        }
    }
}

impl<'q> Filter<'q> {
    pub(super) fn plan<'a>(&self, index: &'a Index) -> Plan<'_, 'q, 'a> {
        let c = &index.columns[self.column];
        let n = c.order.len();
        let make = |source, access, len, exact: bool| {
            let inverted = !exact && self.complement();
            Plan {
                driver: Some(self),
                source,
                access: if inverted { Access::Complement } else { access },
                len: if inverted { index.len() } else { len },
                exact,
                intersection: None,
            }
        };
        let ranges = |runs: Vec<Range<usize>>, extra: Extra, access| {
            let len = runs.iter().map(Range::len).sum::<usize>() + extra.len(c);
            make(Source::Ranges(runs, extra), access, len, true)
        };
        let complement = self.complement();
        match &self.test {
            Test::Present if self.negated => ranges(Vec::new(), Extra::Missing, Access::Missing),
            Test::Present => ranges(
                std::iter::once(0..n).collect(),
                Extra::Containers,
                Access::Present,
            ),
            Test::Scalar(..) if self.is_interval() => {
                let r = self.bounds(index);
                let len = r.len();
                make(Source::Range(r), Access::Range, len, true)
            }
            Test::Scalar(..) | Test::Set(_) => {
                let mut runs = Vec::new();
                let mut start = 0;
                let mut add = |r: Range<usize>| {
                    if r.is_empty() {
                        return;
                    }
                    if complement {
                        append(&mut runs, start..r.start);
                        start = r.end;
                    } else {
                        append(&mut runs, r)
                    }
                };
                if let Test::Set(keys) = &self.test {
                    for &key in keys {
                        add(interval(index, self.column, Op::Eq, key));
                    }
                } else {
                    add(self.bounds(index))
                }
                if complement {
                    append(&mut runs, start..n);
                }
                let extra = match (complement, self.negated) {
                    (false, false) => Extra::None,
                    (true, false) => Extra::Containers,
                    (false, true) => Extra::Missing,
                    (true, true) => Extra::Both,
                };
                ranges(
                    runs,
                    extra,
                    if complement {
                        Access::Complement
                    } else {
                        Access::Union
                    },
                )
            }
            Test::Array(keys) => {
                // Resolve each distinct key once, even for very broad postings.
                let posting = match keys.as_ref() {
                    [] => c.arrays(),
                    [key] => c.posting(key),
                    keys => {
                        if let Some(mut lists) = keys
                            .iter()
                            .map(|key| c.posting(key))
                            .collect::<Option<Vec<_>>>()
                        {
                            lists.sort_unstable_by_key(|list| list.len());
                            let len = lists[0].len();
                            return make(
                                Source::Intersection(lists),
                                Access::ArrayPosting,
                                len,
                                false,
                            );
                        }
                        None
                    }
                };
                let count = posting.map_or(0, Posting::len);
                let len = if complement {
                    index.len() - count
                } else {
                    count
                };
                make(
                    Source::Posting(posting, complement),
                    if complement {
                        Access::Complement
                    } else {
                        Access::ArrayPosting
                    },
                    len,
                    true,
                )
            }

            Test::Words(words) => {
                let bound = c
                    .words
                    .get()
                    .map_or_else(|| c.order.kind_range(3).len(), |inv| inv.upper_bound(words));
                make(Source::Words, Access::Inverted, bound, false)
            }
            Test::Glob(..) => {
                let r = self.bounds(index);
                let len = r.len();
                make(Source::Range(r), Access::Range, len, false)
            }
            Test::Search(_, sig) => {
                let text = c.order.kind_range(3);
                let len = text.len();
                if *sig == 0 {
                    make(Source::Range(text), Access::TextScan, len, false)
                } else {
                    make(Source::Signature(*sig), Access::TextSignature, len, false)
                }
            }
        }
    }
}

#[derive(Default)]
pub(super) struct Clause<'q> {
    pub first: Option<Filter<'q>>,
    pub rest: Vec<Filter<'q>>,
}

impl<'q> Clause<'q> {
    pub fn filters(&self) -> impl Iterator<Item = &Filter<'q>> {
        self.first.iter().chain(self.rest.iter())
    }

    pub fn plan<'a>(&self, index: &'a Index) -> Plan<'_, 'q, 'a> {
        if !index.composites.is_empty()
            && let Some(lookup) = self.lookup(index, None)
            && (lookup.exact || lookup.prefix != 0 && lookup.range.is_some() || lookup.prefix > 1)
        {
            return Plan {
                driver: None,
                len: lookup.ids.len(),
                exact: lookup.exact,
                source: Source::Composite(lookup),
                access: Access::Composite,
                intersection: None,
            };
        }
        if let (Some(first), [second]) = (&self.first, self.rest.as_slice())
            && first.is_interval()
            && second.is_interval()
        {
            let a = first.bounds(index);
            let b = second.bounds(index);
            let (driver, range, other, allowed) = if a.len() <= b.len() {
                (first, a, second, b)
            } else {
                (second, b, first, a)
            };
            let intersection = index.columns[other.column]
                .order
                .ranks()
                .map(|rank| (rank, allowed));
            return Plan {
                driver: Some(driver),
                len: range.len(),
                source: Source::Range(range),
                access: Access::Range,
                exact: true,
                intersection,
            };
        }
        self.filters()
            .map(|f| f.plan(index))
            .min_by_key(|p| p.len)
            .unwrap_or(Plan {
                driver: None,
                source: Source::Rows,
                access: Access::Rows,
                len: index.len(),
                exact: true,
                intersection: None,
            })
    }

    pub fn scan<'a>(
        &self,
        index: &'a Index,
        plan: Plan<'_, 'q, 'a>,
        mut visit: impl FnMut(Candidate<'a>) -> bool,
    ) -> bool {
        if plan.len == 0 {
            return true;
        }
        if let Source::Composite(lookup) = &plan.source {
            return lookup.ids.iter().all(|&row| {
                if !lookup.exact && !self.filters().all(|f| f.matches(index, row)) {
                    return true;
                }
                visit(Candidate { index, row })
            });
        }
        if let (Some(filter), Some((ranks, allowed)), Source::Range(range)) =
            (plan.driver, &plan.intersection, &plan.source)
            && let Some(result) =
                index.columns[filter.column]
                    .order
                    .intersect(range.clone(), ranks, allowed, |row| {
                        visit(Candidate { index, row })
                    })
        {
            return result;
        }
        let invert = plan.inverts_residual();
        let intersection = matches!(plan.source, Source::Intersection(_) | Source::Words);
        let resolved = plan.exact || invert || intersection;
        let covered = resolved && self.rest.is_empty();
        let mut accept = |row| {
            let matches = covered
                || self.filters().all(|f| {
                    (resolved && plan.driver.is_some_and(|d| std::ptr::eq(d, f)))
                        || f.matches(index, row)
                });
            !matches || visit(Candidate { index, row })
        };
        let Some(f) = plan.driver else {
            return (0..index.len() as u32).all(accept);
        };
        if !invert {
            return plan.source.walk(index, f, accept);
        }
        // Form NOT of a residual match using one bit per row. Only the
        // positive index candidates need a glob or array membership test.
        let mut live = vec![u64::MAX; index.len().div_ceil(64)];
        if let Some(last) = live.last_mut()
            && !index.len().is_multiple_of(64)
        {
            *last = (1 << (index.len() % 64)) - 1;
        }
        plan.source.walk(index, f, |r| {
            if intersection || !f.matches(index, r) {
                live[r as usize / 64] &= !(1 << (r % 64));
            }
            true
        });
        for (i, mut bits) in live.into_iter().enumerate() {
            while bits != 0 {
                if !accept(i as u32 * 64 + bits.trailing_zeros()) {
                    return false;
                }
                bits &= bits - 1;
            }
        }
        true
    }
}

impl Plan<'_, '_, '_> {
    fn inverts_residual(&self) -> bool {
        self.access == Access::Complement && !self.exact
    }

    pub(super) fn count_single(&self, index: &Index) -> Option<usize> {
        if self.exact {
            return Some(self.len);
        }
        if let Source::Words = self.source {
            let f = self.driver?;
            let Test::Words(words) = &f.test else {
                unreachable!()
            };
            let inv = index.columns[f.column].inverted(&index.rows);
            if words.terms.len() == 1 || self.inverts_residual() {
                let mut n = 0;
                if words.terms.len() == 1 {
                    n = inv.df(&words.terms[0]);
                } else {
                    inv.visit(words, |_| {
                        n += 1;
                        true
                    });
                }
                return Some(if self.inverts_residual() {
                    index.len() - n
                } else {
                    n
                });
            }
        }
        if let Source::Intersection(lists) = &self.source {
            let n = Posting::intersection_len(lists);
            return Some(if self.inverts_residual() {
                index.len() - n
            } else {
                n
            });
        }
        if !self.inverts_residual() {
            return None;
        }
        let f = self.driver?;
        let mut count = index.len();
        self.source.walk(index, f, |row| {
            count -= usize::from(!f.matches(index, row));
            true
        });
        Some(count)
    }
}

impl Source<'_> {
    fn walk(&self, index: &Index, f: &Filter<'_>, mut accept: impl FnMut(u32) -> bool) -> bool {
        let c = &index.columns[f.column];
        match self {
            Source::Composite(c) => c.ids.iter().copied().all(accept),
            Source::Rows => (0..index.len() as u32).all(accept),
            Source::Range(range) => c.order.range(range.clone()).all(accept),
            Source::Ranges(ranges, extra) => {
                ranges
                    .iter()
                    .all(|r| c.order.range(r.clone()).all(&mut accept))
                    && extra.scan(index, c, accept)
            }
            Source::Intersection(lists) => Posting::intersect(lists, accept),
            Source::Posting(posting, false) => posting.is_none_or(|ids| ids.iter().all(accept)),
            Source::Posting(posting, true) => {
                let mut start = 0;
                if let Some(ids) = posting {
                    for excluded in ids.iter() {
                        if !(start..excluded).all(&mut accept) {
                            return false;
                        }
                        start = excluded + 1;
                    }
                }
                (start..index.len() as u32).all(accept)
            }
            Source::Words => {
                let Test::Words(words) = &f.test else {
                    unreachable!()
                };
                c.inverted(&index.rows).visit(words, accept)
            }
            Source::Signature(sig) => {
                let text = c
                    .text
                    .get_or_init(|| TextIndex::build(&index.rows, &c.cells));
                let bits = text
                    .map
                    .as_deref()
                    .map_or(*sig, |map| f.mapped_signature(map));
                text.scan(bits, accept)
            }
        }
    }
}

impl Filter<'_> {
    pub(super) fn can_order(&self) -> bool {
        match self.test {
            Test::Present | Test::Scalar(..) | Test::Set(..) => true,
            Test::Glob(..) => !self.complement(),
            Test::Search(_, sig) => sig == 0 && !self.complement(),
            Test::Array(_) | Test::Words(_) => false,
        }
    }
}

impl Query<'_, '_> {
    /// Describe the hit-producing plan without building lazy indexes or executing it.
    pub fn explain(&self) -> QueryPlan {
        let sort = self.strategy(self.ordered_lookup(self.scope.at(0)).is_some());
        let mut steps = Vec::new();
        for shard in 0..self.scope.len() {
            let index = self.scope.at(shard);
            let name = |col: usize| index.schema.names[col].clone();
            let compound = |lookup: &super::compound::Lookup<'_>, branch| PlanStep {
                shard,
                branch,
                field: Some(name(lookup.key.fields[0])),
                index_name: Some(lookup.key.name.clone()),
                equality_prefix: lookup.prefix,
                range_field: lookup.range.map(name),
                access: Access::Composite,
                candidates: lookup.ids.len(),
                residual: !lookup.exact,
                rank_intersection: false,
            };
            if let Some(lookup) = self.ordered_lookup(index) {
                steps.push(compound(&lookup, None));
                continue;
            }
            if matches!(sort, SortStrategy::Index | SortStrategy::Merge) {
                let plan = self.sort.and_then(|(col, _)| self.ordered_plan(index, col));
                steps.push(PlanStep {
                    shard,
                    branch: None,
                    index_name: None,
                    equality_prefix: 0,
                    range_field: None,
                    field: self.sort.map(|(col, _)| name(col)),
                    access: plan.as_ref().map_or(Access::Ordered, |p| p.access),
                    candidates: plan.as_ref().map_or(index.len(), |p| p.len),
                    residual: !self.previous.is_empty()
                        || !self.current.rest.is_empty()
                        || plan
                            .as_ref()
                            .map_or(self.current.first.is_some(), |p| !p.exact),
                    rank_intersection: false,
                });
            } else {
                for (branch, clause) in self
                    .previous
                    .iter()
                    .chain(std::iter::once(&self.current))
                    .enumerate()
                {
                    let plan = clause.plan(index);
                    if let Source::Composite(lookup) = &plan.source {
                        steps.push(compound(lookup, Some(branch)));
                        continue;
                    }
                    steps.push(PlanStep {
                        shard,
                        branch: Some(branch),
                        index_name: None,
                        equality_prefix: 0,
                        range_field: None,
                        field: plan.driver.map(|f| name(f.column)),
                        access: plan.access,
                        candidates: plan.len,
                        residual: !plan.exact || !clause.rest.is_empty(),
                        rank_intersection: plan.intersection.is_some()
                            && plan
                                .driver
                                .is_some_and(|d| index.columns[d.column].order.is_contiguous()),
                    });
                }
            }
        }
        QueryPlan {
            steps,
            sort,
            keyset: self.after.is_some(),
            offset: self.offset,
            limit: (self.limit != usize::MAX).then_some(self.limit),
        }
    }
}
