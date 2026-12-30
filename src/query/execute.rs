use super::{Clause, Cursor, Error, Index, Op, Result, SortStrategy};
use crate::Value;
use crate::shared::Guards;
use std::cmp::Ordering;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// A live ID and its JSON, borrowed from the index or read guard.
pub struct Hit<'a> {
    /// The identity supplied at insertion or extracted during bulk import.
    pub id: &'a str,
    /// The original document text.
    pub json: &'a str,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Direction of one sort key. Document IDs break remaining ties in ascending order.
pub enum Direction {
    /// Smallest first, with missing fields before explicit null.
    Asc,
    /// Largest first, with missing fields last.
    Desc,
}
pub(super) enum Scope<'a> {
    Local(&'a Index),
    Shared(&'a Guards<'a>),
}

impl<'a> Scope<'a> {
    pub(super) fn len(&self) -> usize {
        match self {
            Self::Local(_) => 1,
            Self::Shared(guards) => guards.len(),
        }
    }
    pub(super) fn at(&self, i: usize) -> &'a Index {
        match self {
            Self::Local(index) => index,
            Self::Shared(guards) => &guards[i],
        }
    }
}

/// A lazy disjunction of groups of AND predicates. Fields are resolved when the query is built.
/// Counts on a single equality, range or prefix use only the two bounds.
pub struct Query<'a, 'q> {
    pub(super) scope: Scope<'a>,
    pub(super) current: Clause<'q>,
    pub(super) previous: Vec<Clause<'q>>,
    pub(super) sort: Option<(usize, Direction)>,
    pub(super) tie_breakers: Vec<(usize, Direction)>,
    pub(super) limit: usize,
    pub(super) offset: usize,
    pub(super) after: Option<Box<Cursor>>,
    pub(super) or_next: bool,
    pub(super) id_order: bool,
}

#[derive(Clone, Copy)]
pub(super) struct Candidate<'a> {
    pub(super) index: &'a Index,
    pub(super) row: u32,
}

impl<'a, 'q> Query<'a, 'q> {
    pub(crate) fn local(index: &'a Index) -> Self {
        Self::new(Scope::Local(index))
    }
    pub(crate) fn shared(guards: &'a Guards<'a>) -> Self {
        Self::new(Scope::Shared(guards))
    }
    fn new(scope: Scope<'a>) -> Self {
        Self {
            scope,
            current: Clause::default(),
            previous: Vec::new(),
            sort: None,
            tie_breakers: Vec::new(),
            limit: usize::MAX,
            offset: 0,
            after: None,
            or_next: false,
            id_order: false,
        }
    }

    /// Start a new group joined to earlier groups by OR. Each following
    /// [filter](Self::filter) belongs to this new group. A document matching
    /// several groups is returned once. Sort and limit apply to the union.
    ///
    /// ```
    /// use json_index_codex::{Index, Op};
    /// let mut index = Index::new(["age", "city"])?;
    /// index.insert("a", r#"{"age":42,"city":"Lima"}"#)?;
    /// index.insert("b", r#"{"age":20,"city":"Oslo"}"#)?;
    /// let q = index.query().filter("age", Op::Gt, 30)?
    ///     .or_filter("city", Op::Eq, "Lima")?.filter("age", Op::Ge, 18)?;
    /// assert_eq!(q.count(), 1);
    /// # Ok::<(), json_index_codex::Error>(())
    /// ```
    pub fn or_filter(self, path: &str, op: Op, value: impl Into<Value<'q>>) -> Result<Self> {
        self.or().filter(path, op, value)
    }

    /// Add a sort key in priority order. Missing fields sort before null in ascending order.
    #[inline]
    pub fn order_by(mut self, path: &str, direction: Direction) -> Result<Self> {
        if self.after.is_some() {
            return Err(Error::InvalidQuery("Set sort keys before the cursor"));
        }
        let field = (self.scope.at(0).schema.field(path)?, direction);
        if self.sort.is_none() {
            self.sort = Some(field)
        } else {
            self.tie_breakers.push(field);
        }
        Ok(self)
    }

    /// Set the maximum number of matches to count or return, after ordering.
    pub fn limit(mut self, n: usize) -> Self {
        self.limit = n;
        self
    }

    /// Count matches after cursor, offset and limit without copying hits.
    #[inline]
    pub fn count(&self) -> usize {
        if self.after.is_none()
            && self.previous.is_empty()
            && self.scope.len() == 1
            && self.current.rest.is_empty()
            && let Some(f) = &self.current.first
            && f.is_interval()
        {
            return f
                .bounds(self.scope.at(0))
                .len()
                .saturating_sub(self.offset)
                .min(self.limit);
        }
        self.count_planned()
    }
    fn count_planned(&self) -> usize {
        if self.after.is_some() {
            let mut n = 0;
            self.visit_candidates(|_| n += 1);
            return n;
        }
        let window = |n: usize| n.saturating_sub(self.offset).min(self.limit);
        let max = self.limit.saturating_add(self.offset);
        let mut total = 0;
        for i in 0..self.scope.len() {
            if total == max {
                break;
            }
            let index = self.scope.at(i);
            let mut count = |_| {
                total += 1;
                total < max
            };
            if self.previous.is_empty() {
                let plan = self.current.plan(index);
                if (self.current.rest.is_empty() || plan.access == super::Access::Composite)
                    && let Some(n) = plan.count_single(index)
                {
                    total += n.min(max - total);
                } else {
                    self.current.scan(index, plan, &mut count);
                }
            } else {
                self.scan(index, count);
            }
        }
        window(total)
    }

    pub(super) fn scan(
        &self,
        index: &'a Index,
        mut visit: impl FnMut(Candidate<'a>) -> bool,
    ) -> bool {
        if self.previous.is_empty() {
            return self.current.scan(index, self.current.plan(index), visit);
        }
        // Each conjunction chooses its own narrowest interval. Deduplicate
        // overlap with a transient bit per row in just the current shard.
        let mut seen = vec![0u64; index.len().div_ceil(64)];
        for clause in self.previous.iter().chain(std::iter::once(&self.current)) {
            if !clause.scan(index, clause.plan(index), |c| {
                let word = &mut seen[c.row as usize / 64];
                let bit = 1u64 << (c.row % 64);
                if *word & bit != 0 {
                    return true;
                }
                *word |= bit;
                visit(c)
            }) {
                return false;
            }
        }
        true
    }

    pub(super) fn compare(&self, a: &Candidate<'a>, b: &Candidate<'a>) -> Ordering {
        for &(col, direction) in self.sort.iter().chain(&self.tie_breakers) {
            let field = |c: Candidate<'a>| {
                c.index.columns[col].cells[c.row as usize].read(&c.index.rows, c.row)
            };
            let ord = match (field(*a), field(*b)) {
                (Some(x), Some(y)) => x.compare(y),
                (Some(_), None) => Ordering::Greater,
                (None, Some(_)) => Ordering::Less,
                _ => Ordering::Equal,
            };
            if ord != Ordering::Equal {
                return if direction == Direction::Asc {
                    ord
                } else {
                    ord.reverse()
                };
            }
        }
        a.index.rows.id(a.row).cmp(b.index.rows.id(b.row))
    }

    /// Deliver hits by reference. With no ordering this streams from the
    /// narrowest interval and stops at the limit, without a result vector.
    pub fn for_each(&self, mut visit: impl FnMut(Hit<'a>)) {
        self.visit_candidates(|c| visit(c.index.rows.hit(c.row)));
    }

    pub(super) fn visit_candidates(&self, mut visit: impl FnMut(Candidate<'a>)) {
        self.execute(&mut visit);
    }

    // Keep the entire planner and merge machinery in one compiled function.
    // The final consumer is called only for rows that survive the page.
    fn execute(&self, mut visit: &mut dyn FnMut(Candidate<'a>)) {
        if self.limit == 0 {
            return;
        }
        if self.offset >= 32 && self.seek_window(&mut visit) {
            return;
        }
        let mut skip = self.offset;
        let mut remaining = self.limit;
        let mut send = |c: Candidate<'a>| {
            if skip > 0 {
                skip -= 1;
                return true;
            }
            visit(c);
            remaining -= 1;
            remaining != 0
        };
        if let Some(first) = self.ordered_lookup(self.scope.at(0)) {
            self.stream_composite(first, send);
            return;
        }
        match self.strategy(false) {
            SortStrategy::Unordered => {
                for i in 0..self.scope.len() {
                    if !self.scan(self.scope.at(i), &mut send) {
                        break;
                    }
                }
                return;
            }
            SortStrategy::Index | SortStrategy::Merge => {
                self.stream(send);
                return;
            }
            SortStrategy::Sort | SortStrategy::TopK => {}
        }
        let window = self.offset.saturating_add(self.limit);
        // Keep at most 2*k candidates when a limit is supplied. Sorting never
        // touches the stored documents or reparses an indexed field.
        let mut best = Vec::new();
        let cmp = |a: &Candidate<'a>, b: &Candidate<'a>| self.compare(a, b);
        for i in 0..self.scope.len() {
            let index = self.scope.at(i);
            let keep = |c| {
                if !self.past_cursor(c) {
                    return true;
                }
                best.push(c);
                if best.len() == window.saturating_mul(2) {
                    best.select_nth_unstable_by(window, cmp);
                    best.truncate(window);
                }
                true
            };
            self.scan(index, keep);
        }
        best.sort_unstable_by(cmp);
        best.into_iter().all(send);
    }

    /// Return borrowed results up to the limit, ordered by any requested sort keys.
    pub fn collect(&self) -> Vec<Hit<'a>> {
        if self.after.is_some() || self.offset != 0 || self.id_order {
            let mut hits = Vec::with_capacity(self.limit.min(32));
            self.for_each(|hit| hits.push(hit));
            return hits;
        }
        // A short prefix or suffix with distinct hints is already in final
        // order. Include one neighbour when checking for a tie at the limit.
        if self.previous.is_empty()
            && self.scope.len() == 1
            && self.current.first.is_none()
            && self.tie_breakers.is_empty()
            && let Some((field, dir)) = self.sort
        {
            let index = self.scope.at(0);
            let column = &index.columns[field];
            let order = &column.order;
            let k = self.limit.min(index.len());
            let missing = index.len() - order.len();
            let hit = |r| index.rows.hit(r);
            if k == 0 {
                return Vec::new();
            }
            if dir == Direction::Asc && k <= missing {
                return order
                    .missing(&index.rows, &column.cells, None)
                    .take(k)
                    .map(hit)
                    .collect();
            }
            if dir == Direction::Asc
                && missing == 0
                && let Some(ids) = order.contiguous_rows(0..k)
            {
                return ids.map(hit).collect();
            }
            if dir == Direction::Desc
                && let Some(ids) = order.descending_window(k)
            {
                return ids.map(hit).collect();
            }
            let mut hits = Vec::with_capacity(k);
            self.for_each(|hit| hits.push(hit));
            return hits;
        }
        // Exact-size intervals can fill a single allocation, even for wide ranges.
        if self.previous.is_empty()
            && self.scope.len() == 1
            && self.sort.is_none()
            && self.current.rest.is_empty()
            && let Some(f) = &self.current.first
            && f.is_interval()
            && self.scope.at(0).composites.is_empty()
        {
            let index = self.scope.at(0);
            let mut range = f.bounds(index);
            range.end = range.start + range.len().min(self.limit);
            let order = &index.columns[f.column].order;
            if let Some(ids) = order.contiguous_rows(range.clone()) {
                return ids.map(|r| index.rows.hit(r)).collect();
            }
            let mut hits = Vec::with_capacity(range.len());
            hits.extend(order.range(range).map(|r| index.rows.hit(r)));
            return hits;
        }
        if self.previous.is_empty()
            && self.scope.len() == 1
            && self.sort.is_none()
            && self.current.rest.len() == 1
        {
            let index = self.scope.at(0);
            let plan = self.current.plan(index);
            // Estimate only the initial allocation. The two filters can be
            // correlated, so cap speculative space and grow on demand.
            let estimate = plan.intersection.as_ref().map_or(0, |(_, allowed)| {
                let n = plan
                    .len
                    .saturating_mul(allowed.len())
                    .div_ceil(index.len().max(1));
                n.min(4096)
                    .next_power_of_two()
                    .min(plan.len)
                    .min(self.limit)
            });
            let mut hits = Vec::with_capacity(estimate);
            if self.limit > 0 {
                self.current.scan(index, plan, |c| {
                    hits.push(index.rows.hit(c.row));
                    hits.len() < self.limit
                });
            }
            return hits;
        }
        let mut hits = if self.limit <= 64 {
            Vec::with_capacity(self.limit)
        } else {
            Vec::new()
        };
        self.for_each(|hit| hits.push(hit));
        hits
    }
}

impl std::fmt::Debug for Query<'_, '_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Query")
            .field("plan", &self.explain())
            .finish()
    }
}
