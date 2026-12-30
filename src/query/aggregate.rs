//! Reductions consume row numbers. Key strings borrow the original column,
//! and no Hit, document, or list of the rows in a group is constructed.
use super::{Candidate, Dictionary, Error, Index, Query, Result, Value};
use crate::Cell;
use crate::table::Table;
use std::cmp::Ordering;

/// Numeric summary. Nulls, missing fields and non-numeric values are ignored.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Stats<'a> {
    /// Number of numeric inputs.
    pub count: usize,
    /// Smallest numeric input, retaining its original representation.
    pub min: Option<Value<'a>>,
    /// Largest numeric input.
    pub max: Option<Value<'a>>,
    /// Numeric total, zero for an empty input.
    pub sum: f64,
    /// Exact total for an integer-only input.
    pub integer_sum: Option<i128>,
    /// Arithmetic mean, absent for an empty input.
    pub avg: Option<f64>,
}

/// One group of rows. The key borrows the index, independently of the query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Group<'a> {
    /// Missing is None. Explicit null is Some(Value::Null).
    pub key: Option<Value<'a>>,
    /// Number of documents, including those with no numeric measure.
    pub count: usize,
    /// Number of numeric inputs to the requested measure.
    pub numeric_count: usize,
    /// Sum for a requested measure, or None for a count-only query.
    pub sum: Option<f64>,
    /// Exact integer total if a measure was requested and all inputs were integers.
    pub integer_sum: Option<i128>,
    /// Mean of the numeric inputs, if any.
    pub avg: Option<f64>,
}

#[derive(Default, Clone)]
pub(crate) struct Accumulator<'a> {
    count: usize,
    min: Option<Value<'a>>,
    max: Option<Value<'a>>,
    integers: i128,
    floating: bool,
    sum: f64,
    correction: f64,
}

impl<'a> Accumulator<'a> {
    // Neumaier compensation preserves small terms in mixed-magnitude sums.
    fn add_float(&mut self, x: f64) {
        let next = self.sum + x;
        self.correction += if self.sum.abs() >= x.abs() {
            (self.sum - next) + x
        } else {
            (x - next) + self.sum
        };
        self.sum = next;
    }
    fn add(&mut self, x: Option<Value<'a>>) {
        let Some(v) = x else { return };
        match v {
            Value::Int(i) => self.integers += i as i128,
            Value::UInt(i) => self.integers += i as i128,
            Value::Float(x) => {
                self.floating = true;
                self.add_float(x);
            }
            _ => return,
        }
        self.count += 1;
        if self.min.is_none_or(|old| v.compare(old).is_lt()) {
            self.min = Some(v);
        }
        if self.max.is_none_or(|old| v.compare(old).is_gt()) {
            self.max = Some(v);
        }
    }
    fn merge(&mut self, rhs: &Self) {
        self.count += rhs.count;
        self.integers += rhs.integers;
        if rhs.floating {
            self.floating = true;
            self.add_float(rhs.sum);
            self.add_float(rhs.correction);
        }
        if let Some(min) = rhs.min
            && self.min.is_none_or(|v| min.compare(v).is_lt())
        {
            self.min = Some(min);
        }
        if let Some(max) = rhs.max
            && self.max.is_none_or(|v| max.compare(v).is_gt())
        {
            self.max = Some(max);
        }
    }
    fn finish(mut self) -> Result<Stats<'a>> {
        let high = self.integers as f64;
        self.add_float(high);
        self.add_float((self.integers - high as i128) as f64);
        let sum = self.sum + self.correction;
        if !sum.is_finite() {
            return Err(Error::NumericOverflow);
        }
        Ok(Stats {
            count: self.count,
            min: self.min,
            max: self.max,
            sum,
            integer_sum: (!self.floating).then_some(self.integers),
            avg: (self.count > 0).then(|| sum / self.count as f64),
        })
    }
}

impl Accumulator<'static> {
    // The ordered numeric interval already supplies the extrema and count.
    // Sum a dense column sequentially, or only visit the numeric rows when sparse.
    fn summarize(col: &crate::Column) -> Self {
        let numbers = col.order.kind_range(2);
        if numbers.is_empty() {
            return Self::default();
        }
        let number = |rank| match col.cells[col.order.at(rank) as u32 as usize] {
            Cell::Int(n) => Value::Int(n),
            Cell::UInt(n) => Value::UInt(n),
            Cell::Float(n) => Value::Float(n),
            _ => unreachable!("numeric rank"),
        };
        let mut a = Self {
            count: numbers.len(),
            min: Some(number(numbers.start)),
            max: Some(number(numbers.end - 1)),
            ..Default::default()
        };
        let mut add = |c: &Cell| match c {
            Cell::Int(v) => a.integers += *v as i128,
            Cell::UInt(v) => a.integers += *v as i128,
            Cell::Float(v) => {
                a.floating = true;
                a.add_float(*v);
            }
            _ => {}
        };
        if numbers.len() < col.cells.len() / 16 {
            for r in col.order.range(numbers) {
                add(&col.cells[r as usize]);
            }
        } else {
            for c in &col.cells {
                add(c);
            }
        }
        a
    }
}

impl<'a> Candidate<'a> {
    fn value(self, col: usize) -> Option<Value<'a>> {
        self.index.columns[col].cells[self.row as usize].read(&self.index.rows, self.row)
    }
}

impl<'a, 'q> Query<'a, 'q> {
    fn full_page(&self) -> bool {
        self.offset == 0 && self.limit == usize::MAX && self.after.is_none()
    }
    fn unfiltered(&self) -> bool {
        self.full_page() && self.current.first.is_none() && self.previous.is_empty()
    }

    // A sort alone cannot affect membership. Discard it for a reduction
    // over the complete result set, but respect any requested page.
    fn reduce(&self, mut visit: impl FnMut(Candidate<'a>)) {
        if self.full_page() {
            for i in 0..self.scope.len() {
                self.scan(self.scope.at(i), |c| {
                    visit(c);
                    true
                });
            }
        } else {
            self.visit_candidates(visit)
        }
    }

    /// Compute numeric count, min, max, sum and mean in one pass.
    pub fn stats(&self, path: &str) -> Result<Stats<'a>> {
        let col = self.scope.at(0).schema.field(path)?;
        let mut acc = Accumulator::default();
        if self.unfiltered() {
            for i in 0..self.scope.len() {
                let column = &self.scope.at(i).columns[col];
                let summary = column
                    .stats
                    .get_or_init(|| Box::new(Accumulator::summarize(column)));
                acc.merge(summary);
            }
        } else {
            self.reduce(|c| acc.add(c.value(col)));
        }
        acc.finish()
    }

    /// Sum numeric values. Use [Self::stats] for exact integer totals.
    pub fn sum(&self, path: &str) -> Result<f64> {
        Ok(self.stats(path)?.sum)
    }

    /// Mean of the numeric values only. Empty inputs have no mean.
    pub fn avg(&self, path: &str) -> Result<Option<f64>> {
        Ok(self.stats(path)?.avg)
    }

    /// Minimum non-null scalar in the same type order as ORDER BY.
    pub fn min(&self, path: &str) -> Result<Option<Value<'a>>> {
        self.extreme(path, Ordering::Less)
    }

    /// Maximum non-null scalar in the same type order as ORDER BY.
    pub fn max(&self, path: &str) -> Result<Option<Value<'a>>> {
        self.extreme(path, Ordering::Greater)
    }

    fn extreme(&self, path: &str, which: Ordering) -> Result<Option<Value<'a>>> {
        let col = self.scope.at(0).schema.field(path)?;
        let mut result = None;
        let mut update = |c: Candidate<'a>| {
            if let Some(v) = c.value(col)
                && !matches!(v, Value::Null)
                && result.is_none_or(|old| v.compare(old) == which)
            {
                result = Some(v);
            }
        };
        if self.current.first.is_none()
            && self.offset == 0
            && self.after.is_none()
            && self.limit == usize::MAX
        {
            for i in 0..self.scope.len() {
                let index = self.scope.at(i);
                let order = &index.columns[col].order;
                let mut ids = order.range(order.kind_range(0).end..order.len());
                let id = if which == Ordering::Less {
                    ids.next()
                } else {
                    ids.next_back()
                };
                if let Some(row) = id {
                    update(Candidate { index, row });
                }
            }
        } else {
            self.reduce(update);
        }
        Ok(result)
    }

    /// Group matching documents by a scalar path, keeping missing and null separate.
    /// Container-valued group keys are skipped.
    pub fn group_by(self, path: &str) -> Result<GroupBy<'a, 'q>> {
        let column = self.scope.at(0).schema.field(path)?;
        Ok(GroupBy {
            query: self,
            column,
        })
    }
}

fn compare_key(a: Option<Value<'_>>, b: Option<Value<'_>>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.compare(b),
        _ => a.is_some().cmp(&b.is_some()),
    }
}

/// A grouped reduction over the matching page.
#[derive(Debug)]
pub struct GroupBy<'a, 'q> {
    query: Query<'a, 'q>,
    column: usize,
}

impl<'a> GroupBy<'a, '_> {
    fn key(&self, c: Candidate<'a>) -> Option<Option<Value<'a>>> {
        let cell = &c.index.columns[self.column].cells[c.row as usize];
        if matches!(cell, Cell::Array(_) | Cell::Object(_)) {
            return None;
        }
        Some(c.value(self.column))
    }

    // A page crossing shards must reduce in global order. Complete queries
    // can accumulate per-shard groups and merge the small group sets.
    fn dictionaries(&self) -> Option<Vec<(&'a Index, &'a Dictionary)>> {
        if self.query.scope.len() > 1 && !self.query.full_page() {
            return None;
        }
        (0..self.query.scope.len())
            .map(|i| {
                let index = self.query.scope.at(i);
                let col = &index.columns[self.column];
                let cached = col.groups.get();
                if cached.is_none() && !self.query.unfiltered() && self.query.previous.is_empty() {
                    let bound = self.query.current.plan(index).len.min(self.query.limit);
                    if bound < index.len() / 32 {
                        return None;
                    }
                }
                col.groups
                    .get_or_init(|| Dictionary::build(index, self.column))
                    .as_ref()
                    .map(|dict| (index, dict))
            })
            .collect()
    }

    fn per_shard(&self, index: &'a Index, mut visit: impl FnMut(Candidate<'a>)) {
        if self.query.full_page() {
            self.query.scan(index, |c| {
                visit(c);
                true
            });
        } else {
            self.query.visit_candidates(visit);
        }
    }

    fn counts(&self) -> Vec<Group<'a>> {
        let mut groups = Table::<_, usize>::default();
        if let Some(dictionaries) = self.dictionaries() {
            for (index, dict) in dictionaries {
                let mut counts = Vec::new();
                if !self.query.unfiltered() {
                    counts.resize(dict.len(), 0usize);
                    self.per_shard(index, |c| {
                        if let Some(i) = dict.code(c) {
                            counts[i] += 1;
                        }
                    });
                }
                for (i, (row, total)) in dict.entries().enumerate() {
                    let n = counts.get(i).copied().unwrap_or(total);
                    if n != 0 {
                        let key = Candidate { index, row }.value(self.column);
                        *groups.get_or_insert(key, || key) += n;
                    }
                }
            }
        } else {
            self.query.reduce(|c| {
                if let Some(key) = self.key(c) {
                    *groups.get_or_insert(key, || key) += 1;
                }
            });
        }
        groups
            .into_pairs()
            .map(|(key, count)| Group {
                key,
                count,
                numeric_count: 0,
                sum: None,
                integer_sum: None,
                avg: None,
            })
            .collect()
    }

    /// Count documents per group, in ascending group key order.
    pub fn count(&self) -> Vec<Group<'a>> {
        let mut groups = self.counts();
        groups.sort_unstable_by(|a, b| compare_key(a.key, b.key));
        groups
    }

    /// Compute count, sum and mean in one pass, in ascending group key order.
    pub fn sum(&self, path: &str) -> Result<Vec<Group<'a>>> {
        let col = self.query.scope.at(0).schema.field(path)?;
        let mut groups = Table::<_, (usize, Accumulator<'a>)>::default();
        if let Some(dictionaries) = self.dictionaries() {
            for (index, dict) in dictionaries {
                let mut stats = vec![(0usize, Accumulator::default()); dict.len()];
                self.per_shard(index, |c| {
                    if let Some(i) = dict.code(c) {
                        let (n, acc) = &mut stats[i];
                        *n += 1;
                        match index.columns[col].cells[c.row as usize] {
                            Cell::Int(v) => {
                                acc.count += 1;
                                acc.integers += v as i128;
                            }
                            Cell::UInt(v) => {
                                acc.count += 1;
                                acc.integers += v as i128;
                            }
                            Cell::Float(v) => {
                                acc.count += 1;
                                acc.floating = true;
                                acc.add_float(v);
                            }
                            _ => {}
                        }
                    }
                });
                for ((row, _), (n, acc)) in dict.entries().zip(stats) {
                    if n == 0 {
                        continue;
                    }
                    let key = Candidate { index, row }.value(self.column);
                    let (count, target) = groups.get_or_insert(key, || key);
                    *count += n;
                    target.merge(&acc);
                }
            }
        } else {
            self.query.reduce(|c| {
                if let Some(key) = self.key(c) {
                    let (count, acc) = groups.get_or_insert(key, || key);
                    *count += 1;
                    acc.add(c.value(col));
                }
            });
        }
        let mut result = groups
            .into_pairs()
            .map(|(key, (count, acc))| {
                let stats = acc.finish()?;
                Ok(Group {
                    key,
                    count,
                    numeric_count: stats.count,
                    sum: Some(stats.sum),
                    integer_sum: stats.integer_sum,
                    avg: stats.avg,
                })
            })
            .collect::<Result<Vec<_>>>()?;
        result.sort_unstable_by(|a, b| compare_key(a.key, b.key));
        Ok(result)
    }

    /// Compute grouped means and their supporting counts and sums.
    pub fn avg(&self, path: &str) -> Result<Vec<Group<'a>>> {
        self.sum(path)
    }

    /// Return the k largest groups by count. Smaller group keys break ties.
    pub fn top_k(&self, k: usize) -> Vec<Group<'a>> {
        if k == 0 {
            return Vec::new();
        }
        let mut groups = self.counts();
        let cmp = |a: &Group<'a>, b: &Group<'a>| {
            b.count
                .cmp(&a.count)
                .then_with(|| compare_key(a.key, b.key))
        };
        if k < groups.len() {
            groups.select_nth_unstable_by(k, cmp);
            groups.truncate(k);
        }
        groups.sort_unstable_by(cmp);
        groups
    }
}
