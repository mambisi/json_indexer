//! Seek by rank for exact ordered windows. In a descending order the
//! reversed rank picks the right value but reverses the document IDs
//! within its run. Reflect the position inside that run a second time.
use super::{Candidate, Direction, Index, Query, compound::Lookup};
use crate::composite::compare;
use std::ops::Range;

enum Order<'a> {
    Id,
    Column {
        field: usize,
        range: Range<usize>,
        gaps: usize,
        reverse: bool,
    },
    Composite(Lookup<'a>),
}

struct Window<'a> {
    index: &'a Index,
    order: Order<'a>,
    ranks: Range<usize>,
    ties: Range<usize>,
}

impl<'a> Window<'a> {
    fn new(index: &'a Index, query: &Query<'a, '_>) -> Option<Self> {
        let (order, n) = if let Some(lookup) = query.ordered_lookup(index) {
            if !lookup.exact {
                return None;
            }
            let n = lookup.ids.len();
            (Order::Composite(lookup), n)
        } else if let Some((field, dir)) = query.sort {
            if !query.tie_breakers.is_empty() || !query.current.rest.is_empty() {
                return None;
            }
            let order = &index.columns[field].order;
            let (range, gaps) = match &query.current.first {
                Some(filter) if filter.column == field && filter.is_interval() => {
                    (filter.bounds(index), 0)
                }
                None => (0..order.len(), index.len() - order.len()),
                _ => return None,
            };
            let n = range.len() + gaps;
            (
                Order::Column {
                    field,
                    range,
                    gaps,
                    reverse: dir == Direction::Desc,
                },
                n,
            )
        } else if query.id_order && query.current.first.is_none() {
            (Order::Id, index.len())
        } else {
            return None;
        };
        Some(Self {
            index,
            order,
            ranks: 0..n,
            ties: 0..0,
        })
    }

    // Random probes during multi-way selection never advance iteration.
    fn at(&self, rank: usize) -> Candidate<'a> {
        Self::locate(self.index, &self.order, rank, &mut (0..0))
    }

    fn locate(
        index: &'a Index,
        source: &Order<'a>,
        rank: usize,
        ties: &mut Range<usize>,
    ) -> Candidate<'a> {
        let rows = &index.rows;
        let row = match source {
            Order::Id => rows.by_id().at(rank),
            Order::Column {
                field,
                range,
                gaps,
                reverse,
            } => {
                let col = &index.columns[*field];
                let order = &col.order;
                let missing = |at| {
                    col.missing_ranks.get_or_init(|| {
                        order
                            .missing(rows, &col.cells, None)
                            .collect::<Vec<_>>()
                            .into_boxed_slice()
                    })[at]
                };
                if *reverse {
                    if rank >= range.len() {
                        missing(rank - range.len())
                    } else {
                        if Range::is_empty(ties) {
                            *ties = order.reverse_run(rows, &col.cells, range, rank);
                        }
                        order.at(ties.next().unwrap()) as u32
                    }
                } else if rank < *gaps {
                    missing(rank)
                } else {
                    order.at(range.start + rank - gaps) as u32
                }
            }
            Order::Composite(lookup) => {
                let ids = lookup.ids;
                if !lookup.reverse {
                    ids[rank]
                } else if let Some(at) = ties.next() {
                    ids[at]
                } else {
                    let i = ids.len() - rank - 1;
                    let cmp = |&r: &u32| {
                        for &field in &lookup.key.fields[lookup.prefix..] {
                            let cell =
                                |r: u32| index.columns[field].cells[r as usize].read(rows, r);
                            let ord = compare(cell(r), cell(ids[i]));
                            if !ord.is_eq() {
                                return ord;
                            }
                        }
                        std::cmp::Ordering::Equal
                    };
                    let start = ids[..i].partition_point(|r| cmp(r).is_lt());
                    let tail = ids[i + 1..].partition_point(|r| cmp(r).is_eq());
                    *ties = start + tail + 1..i + tail + 1;
                    ids[start + tail]
                }
            }
        };
        Candidate { index, row }
    }
}

impl<'a> Iterator for Window<'a> {
    type Item = Candidate<'a>;
    fn next(&mut self) -> Option<Self::Item> {
        let rank = self.ranks.next()?;
        Some(Self::locate(self.index, &self.order, rank, &mut self.ties))
    }
}

impl<'a> Query<'a, '_> {
    pub(super) fn seek_window(&self, visit: &mut impl FnMut(Candidate<'a>)) -> bool {
        if self.after.is_some() || !self.previous.is_empty() || self.limit > 1024 {
            return false;
        }
        if self.scope.len() == 1 {
            let Some(mut rows) = Window::new(self.scope.at(0), self) else {
                return false;
            };
            rows.ranks.start = self.offset.min(rows.ranks.end);
            rows.take(self.limit).for_each(visit);
            return true;
        }
        let Some(mut runs) = (0..self.scope.len())
            .map(|i| Window::new(self.scope.at(i), self))
            .collect::<Option<Vec<_>>>()
        else {
            return false;
        };
        // Of s sorted runs, the smallest of their k-th keys is preceded
        // by fewer than s*k rows. Its entire prefix can be discarded.
        let mut skip = self.offset;
        while skip > 0 {
            runs.retain(|run| !run.ranks.is_empty());
            if runs.is_empty() {
                return true;
            }
            let step = (skip / runs.len()).max(1);
            let mut smallest = None;
            for (i, run) in runs.iter().enumerate() {
                let n = step.min(run.ranks.len());
                let last = run.at(run.ranks.start + n - 1);
                if smallest
                    .as_ref()
                    .is_none_or(|(_, _, c)| self.compare(&last, c).is_lt())
                {
                    smallest = Some((i, n, last));
                }
            }
            let (i, n, _) = smallest.unwrap();
            runs[i].ranks.start += n;
            skip -= n;
        }
        let mut left = self.limit;
        crate::merge::merge(
            |a, b| self.compare(a, b),
            runs,
            |c| {
                visit(c);
                left -= 1;
                left != 0
            },
        );
        true
    }
}
