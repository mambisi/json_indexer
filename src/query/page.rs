use super::{
    Candidate, Direction, Error, Hit, Index, Query, Result, SortStrategy,
    plan::{Extra, Source},
};
use crate::{Cell, value::Key};
use std::cmp::Ordering;
use std::ops::Range;

/// Owned position in a total order. Valid across read guards, snapshots,
/// compaction, and removal of the row that supplied the position.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Cursor {
    keys: Vec<(String, Direction, Option<Key>)>,
    id: String,
}

impl Cursor {
    /// The ID that breaks ties after all sort keys.
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl<'a, 'q> Query<'a, 'q> {
    pub(super) fn stream(&self, send: impl FnMut(Candidate<'a>) -> bool) {
        let walk = |index: &'a Index| {
            let fields = self
                .sort
                .into_iter()
                .flat_map(move |(col, dir)| self.ordered(index, col, dir));
            let ids = self.sort.is_none().then(|| {
                let anchor = self.after.as_deref().map(Cursor::id);
                index
                    .rows
                    .by_id()
                    .after(&index.rows, anchor)
                    .filter(move |&row| self.matches(index, row))
                    .map(move |row| Candidate { index, row })
            });
            fields.chain(ids.into_iter().flatten())
        };
        if self.scope.len() == 1 {
            walk(self.scope.at(0)).all(send);
        } else {
            crate::merge::merge(
                |a, b| self.compare(a, b),
                (0..self.scope.len())
                    .map(|i| walk(self.scope.at(i)))
                    .collect(),
                send,
            );
        }
    }

    pub(super) fn matches(&self, index: &Index, row: u32) -> bool {
        self.previous
            .iter()
            .chain(std::iter::once(&self.current))
            .any(|clause| clause.filters().all(|f| f.matches(index, row)))
    }

    /// Skip the first n rows in the result order. With no explicit order,
    /// offset (including zero) requests ascending document ID order.
    pub fn offset(mut self, n: usize) -> Self {
        self.offset = n;
        self.id_order = true;
        self
    }

    /// Order by ascending document ID alone when no field order is specified.
    pub fn order_by_id(mut self) -> Self {
        self.id_order = true;
        self
    }

    /// Capture the current sort keys of a hit from this view.
    pub fn cursor(&self, hit: &Hit<'_>) -> Result<Cursor> {
        self.cursor_for(hit.id)
    }

    /// Capture an owned position by live document ID. Set the order first.
    pub fn cursor_for(&self, id: &str) -> Result<Cursor> {
        if self.sort.is_none() && !self.id_order {
            return Err(Error::InvalidQuery("A cursor needs an explicit order"));
        }
        for i in 0..self.scope.len() {
            let index = self.scope.at(i);
            if let Some(r) = index.primary.get(id, &index.rows) {
                let keys = self
                    .sort
                    .iter()
                    .chain(&self.tie_breakers)
                    .map(|&(col, dir)| {
                        let v = index.columns[col].cells[r as usize].read(&index.rows, r);
                        (index.schema.names[col].clone(), dir, v.map(Key::own))
                    })
                    .collect();
                return Ok(Cursor {
                    keys,
                    id: id.to_owned(),
                });
            }
        }
        Err(Error::InvalidQuery("Cursor ID is absent from this view"))
    }

    /// Resume strictly after a saved tuple using the same sort keys and directions.
    /// This does not require the anchor document to still exist.
    pub fn after(mut self, cursor: &Cursor) -> Result<Self> {
        let names = &self.scope.at(0).schema.names;
        let keys = self
            .sort
            .iter()
            .chain(&self.tie_breakers)
            .map(|&(col, dir)| (&names[col], dir));
        if !keys.eq(cursor.keys.iter().map(|(path, dir, _)| (path, *dir))) {
            return Err(Error::InvalidQuery("Cursor order differs from query order"));
        }
        if self.sort.is_none() {
            self.id_order = true;
        }
        self.after = Some(Box::new(cursor.clone()));
        Ok(self)
    }

    pub(super) fn past_cursor(&self, c: Candidate<'a>) -> bool {
        let Some(cursor) = &self.after else {
            return true;
        };
        self.compare_cursor_keys(c)
            .then_with(|| c.index.rows.id(c.row).cmp(&cursor.id))
            .is_gt()
    }

    pub(super) fn compare_cursor_keys(&self, c: Candidate<'a>) -> Ordering {
        let cursor = self.after.as_ref().unwrap();
        for (&(col, dir), (_, _, anchor)) in
            self.sort.iter().chain(&self.tie_breakers).zip(&cursor.keys)
        {
            let v = c.index.columns[col].cells[c.row as usize].read(&c.index.rows, c.row);
            let ord = match (v, anchor) {
                (Some(a), Some(b)) => a.compare(b.value()),
                (Some(_), None) => Ordering::Greater,
                (None, Some(_)) => Ordering::Less,
                _ => Ordering::Equal,
            };
            if !ord.is_eq() {
                return if dir == Direction::Asc {
                    ord
                } else {
                    ord.reverse()
                };
            }
        }
        Ordering::Equal
    }

    pub(super) fn strategy(&self, compound: bool) -> SortStrategy {
        if self.sort.is_none() {
            if !self.id_order {
                return SortStrategy::Unordered;
            }
            return if self.scope.len() == 1 {
                SortStrategy::Index
            } else {
                SortStrategy::Merge
            };
        }
        if compound {
            return if self.scope.len() == 1 {
                SortStrategy::Index
            } else {
                SortStrategy::Merge
            };
        }
        if let Some((col, _)) = self.sort
            && self.tie_breakers.is_empty()
        {
            let seek = self.after.is_some()
                || (self.previous.is_empty()
                    && self
                        .current
                        .first
                        .as_ref()
                        .is_none_or(|f| f.column == col && f.can_order()));
            if seek {
                return if self.scope.len() == 1 {
                    SortStrategy::Index
                } else {
                    SortStrategy::Merge
                };
            }
        }
        if self.limit == usize::MAX {
            SortStrategy::Sort
        } else {
            SortStrategy::TopK
        }
    }

    // Only the first predicate can bound this walk. All other predicates
    // are tested as rows arrive. Multiple OR branches share a single walk.
    pub(super) fn ordered_plan(
        &self,
        index: &'a Index,
        col: usize,
    ) -> Option<super::plan::Plan<'_, 'q, 'a>> {
        self.current
            .first
            .as_ref()
            .filter(|f| self.previous.is_empty() && f.column == col && f.can_order())
            .map(|f| f.plan(index))
    }

    pub(super) fn ordered(
        &self,
        index: &'a Index,
        col: usize,
        dir: Direction,
    ) -> impl Iterator<Item = Candidate<'a>> {
        let column = &index.columns[col];
        let order = &column.order;
        let plan = self.ordered_plan(index, col);
        let covered = self.previous.is_empty()
            && self.current.rest.is_empty()
            && plan
                .as_ref()
                .map_or(self.current.first.is_none(), |p| p.exact);
        let (single, mut many, extra) = match plan.map(|p| p.source) {
            Some(Source::Range(r)) => (Some(r), Vec::new(), Extra::None),
            Some(Source::Ranges(rs, e)) => (None, rs, e),
            None => (Some(0..order.len()), Vec::new(), Extra::Both),
            _ => unreachable!("ordered predicates provide intervals"),
        };
        if dir == Direction::Desc {
            many.reverse();
        }
        let intervals = single.into_iter().chain(many);
        let mut allowed = 0..order.len();
        let mut tied = 0..0;
        let mut include_non_scalar = extra.len(column) > 0;
        let mut start_id = None;
        if let Some(cursor) = &self.after {
            if let Some(key) = &cursor.keys[0].2 {
                let v = key.value();
                let hint = order.hint(v);
                let compare = |r| column.value(&index.rows, r).compare(v);
                let after_id = order.bound(hint, |r| {
                    compare(r)
                        .then_with(|| index.rows.id(r).cmp(&cursor.id))
                        .is_le()
                });
                if dir == Direction::Asc {
                    allowed.start = after_id;
                    include_non_scalar = false;
                } else {
                    // Equal values still use ascending IDs in descending order.
                    tied = after_id..order.bound(hint, |r| compare(r).is_le());
                    allowed.end = order.bound(hint, |r| compare(r).is_lt());
                }
            } else {
                start_id = Some(cursor.id.as_str());
                if dir == Direction::Desc {
                    allowed.end = 0;
                }
            }
        }

        let present = intervals.flat_map(move |bounds| {
            let within = |r: &Range<usize>| bounds.start.max(r.start)..bounds.end.min(r.end);
            let mut rows = within(&allowed);
            if rows.is_empty() {
                rows = 0..0;
            }
            let mut tie = within(&tied);
            if tie.is_empty() {
                tie = 0..0;
            }
            let asc = if dir == Direction::Asc {
                rows.clone()
            } else {
                tie
            };
            let desc = if dir == Direction::Desc { rows } else { 0..0 };
            order
                .range(asc)
                .chain(order.descending(&index.rows, &column.cells, desc))
        });
        let missing = move |side| {
            (include_non_scalar && dir == side)
                .then_some(())
                .into_iter()
                .flat_map(move |_| {
                    order.missing(&index.rows, &column.cells, start_id).filter(
                        move |&r| match extra {
                            Extra::Both => true,
                            Extra::Containers => !matches!(column.cells[r as usize], Cell::Missing),
                            Extra::Missing => matches!(column.cells[r as usize], Cell::Missing),
                            Extra::None => false,
                        },
                    )
                })
        };
        missing(Direction::Asc)
            .chain(present)
            .chain(missing(Direction::Desc))
            .filter(move |&row| covered || self.matches(index, row))
            .map(move |row| Candidate { index, row })
    }
}
