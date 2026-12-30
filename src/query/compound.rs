//! Seek consecutive equal keys, then intersect bounds on the next key.
//! All remaining predicates are checked against the narrowed row stream.
use super::{Candidate, Clause, Direction, Index, Op, Query, Value, predicate::Test};
use crate::composite::{Composite, compare};

#[derive(Clone, Copy)]
pub(super) struct Lookup<'a> {
    pub key: &'a Composite,
    pub ids: &'a [u32],
    pub prefix: usize,
    pub range: Option<usize>,
    pub exact: bool,
    pub reverse: bool,
}

fn restrict<'a>(
    ids: &'a [u32],
    index: &Index,
    col: usize,
    op: Op,
    operand: Value<'_>,
) -> &'a [u32] {
    let get = |r: u32| index.columns[col].cells[r as usize].read(&index.rows, r);
    let at = |&r: &u32| compare(get(r), Some(operand));
    let before = |&r: &u32| get(r).is_none_or(|v| v.kind() < operand.kind());
    let through = |&r: &u32| get(r).is_none_or(|v| v.kind() <= operand.kind());
    let lo = match op {
        Op::Lt | Op::Le => ids.partition_point(before),
        Op::Gt => ids.partition_point(|r| at(r).is_le()),
        _ => ids.partition_point(|r| at(r).is_lt()),
    };
    let tail = &ids[lo..];
    let len = match op {
        Op::Gt | Op::Ge => tail.partition_point(through),
        Op::Lt => tail.partition_point(|r| at(r).is_lt()),
        _ => tail.partition_point(|r| at(r).is_le()),
    };
    &tail[..len]
}

impl Clause<'_> {
    pub(super) fn lookup<'a>(
        &self,
        index: &'a Index,
        order: Option<&Query<'_, '_>>,
    ) -> Option<Lookup<'a>> {
        index
            .composites
            .iter()
            .filter_map(|key| {
                let mut ids = key.ids.as_slice();
                let mut prefix = 0;
                let mut range = None;
                let mut used = 0;
                for &col in &key.fields {
                    let mut equal = false;
                    let mut bound = false;
                    for f in self
                        .filters()
                        .filter(|f| f.column == col && f.is_interval())
                    {
                        let Test::Scalar(op, v) = f.test else {
                            continue;
                        };
                        if op == Op::Prefix {
                            continue;
                        }
                        equal |= op == Op::Eq;
                        bound = true;
                        ids = restrict(ids, index, col, op, v);
                        used += 1;
                    }
                    if !equal {
                        if bound {
                            range = Some(col);
                        }
                        break;
                    }
                    prefix += 1;
                }
                let mut reverse = false;
                if let Some(q) = order {
                    let mut requested = q
                        .sort
                        .iter()
                        .chain(&q.tie_breakers)
                        .filter(|(col, _)| !key.fields[..prefix].contains(col));
                    for (i, &col) in key.fields[prefix..].iter().enumerate() {
                        let &(field, dir) = requested.next()?;
                        if field != col || (i > 0 && reverse != (dir == Direction::Desc)) {
                            return None;
                        }
                        reverse = dir == Direction::Desc;
                    }
                    if requested.next().is_some() {
                        return None;
                    }
                } else if used == 0 {
                    return None;
                }
                Some(Lookup {
                    key,
                    ids,
                    prefix,
                    range,
                    exact: used == self.filters().count(),
                    reverse,
                })
            })
            .min_by_key(|s| (s.ids.len(), !s.exact, std::cmp::Reverse(s.prefix)))
    }
}

impl<'a> Query<'a, '_> {
    pub(super) fn ordered_lookup(&self, index: &'a Index) -> Option<Lookup<'a>> {
        if self.sort.is_none() || !self.previous.is_empty() || index.composites.is_empty() {
            return None;
        }
        self.current.lookup(index, Some(self))
    }

    pub(super) fn stream_composite(
        &self,
        first: Lookup<'a>,
        send: impl FnMut(Candidate<'a>) -> bool,
    ) {
        let walk = |shard: usize| {
            let index = self.scope.at(shard);
            let lookup = if shard == 0 {
                first
            } else {
                self.ordered_lookup(index)
                    .expect("all partitions share the same definitions")
            };
            let mut ids = lookup.ids;
            let c = |row| Candidate { index, row };
            // Reverse the order of whole value groups, retaining ascending
            // primary IDs inside ties. A cursor can split a group.
            let equal = move |a: u32, b: u32| {
                lookup.key.fields[lookup.prefix..].iter().all(|&col| {
                    let v = |r: u32| index.columns[col].cells[r as usize].read(&index.rows, r);
                    compare(v(a), v(b)).is_eq()
                })
            };
            let mut run = [].as_slice().iter().copied();
            if self.after.is_some() {
                if lookup.reverse {
                    // In ascending storage, lower tuples are past a descending cursor.
                    let end = ids.partition_point(|&row| self.compare_cursor_keys(c(row)).is_gt());
                    let tied_end = end
                        + ids[end..]
                            .partition_point(|&row| self.compare_cursor_keys(c(row)).is_eq());
                    let tied = &ids[end..tied_end];
                    run = tied[tied.partition_point(|&r| !self.past_cursor(c(r)))..]
                        .iter()
                        .copied();
                    ids = &ids[..end];
                } else {
                    ids = &ids[ids.partition_point(|&r| !self.past_cursor(c(r)))..];
                }
            }
            std::iter::from_fn(move || {
                if let Some(r) = run.next() {
                    return Some(r);
                }
                if !lookup.reverse {
                    return ids.split_off_first().copied();
                }
                let last = *ids.last()?;
                if ids.len() == 1 || !equal(ids[ids.len() - 2], last) {
                    ids = &ids[..ids.len() - 1];
                    return Some(last);
                }
                let start = ids.partition_point(|&r| !equal(r, last));
                run = ids[start..].iter().copied();
                ids = &ids[..start];
                run.next()
            })
            .filter(move |&r| lookup.exact || self.current.filters().all(|f| f.matches(index, r)))
            .map(move |row| Candidate { index, row })
        };
        if self.scope.len() == 1 {
            walk(0).all(send);
        } else {
            crate::merge::merge(
                |a, b| self.compare(a, b),
                (0..self.scope.len()).map(walk).collect(),
                send,
            );
        }
    }
}
