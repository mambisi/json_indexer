//! Composite multi-column index optimizer for static [`crate::Index`] queries:
//! automatic prefix reuse (`eq(c0)`), single-range pushdown
//! (`eq(c0) AND c1 <op> v`), and `ORDER BY c1` pushdown without sorting or
//! posting-list intersection.

use std::ops::Range;

use crate::format::{
    CompositeOwnedVal, CompositeRangeOp, CompositeTable, CompositeVal, SstableView,
};

use super::order::PageSpec;
use super::types::{Cursor, Op, Order, PlanStrategy, QueryValue};

/// Active composite-index execution state tracked lazily inside [`super::Query`]
/// (`Option<Box<CompositeState>>` = 8 bytes when unused, zero overhead on
/// single-field indexes).
#[derive(Debug, Clone)]
pub(crate) enum CompositeState {
    /// Matched an exact prefix `(c0 = v0, ..., c_{k-1} = v_{k-1})` of `comp_idx`.
    PrefixEq {
        comp_idx: usize,
        prefix_fields: Vec<String>,
        prefix: Vec<CompositeOwnedVal>,
    },
    /// Matched `prefix = values AND c_k <op> v` via one contiguous range in
    /// `comp_idx`, already sorted by `(c_k ASC, doc_id ASC)`.
    EqRange {
        comp_idx: usize,
        range: Range<usize>,
        order_col: usize,
    },
}

/// Converts a borrowed [`QueryValue`] to an owned [`CompositeOwnedVal`].
#[inline]
pub(crate) fn query_value_to_composite(v: &QueryValue<'_>) -> CompositeOwnedVal {
    match v {
        QueryValue::Int(i) => CompositeOwnedVal::Int(*i),
        QueryValue::Float(f) => CompositeOwnedVal::Float(*f),
        QueryValue::Bool(b) => CompositeOwnedVal::Bool(*b),
        QueryValue::Str(s) => CompositeOwnedVal::Str(s.as_ref().to_owned()),
    }
}

/// Maps a scalar [`Op`] to a [`CompositeRangeOp`] if pushable into a composite range.
#[inline]
fn op_to_composite_range(op: Op) -> Option<CompositeRangeOp> {
    match op {
        Op::Eq => Some(CompositeRangeOp::Eq),
        Op::Lt => Some(CompositeRangeOp::Lt),
        Op::Lte => Some(CompositeRangeOp::Lte),
        Op::Gt => Some(CompositeRangeOp::Gt),
        Op::Gte => Some(CompositeRangeOp::Gte),
        _ => None,
    }
}

/// Attempts to match a leading `eq(field, value)` against any composite index
/// whose first column is `field`.
///
/// Returns `(comp_idx, range, state)` when a matching composite index exists.
#[inline]
pub(crate) fn match_composite_leading_eq(
    view: &SstableView<'_>,
    field: &str,
    value: &QueryValue<'_>,
) -> Option<(usize, Range<usize>, CompositeState)> {
    let count = view.composite_count();
    if count == 0 {
        return None;
    }
    let cv = query_value_to_composite(value);
    for comp_idx in 0..count {
        let comp = view.composite_table_by_idx(comp_idx)?;
        if comp.field_name(0) == Some(field) {
            let vals = [cv.as_ref()];
            let range = comp.prefix_eq_range(&vals);
            let state = CompositeState::PrefixEq {
                comp_idx,
                prefix_fields: vec![field.to_owned()],
                prefix: vec![cv],
            };
            return Some((comp_idx, range, state));
        }
    }
    None
}

/// Finds a composite index whose leading columns match `prefix_fields` followed
/// by `next_field`.
fn find_composite_matching<'a>(
    view: &SstableView<'a>,
    preferred_idx: usize,
    prefix_fields: &[String],
    next_field: &str,
) -> Option<(usize, CompositeTable<'a>)> {
    let next_col = prefix_fields.len();
    let matches_cols = |comp: &CompositeTable<'_>| -> bool {
        if comp.num_cols() <= next_col {
            return false;
        }
        for (i, pf) in prefix_fields.iter().enumerate() {
            if comp.field_name(i) != Some(pf.as_str()) {
                return false;
            }
        }
        comp.field_name(next_col) == Some(next_field)
    };

    if let Some(comp) = view.composite_table_by_idx(preferred_idx)
        && matches_cols(&comp)
    {
        return Some((preferred_idx, comp));
    }
    for idx in 0..view.composite_count() {
        if idx == preferred_idx {
            continue;
        }
        if let Some(comp) = view.composite_table_by_idx(idx)
            && matches_cols(&comp)
        {
            return Some((idx, comp));
        }
    }
    None
}

/// Attempts to push an `.and(field, op, value)` predicate directly into an
/// active composite `PrefixEq` scan (avoiding all posting-list intersection).
pub(crate) fn try_pushdown_composite_and(
    view: &SstableView<'_>,
    state: &CompositeState,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
) -> Option<(usize, Range<usize>, CompositeState, PlanStrategy)> {
    let CompositeState::PrefixEq {
        comp_idx,
        prefix_fields,
        prefix,
    } = state
    else {
        return None;
    };
    let range_op = op_to_composite_range(op)?;
    let (matched_idx, comp) = find_composite_matching(view, *comp_idx, prefix_fields, field)?;
    let cv = query_value_to_composite(value);

    if op == Op::Eq && prefix.len() + 1 < comp.num_cols() {
        let mut new_prefix = prefix.clone();
        new_prefix.push(cv);
        let mut new_fields = prefix_fields.clone();
        new_fields.push(field.to_owned());
        let val_refs: Vec<CompositeVal<'_>> = new_prefix.iter().map(|v| v.as_ref()).collect();
        let range = comp.prefix_eq_range(&val_refs);
        return Some((
            matched_idx,
            range,
            CompositeState::PrefixEq {
                comp_idx: matched_idx,
                prefix_fields: new_fields,
                prefix: new_prefix,
            },
            PlanStrategy::CompositePrefixScan,
        ));
    }

    let val_refs: Vec<CompositeVal<'_>> = prefix.iter().map(|v| v.as_ref()).collect();
    let range = comp.prefix_eq_and_range(&val_refs, range_op, cv.as_ref(), None);
    let order_col = prefix.len();
    Some((
        matched_idx,
        range.clone(),
        CompositeState::EqRange {
            comp_idx: matched_idx,
            range,
            order_col,
        },
        PlanStrategy::CompositeEqRangeScan,
    ))
}

/// Attempts to push an `.and_between(field, low, high)` predicate directly into
/// an active composite `PrefixEq` scan.
pub(crate) fn try_pushdown_composite_between(
    view: &SstableView<'_>,
    state: &CompositeState,
    field: &str,
    low: &QueryValue<'_>,
    high: &QueryValue<'_>,
) -> Option<(usize, Range<usize>, CompositeState, PlanStrategy)> {
    let CompositeState::PrefixEq {
        comp_idx,
        prefix_fields,
        prefix,
    } = state
    else {
        return None;
    };
    let (matched_idx, comp) = find_composite_matching(view, *comp_idx, prefix_fields, field)?;
    let lo_v = query_value_to_composite(low);
    let hi_v = query_value_to_composite(high);
    let val_refs: Vec<CompositeVal<'_>> = prefix.iter().map(|v| v.as_ref()).collect();
    let range = comp.prefix_eq_and_range(
        &val_refs,
        CompositeRangeOp::Between,
        lo_v.as_ref(),
        Some(hi_v.as_ref()),
    );
    let order_col = prefix.len();
    Some((
        matched_idx,
        range.clone(),
        CompositeState::EqRange {
            comp_idx: matched_idx,
            range,
            order_col,
        },
        PlanStrategy::CompositeEqRangeScan,
    ))
}

/// Returns `Some((comp_idx, range, order_col))` when `order_field` matches the
/// trailing sorted range column of an active [`CompositeState::EqRange`].
#[inline]
pub(crate) fn composite_order_pushdown_match(
    view: &SstableView<'_>,
    state: Option<&CompositeState>,
    order_field: &str,
) -> Option<(usize, Range<usize>, usize)> {
    let Some(CompositeState::EqRange {
        comp_idx,
        range,
        order_col,
    }) = state
    else {
        return None;
    };
    let comp = view.composite_table_by_idx(*comp_idx)?;
    if comp.field_name(*order_col) == Some(order_field) {
        Some((*comp_idx, range.clone(), *order_col))
    } else {
        None
    }
}

/// Converts a composite table cell value to a [`Cursor`].
#[inline]
fn composite_cursor_at(
    comp: &CompositeTable<'_>,
    row: usize,
    col: usize,
    doc_id: u32,
) -> Option<Cursor> {
    let val = comp.val_at(row, col)?;
    let qv = match val {
        CompositeVal::Int(i) => QueryValue::Int(i),
        CompositeVal::Float(f) => QueryValue::Float(f),
        CompositeVal::Bool(b) => QueryValue::Bool(b),
        CompositeVal::Str(s) => QueryValue::Str(std::borrow::Cow::Owned(s.to_owned())),
    };
    Some(Cursor::value(qv, doc_id as u64))
}

/// Streams a pushed-down composite range directly in `(col <order>, doc_id ASC)`
/// order without sorting or allocating a bitset.
#[inline]
pub(crate) fn scan_composite_range_ordered<const WANT_CURSOR: bool>(
    comp: CompositeTable<'_>,
    range: Range<usize>,
    order_col: usize,
    order: Order,
    page: &PageSpec,
    mut on_emit: impl FnMut(u32, Option<Cursor>),
) {
    let limit = page.max_take();
    if limit == 0 || range.is_empty() {
        return;
    }
    match order {
        Order::Asc => {
            let start = range.start.saturating_add(page.offset).min(range.end);
            let end = start.saturating_add(limit).min(range.end);
            for row in start..end {
                let id = comp.doc_id_at(row).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    composite_cursor_at(&comp, row, order_col, id)
                } else {
                    None
                };
                on_emit(id, cur);
            }
        }
        Order::Desc => {
            let mut skipped = 0usize;
            let mut emitted = 0usize;
            comp.for_each_desc_tie_asc(range, |row, id| {
                if skipped < page.offset {
                    skipped += 1;
                    return true;
                }
                let cur = if WANT_CURSOR {
                    composite_cursor_at(&comp, row, order_col, id)
                } else {
                    None
                };
                on_emit(id, cur);
                emitted += 1;
                emitted < limit
            });
        }
    }
}
