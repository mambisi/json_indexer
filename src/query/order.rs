//! Deterministic `ORDER BY`, sparse `NULLS LAST`, `OFFSET`/`LIMIT`, and $O(\log N)$
//! keyset pagination (`after(Cursor)` / `next_cursor()`) for static [`crate::Index`].
//!
//! Every ordered query uses a single consistent tie-breaker:
//! `(sort_key <ASC|DESC>, doc_id ASC)` with `NULLS LAST` (all present non-null
//! values first, then explicit `null`s in `doc_id ASC`, then missing fields in
//! `doc_id ASC`).

use std::ops::Range;

use crate::format::{FieldId, FieldTable};
use crate::num::NumberKey;
use crate::set_ops::DocBitset;

use super::types::{Cursor, CursorKind, Order, QueryValue};

/// Target field for `ORDER BY`.
#[derive(Debug, Clone)]
pub(crate) enum OrderTarget {
    Indexed(FieldId),
    Unindexed(Box<str>),
}

/// Target field and direction for `ORDER BY`.
#[derive(Debug, Clone)]
pub(crate) struct OrderSpec {
    pub(crate) target: OrderTarget,
    pub(crate) order: Order,
}

/// Pagination window applied after ordering/filtering.
#[derive(Debug, Clone)]
pub(crate) struct PageSpec {
    pub(crate) offset: usize,
    pub(crate) limit: Option<usize>,
    pub(crate) cursor: Option<Box<Cursor>>,
}

impl PageSpec {
    #[inline]
    pub(crate) const fn empty() -> Self {
        Self {
            offset: 0,
            limit: None,
            cursor: None,
        }
    }

    #[inline]
    pub(crate) fn max_take(&self) -> usize {
        self.limit.unwrap_or(usize::MAX)
    }
}

/// Emits matching documents in deterministic `(key <dir>, doc_id ASC)` order
/// over an indexed `FieldTable`, honoring `mask` (if `Some`), `page.cursor`,
/// `page.offset`, and `page.limit`. Calls `on_emit(doc_id, make_cursor)` for
/// each document that falls inside the output page.
#[inline]
pub(crate) fn scan_indexed_ordered<const WANT_CURSOR: bool>(
    table: FieldTable<'_>,
    order: Order,
    mask: Option<&mut DocBitset>,
    page: &PageSpec,
    mut on_emit: impl FnMut(u32, Option<Cursor>),
) {
    let limit = page.max_take();
    if limit == 0 {
        return;
    }

    // Ultra-fast zero-overhead path for unfiltered top-k without cursor/offset.
    if !WANT_CURSOR
        && mask.is_none()
        && page.cursor.is_none()
        && page.offset == 0
        && !table.is_multivalue()
    {
        let mut emitted = 0usize;
        let stop = match (table, order) {
            (FieldTable::Int(t), Order::Asc) => {
                let take = limit.min(t.len());
                for idx in 0..take {
                    on_emit(t.doc_id_at(idx).unwrap_or(0), None);
                }
                emitted = take;
                emitted >= limit
            }
            (FieldTable::Int(t), Order::Desc) => {
                for_each_int_desc_tie_asc_fast(t, 0..t.len(), |_, id| {
                    on_emit(id, None);
                    emitted += 1;
                    emitted < limit
                });
                emitted >= limit
            }
            (FieldTable::Float(t), Order::Asc) => {
                let take = limit.min(t.len());
                for idx in 0..take {
                    on_emit(t.doc_id_at(idx).unwrap_or(0), None);
                }
                emitted = take;
                emitted >= limit
            }
            (FieldTable::Float(t), Order::Desc) => {
                for_each_float_desc_tie_asc_fast(t, 0..t.len(), |_, id| {
                    on_emit(id, None);
                    emitted += 1;
                    emitted < limit
                });
                emitted >= limit
            }
            (FieldTable::String(t), Order::Asc) => {
                let take = limit.min(t.len());
                for idx in 0..take {
                    on_emit(t.doc_id_at(idx).unwrap_or(0), None);
                }
                emitted = take;
                emitted >= limit
            }
            (FieldTable::String(t), Order::Desc) => {
                for_each_string_desc_tie_asc_fast(t, 0..t.len(), |_, id| {
                    on_emit(id, None);
                    emitted += 1;
                    emitted < limit
                });
                emitted >= limit
            }
            (FieldTable::Bool(t), Order::Asc) => {
                let take = limit.min(t.len());
                for idx in 0..take {
                    on_emit(t.doc_id_at(idx).unwrap_or(0), None);
                }
                emitted = take;
                emitted >= limit
            }
            (FieldTable::Bool(t), Order::Desc) => {
                t.for_each_desc_tie_asc(0..t.len(), |_, id| {
                    on_emit(id, None);
                    emitted += 1;
                    emitted < limit
                });
                emitted >= limit
            }
        };
        if stop {
            return;
        }
        // Fall through to nulls / missing if table had fewer than `limit` present values.
        if table.has_nulls() {
            for id in table.iter_null_doc_ids() {
                on_emit(id, None);
                emitted += 1;
                if emitted >= limit {
                    return;
                }
            }
        }
        if !table.presence().is_all_present() {
            for id in table.iter_missing_doc_ids() {
                on_emit(id, None);
                emitted += 1;
                if emitted >= limit {
                    return;
                }
            }
        }
        return;
    }

    let mut mask = mask;
    let mut skipped = 0usize;
    let mut emitted = 0usize;

    // For multi-valued fields, track already-emitted doc_ids so each document
    // is emitted at most once at its canonical sort key (`min` for Asc, `max`
    // for Desc), even across keyset `after(cursor)` pages.
    let mut seen_mv = if table.is_multivalue() {
        let mut bs = DocBitset::new(table.presence().doc_count());
        if let Some(cur) = page.cursor.as_deref() {
            match cur.kind {
                CursorKind::Value => {
                    mark_mv_seen_before_cursor(table, order, cur, &mut bs);
                }
                CursorKind::EmptyArray | CursorKind::Null | CursorKind::Missing => {
                    for id in table.doc_ids().iter() {
                        bs.insert(id);
                    }
                }
            }
        }
        Some(bs)
    } else {
        None
    };

    let mut accept = |id: u32, cursor_opt: Option<Cursor>, seen_mv: &mut Option<DocBitset>| -> bool {
        if let Some(m) = mask.as_deref_mut()
            && !m.remove(id)
        {
            return true;
        }
        if let Some(seen) = seen_mv.as_mut() {
            if seen.contains(id) {
                return true;
            }
            seen.insert(id);
        }
        if skipped < page.offset {
            skipped += 1;
            return true;
        }
        on_emit(id, cursor_opt);
        emitted += 1;
        emitted < limit
    };

    let start_phase = page.cursor.as_ref().map(|c| c.kind);

    // Phase 1: present non-null values from the sorted column table.
    if matches!(start_phase, None | Some(CursorKind::Value)) {
        let mut accept_p1 = |id: u32, cur: Option<Cursor>| accept(id, cur, &mut seen_mv);
        let keep_going = visit_table_values::<WANT_CURSOR>(
            table,
            order,
            page.cursor.as_deref(),
            &mut accept_p1,
        );
        if !keep_going {
            return;
        }
    }

    // Phase 1.5: explicit empty JSON arrays `[]` on multi-valued columns (`doc_id ASC`),
    // ordered strictly after non-empty array values and before `null` and missing.
    if table.is_multivalue()
        && matches!(
            start_phase,
            None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray)
        )
    {
        // Ensure every doc that has at least one non-empty array element is marked
        // so empty-array emission never re-emits a non-empty array doc filtered out
        // of Phase 1.
        if let Some(seen) = seen_mv.as_mut() {
            for id in table.doc_ids().iter() {
                seen.insert(id);
            }
        }
        let min_id_after = match page.cursor.as_deref() {
            Some(c) if c.kind == CursorKind::EmptyArray => Some(c.doc_id),
            _ => None,
        };
        for id in table.iter_present_doc_ids() {
            if seen_mv.as_ref().is_some_and(|s| s.contains(id)) {
                continue;
            }
            if let Some(after) = min_id_after
                && (id as u64) <= after
            {
                continue;
            }
            let cur = if WANT_CURSOR {
                Some(Cursor::empty_array(id as u64))
            } else {
                None
            };
            if !accept(id, cur, &mut seen_mv) {
                return;
            }
        }
    }

    // Phase 2: explicit JSON `null` documents (`doc_id ASC`).
    if matches!(
        start_phase,
        None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray) | Some(CursorKind::Null)
    ) && table.has_nulls()
    {
        let min_id_after = match page.cursor.as_ref() {
            Some(c) if c.kind == CursorKind::Null => Some(c.doc_id),
            _ => None,
        };
        for id in table.iter_null_doc_ids() {
            if let Some(after) = min_id_after
                && (id as u64) <= after
            {
                continue;
            }
            let cur = if WANT_CURSOR {
                Some(Cursor::null(id as u64))
            } else {
                None
            };
            if !accept(id, cur, &mut seen_mv) {
                return;
            }
        }
    }

    // Phase 3: missing-field documents (`doc_id ASC`).
    if !table.presence().is_all_present() {
        let min_id_after = match page.cursor.as_ref() {
            Some(c) if c.kind == CursorKind::Missing => Some(c.doc_id),
            _ => None,
        };
        for id in table.iter_missing_doc_ids() {
            if let Some(after) = min_id_after
                && (id as u64) <= after
            {
                continue;
            }
            let cur = if WANT_CURSOR {
                Some(Cursor::missing(id as u64))
            } else {
                None
            };
            if !accept(id, cur, &mut seen_mv) {
                return;
            }
        }
    }
}

/// Visits sorted non-null entries of `table` in `(key <order>, doc_id ASC)` order,
/// using $O(\log N)$ keyset seeking when `cursor` is present.
/// Returns `false` if `accept` requested early stop (`limit` reached).
fn visit_table_values<const WANT_CURSOR: bool>(
    table: FieldTable<'_>,
    order: Order,
    cursor: Option<&Cursor>,
    accept: &mut impl FnMut(u32, Option<Cursor>) -> bool,
) -> bool {
    match table {
        FieldTable::Int(t) => visit_int_table::<WANT_CURSOR>(t, order, cursor, accept),
        FieldTable::Float(t) => visit_float_table::<WANT_CURSOR>(t, order, cursor, accept),
        FieldTable::String(t) => visit_string_table::<WANT_CURSOR>(t, order, cursor, accept),
        FieldTable::Bool(t) => visit_bool_table::<WANT_CURSOR>(t, order, cursor, accept),
    }
}

/// Descending `(key DESC, doc_id ASC)` scan over `IntTable` using an $O(1)$
/// 8-step L1-cache probe before falling back to $O(\log N)$ binary search for
/// wide duplicate runs.
#[inline]
fn for_each_int_desc_tie_asc_fast(
    t: crate::format::IntTable<'_>,
    range: Range<usize>,
    mut f: impl FnMut(usize, u32) -> bool,
) {
    let start = range.start.min(t.len());
    let mut end = range.end.min(t.len());
    while end > start {
        let Some(key) = t.key_at(end - 1) else {
            break;
        };
        let mut run_start = end - 1;
        let probe_floor = end.saturating_sub(9).max(start);
        while run_start > probe_floor && t.key_at(run_start - 1) == Some(key) {
            run_start -= 1;
        }
        if run_start > start && t.key_at(run_start - 1) == Some(key) {
            run_start = t.eq_range(key).start.max(start);
        }
        for idx in run_start..end {
            if !f(idx, t.doc_id_at(idx).unwrap_or(0)) {
                return;
            }
        }
        end = run_start;
    }
}

/// Descending `(key DESC, doc_id ASC)` scan over `FloatTable` (lossless for
/// both `Float64` and `MixedNumber`) with an $O(1)$ short-run probe before
/// binary-search fallback.
#[inline]
fn for_each_float_desc_tie_asc_fast(
    t: crate::format::FloatTable<'_>,
    range: Range<usize>,
    mut f: impl FnMut(usize, u32) -> bool,
) {
    let start = range.start.min(t.len());
    let mut end = range.end.min(t.len());
    while end > start {
        let Some(key) = t.key_number_at(end - 1) else {
            break;
        };
        let mut run_start = end - 1;
        let probe_floor = end.saturating_sub(9).max(start);
        while run_start > probe_floor
            && t.key_number_at(run_start - 1)
                .is_some_and(|k| k.cmp_total(&key) == std::cmp::Ordering::Equal)
        {
            run_start -= 1;
        }
        if run_start > start
            && t.key_number_at(run_start - 1)
                .is_some_and(|k| k.cmp_total(&key) == std::cmp::Ordering::Equal)
        {
            run_start = t.eq_number_range(key).start.max(start);
        }
        for idx in run_start..end {
            if !f(idx, t.doc_id_at(idx).unwrap_or(0)) {
                return;
            }
        }
        end = run_start;
    }
}

/// Descending `(key DESC, doc_id ASC)` scan over `StringTable` with an $O(1)$
/// short-run probe before falling back to `for_each_desc_tie_asc`.
#[inline]
fn for_each_string_desc_tie_asc_fast(
    t: crate::format::StringTable<'_>,
    range: Range<usize>,
    mut f: impl FnMut(usize, u32) -> bool,
) {
    let start = range.start.min(t.len());
    let mut end = range.end.min(t.len());
    while end > start {
        let Some(key) = t.str_at(end - 1) else {
            break;
        };
        let mut run_start = end - 1;
        let probe_floor = end.saturating_sub(9).max(start);
        while run_start > probe_floor && t.str_at(run_start - 1) == Some(key) {
            run_start -= 1;
        }
        if run_start > start && t.str_at(run_start - 1) == Some(key) {
            t.for_each_desc_tie_asc(start..end, f);
            return;
        }
        for idx in run_start..end {
            if !f(idx, t.doc_id_at(idx).unwrap_or(0)) {
                return;
            }
        }
        end = run_start;
    }
}

fn visit_int_table<const WANT_CURSOR: bool>(
    t: crate::format::IntTable<'_>,
    order: Order,
    cursor: Option<&Cursor>,
    accept: &mut impl FnMut(u32, Option<Cursor>) -> bool,
) -> bool {
    let n = t.len();
    if n == 0 {
        return true;
    }
    match order {
        Order::Asc => {
            let start = match cursor.and_then(|c| c.key.as_ref().map(|k| (k, c.doc_id))) {
                Some((QueryValue::Int(k), doc_id)) => {
                    t.keyset_start_asc(*k, u32::try_from(doc_id).unwrap_or(u32::MAX))
                }
                Some((QueryValue::Float(f), doc_id)) => {
                    let k = f.floor() as i64;
                    if f.fract() == 0.0 {
                        t.keyset_start_asc(k, u32::try_from(doc_id).unwrap_or(u32::MAX))
                    } else {
                        t.gt_range(k).start
                    }
                }
                _ => 0,
            };
            for idx in start..n {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.key_at(idx).map(|k| Cursor::value(k, id as u64))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            true
        }
        Order::Desc => {
            let (tail, smaller_end) =
                match cursor.and_then(|c| c.key.as_ref().map(|k| (k, c.doc_id))) {
                    Some((QueryValue::Int(k), doc_id)) => {
                        t.keyset_start_desc(*k, u32::try_from(doc_id).unwrap_or(u32::MAX))
                    }
                    Some((QueryValue::Float(f), doc_id)) => {
                        let k = f.ceil() as i64;
                        if f.fract() == 0.0 {
                            t.keyset_start_desc(k, u32::try_from(doc_id).unwrap_or(u32::MAX))
                        } else {
                            (0..0, t.lt_range(k).end)
                        }
                    }
                    _ => (0..0, n),
                };
            for idx in tail {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.key_at(idx).map(|k| Cursor::value(k, id as u64))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            let mut keep = true;
            for_each_int_desc_tie_asc_fast(t, 0..smaller_end, |idx, id| {
                let cur = if WANT_CURSOR {
                    t.key_at(idx).map(|k| Cursor::value(k, id as u64))
                } else {
                    None
                };
                keep = accept(id, cur);
                keep
            });
            keep
        }
    }
}

#[inline]
fn number_key_cursor(k: NumberKey, doc_id: u32) -> Cursor {
    match k {
        NumberKey::Int(i) => Cursor::value(i, doc_id as u64),
        NumberKey::Float(f) => Cursor::value(f, doc_id as u64),
    }
}

fn visit_float_table<const WANT_CURSOR: bool>(
    t: crate::format::FloatTable<'_>,
    order: Order,
    cursor: Option<&Cursor>,
    accept: &mut impl FnMut(u32, Option<Cursor>) -> bool,
) -> bool {
    let n = t.len();
    if n == 0 {
        return true;
    }
    let cursor_num = cursor.and_then(|c| {
        let num = match c.key.as_ref()? {
            QueryValue::Float(v) => NumberKey::Float(*v),
            QueryValue::Int(i) => NumberKey::Int(*i),
            _ => return None,
        };
        Some((num, u32::try_from(c.doc_id).unwrap_or(u32::MAX)))
    });
    match order {
        Order::Asc => {
            let start = match cursor_num {
                Some((k, doc_id)) => t.keyset_start_number_asc(k, doc_id),
                None => 0,
            };
            for idx in start..n {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.key_number_at(idx).map(|k| number_key_cursor(k, id))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            true
        }
        Order::Desc => {
            let (tail, smaller_end) = match cursor_num {
                Some((k, doc_id)) => t.keyset_start_number_desc(k, doc_id),
                None => (0..0, n),
            };
            for idx in tail {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.key_number_at(idx).map(|k| number_key_cursor(k, id))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            let mut keep = true;
            for_each_float_desc_tie_asc_fast(t, 0..smaller_end, |idx, id| {
                let cur = if WANT_CURSOR {
                    t.key_number_at(idx).map(|k| number_key_cursor(k, id))
                } else {
                    None
                };
                keep = accept(id, cur);
                keep
            });
            keep
        }
    }
}

fn visit_string_table<const WANT_CURSOR: bool>(
    t: crate::format::StringTable<'_>,
    order: Order,
    cursor: Option<&Cursor>,
    accept: &mut impl FnMut(u32, Option<Cursor>) -> bool,
) -> bool {
    let n = t.len();
    if n == 0 {
        return true;
    }
    let cursor_s = cursor.and_then(|c| {
        if let Some(QueryValue::Str(s)) = c.key.as_ref() {
            Some((s.as_ref(), u32::try_from(c.doc_id).unwrap_or(u32::MAX)))
        } else {
            None
        }
    });
    match order {
        Order::Asc => {
            let start = match cursor_s {
                Some((k, doc_id)) => t.keyset_start_asc(k, doc_id),
                None => 0,
            };
            for idx in start..n {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.str_at(idx).map(|s| Cursor::value(s.to_owned(), id as u64))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            true
        }
        Order::Desc => {
            let (tail, smaller_end) = match cursor_s {
                Some((k, doc_id)) => t.keyset_start_desc(k, doc_id),
                None => (0..0, n),
            };
            for idx in tail {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.str_at(idx).map(|s| Cursor::value(s.to_owned(), id as u64))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            let mut keep = true;
            for_each_string_desc_tie_asc_fast(t, 0..smaller_end, |idx, id| {
                let cur = if WANT_CURSOR {
                    t.str_at(idx).map(|s| Cursor::value(s.to_owned(), id as u64))
                } else {
                    None
                };
                keep = accept(id, cur);
                keep
            });
            keep
        }
    }
}

fn visit_bool_table<const WANT_CURSOR: bool>(
    t: crate::format::BoolTable<'_>,
    order: Order,
    cursor: Option<&Cursor>,
    accept: &mut impl FnMut(u32, Option<Cursor>) -> bool,
) -> bool {
    let n = t.len();
    if n == 0 {
        return true;
    }
    let cursor_b = cursor.and_then(|c| {
        if let Some(QueryValue::Bool(b)) = c.key.as_ref() {
            Some((*b, u32::try_from(c.doc_id).unwrap_or(u32::MAX)))
        } else {
            None
        }
    });
    match order {
        Order::Asc => {
            let start = match cursor_b {
                Some((k, doc_id)) => t.keyset_start_asc(k, doc_id),
                None => 0,
            };
            for idx in start..n {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.key_at(idx).map(|k| Cursor::value(k, id as u64))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            true
        }
        Order::Desc => {
            let (tail, smaller_end) = match cursor_b {
                Some((k, doc_id)) => t.keyset_start_desc(k, doc_id),
                None => (0..0, n),
            };
            for idx in tail {
                let id = t.doc_id_at(idx).unwrap_or(0);
                let cur = if WANT_CURSOR {
                    t.key_at(idx).map(|k| Cursor::value(k, id as u64))
                } else {
                    None
                };
                if !accept(id, cur) {
                    return false;
                }
            }
            let mut keep = true;
            t.for_each_desc_tie_asc(0..smaller_end, |idx, id| {
                let cur = if WANT_CURSOR {
                    t.key_at(idx).map(|k| Cursor::value(k, id as u64))
                } else {
                    None
                };
                keep = accept(id, cur);
                keep
            });
            keep
        }
    }
}

/// Fast path for a single `MatchSet::Slice` already ordered by `target_id` with
/// no cursor (applies `offset` and `limit`, preserving `(key DESC, doc_id ASC)`
/// tie-breaking).
#[inline]
pub(crate) fn scan_ordered_slice_range<const WANT_CURSOR: bool>(
    table: FieldTable<'_>,
    range: Range<usize>,
    order: Order,
    offset: usize,
    limit: usize,
    mut on_emit: impl FnMut(u32, Option<Cursor>),
) {
    if limit == 0 || range.is_empty() {
        return;
    }
    match order {
        Order::Asc => {
            let start = range.start.saturating_add(offset).min(range.end);
            let end = start.saturating_add(limit).min(range.end);
            for idx in start..end {
                let id = table_doc_id_at(table, idx);
                let cur = if WANT_CURSOR {
                    table_cursor_at(table, idx, id)
                } else {
                    None
                };
                on_emit(id, cur);
            }
        }
        Order::Desc => {
            let mut skipped = 0usize;
            let mut emitted = 0usize;
            let mut visit = |idx: usize, id: u32| -> bool {
                if skipped < offset {
                    skipped += 1;
                    return true;
                }
                let cur = if WANT_CURSOR {
                    table_cursor_at(table, idx, id)
                } else {
                    None
                };
                on_emit(id, cur);
                emitted += 1;
                emitted < limit
            };
            match table {
                FieldTable::Int(t) => for_each_int_desc_tie_asc_fast(t, range, &mut visit),
                FieldTable::Float(t) => for_each_float_desc_tie_asc_fast(t, range, &mut visit),
                FieldTable::String(t) => for_each_string_desc_tie_asc_fast(t, range, &mut visit),
                FieldTable::Bool(t) => t.for_each_desc_tie_asc(range, &mut visit),
            }
        }
    }
}

#[inline]
fn table_doc_id_at(table: FieldTable<'_>, idx: usize) -> u32 {
    match table {
        FieldTable::Int(t) => t.doc_id_at(idx).unwrap_or(0),
        FieldTable::Float(t) => t.doc_id_at(idx).unwrap_or(0),
        FieldTable::String(t) => t.doc_id_at(idx).unwrap_or(0),
        FieldTable::Bool(t) => t.doc_id_at(idx).unwrap_or(0),
    }
}

#[inline]
fn table_cursor_at(table: FieldTable<'_>, idx: usize, id: u32) -> Option<Cursor> {
    match table {
        FieldTable::Int(t) => t.key_at(idx).map(|k| Cursor::value(k, id as u64)),
        FieldTable::Float(t) => t.key_number_at(idx).map(|k| number_key_cursor(k, id)),
        FieldTable::String(t) => t.str_at(idx).map(|s| Cursor::value(s.to_owned(), id as u64)),
        FieldTable::Bool(t) => t.key_at(idx).map(|k| Cursor::value(k, id as u64)),
    }
}

/// Marks every `doc_id` whose canonical multi-valued sort entry lies at or
/// before `cursor` under `(key <order>, doc_id ASC)` so subsequent pages never
/// re-emit a document at one of its non-canonical array elements.
fn mark_mv_seen_before_cursor(
    table: FieldTable<'_>,
    order: Order,
    cursor: &Cursor,
    seen: &mut DocBitset,
) {
    let n = table.len();
    if n == 0 {
        return;
    }
    let mark_range = |ids: crate::format::DocIds<'_>, r: Range<usize>, bs: &mut DocBitset| {
        for id in ids.slice(r).iter() {
            bs.insert(id);
        }
    };
    let mark_desc_prefix = |ids: crate::format::DocIds<'_>,
                            tail: Range<usize>,
                            smaller_end: usize,
                            bs: &mut DocBitset| {
        if tail.is_empty() {
            mark_range(ids, smaller_end..n, bs);
        } else {
            mark_range(ids, smaller_end..tail.start, bs);
            mark_range(ids, tail.end..n, bs);
        }
    };

    match (table, order) {
        (FieldTable::Int(t), Order::Asc) => {
            let start = match cursor.key.as_ref() {
                Some(QueryValue::Int(k)) => {
                    t.keyset_start_asc(*k, u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                }
                Some(QueryValue::Float(f)) => {
                    let k = f.floor() as i64;
                    if f.fract() == 0.0 {
                        t.keyset_start_asc(k, u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                    } else {
                        t.gt_range(k).start
                    }
                }
                _ => 0,
            };
            mark_range(t.doc_ids(), 0..start, seen);
        }
        (FieldTable::Int(t), Order::Desc) => {
            let (tail, smaller_end) = match cursor.key.as_ref() {
                Some(QueryValue::Int(k)) => {
                    t.keyset_start_desc(*k, u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                }
                Some(QueryValue::Float(f)) => {
                    let k = f.ceil() as i64;
                    if f.fract() == 0.0 {
                        t.keyset_start_desc(k, u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                    } else {
                        (0..0, t.lt_range(k).end)
                    }
                }
                _ => (0..0, n),
            };
            mark_desc_prefix(t.doc_ids(), tail, smaller_end, seen);
        }
        (FieldTable::Float(t), Order::Asc) => {
            let start = match cursor.key.as_ref() {
                Some(QueryValue::Float(f)) => t.keyset_start_number_asc(
                    NumberKey::Float(*f),
                    u32::try_from(cursor.doc_id).unwrap_or(u32::MAX),
                ),
                Some(QueryValue::Int(i)) => t.keyset_start_number_asc(
                    NumberKey::Int(*i),
                    u32::try_from(cursor.doc_id).unwrap_or(u32::MAX),
                ),
                _ => 0,
            };
            mark_range(t.doc_ids(), 0..start, seen);
        }
        (FieldTable::Float(t), Order::Desc) => {
            let (tail, smaller_end) = match cursor.key.as_ref() {
                Some(QueryValue::Float(f)) => t.keyset_start_number_desc(
                    NumberKey::Float(*f),
                    u32::try_from(cursor.doc_id).unwrap_or(u32::MAX),
                ),
                Some(QueryValue::Int(i)) => t.keyset_start_number_desc(
                    NumberKey::Int(*i),
                    u32::try_from(cursor.doc_id).unwrap_or(u32::MAX),
                ),
                _ => (0..0, n),
            };
            mark_desc_prefix(t.doc_ids(), tail, smaller_end, seen);
        }
        (FieldTable::String(t), Order::Asc) => {
            let start = match cursor.key.as_ref() {
                Some(QueryValue::Str(s)) => {
                    t.keyset_start_asc(s.as_ref(), u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                }
                _ => 0,
            };
            mark_range(t.doc_ids(), 0..start, seen);
        }
        (FieldTable::String(t), Order::Desc) => {
            let (tail, smaller_end) = match cursor.key.as_ref() {
                Some(QueryValue::Str(s)) => {
                    t.keyset_start_desc(s.as_ref(), u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                }
                _ => (0..0, n),
            };
            mark_desc_prefix(t.doc_ids(), tail, smaller_end, seen);
        }
        (FieldTable::Bool(t), Order::Asc) => {
            let start = match cursor.key.as_ref() {
                Some(QueryValue::Bool(b)) => {
                    t.keyset_start_asc(*b, u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                }
                _ => 0,
            };
            mark_range(t.doc_ids(), 0..start, seen);
        }
        (FieldTable::Bool(t), Order::Desc) => {
            let (tail, smaller_end) = match cursor.key.as_ref() {
                Some(QueryValue::Bool(b)) => {
                    t.keyset_start_desc(*b, u32::try_from(cursor.doc_id).unwrap_or(u32::MAX))
                }
                _ => (0..0, n),
            };
            mark_desc_prefix(t.doc_ids(), tail, smaller_end, seen);
        }
    }
}
