//! Deterministic multi-segment `ORDER BY` (`(key <dir>, doc_id ASC)` with
//! `NULLS LAST`: `Value < Null < Missing`), `OFFSET`/`LIMIT`, and $O(\log N)$
//! keyset pagination (`after(Cursor)` / `next_cursor()`) across all LSM tiers.

use std::cmp::Ordering;

use crate::ds::{FlatMap, FlatSet, MinHeap};
use crate::format::{BoolTable, FieldTable, FloatTable, IntTable, StringTable};
use crate::memtable::FieldKey;
use crate::query::{AggValue, Cursor, CursorKind, Order};

use super::order_nulls::{collect_phase_docs, sort_unindexed_multi_segment};

use super::mvcc::{ACTIVE_SHARDS, MemSegment, SstSegment, Version, is_doc_visible_at};

/// Ordering target (`field`, direction).
#[derive(Debug, Clone)]
pub(super) struct OrderSpec {
    pub(super) field: String,
    pub(super) order: Order,
}

/// Pagination window (`offset`, `limit`, optional keyset `cursor`).
#[derive(Debug, Clone)]
pub(super) struct PageSpec {
    pub(super) offset: usize,
    pub(super) limit: Option<usize>,
    pub(super) cursor: Option<Cursor>,
}

impl PageSpec {
    #[inline]
    pub(super) const fn empty() -> Self {
        Self {
            offset: 0,
            limit: None,
            cursor: None,
        }
    }

    #[inline]
    pub(super) fn max_take(&self) -> usize {
        self.limit.unwrap_or(usize::MAX)
    }
}

/// Returns `true` if `field` is indexed in at least one segment of `ver`.
pub(super) fn is_field_indexed_in_version(ver: &Version, field: &str) -> bool {
    if ver.active.stripes[0].table.field_index(field).is_some() {
        return true;
    }
    ver.sstables
        .iter()
        .any(|s| s.index.field_id(field).is_some())
}

/// Streams matching documents across all SSTable segments, frozen MemTables,
/// and active stripes in deterministic `(key <dir>, doc_id ASC)` order with
/// `NULLS LAST` (`Value < Null < Missing`), honoring `candidates` (if `Some`),
/// `page.cursor`, `page.offset`, and `page.limit`.
pub(super) fn for_each_ordered_multi_segment(
    ver: &Version,
    snap_seq: u64,
    spec: &OrderSpec,
    candidates: Option<&[u64]>,
    page: &PageSpec,
    mut on_emit: impl FnMut(u64, Option<Cursor>),
) {
    let max_out = page.max_take();
    if max_out == 0 {
        return;
    }
    if let Some(cands) = candidates
        && cands.is_empty()
    {
        return;
    }

    if !is_field_indexed_in_version(ver, &spec.field) {
        sort_unindexed_multi_segment(ver, snap_seq, spec, candidates, page, on_emit);
        return;
    }

    // Build O(1) candidate lookup set when filtering by a subset of docs.
    let cand_set: Option<FlatSet<u64>> = candidates.map(|c| {
        let mut s = FlatSet::with_capacity(c.len());
        for &id in c {
            s.insert(id);
        }
        s
    });

    // Detect whether any segment marks this field as multi-valued.
    // Multi-valued array fields use ONE canonical sort key per doc (`min` for
    // `Asc`, `max` for `Desc`) plus explicit empty-array `[]` placement before
    // `Null` and `Missing`, ensuring `limit(1)` + `after(next_cursor())` matches
    // full `ORDER BY` identically with zero duplicates or gaps.
    let any_mv = ver
        .sstables
        .iter()
        .any(|s| s.index.field_is_multivalue(&spec.field))
        || ver
            .frozen
            .iter()
            .any(|m| m.table.field_is_multivalue(&spec.field))
        || ver
            .active
            .stripes
            .iter()
            .any(|m| m.table.field_is_multivalue(&spec.field));
    if any_mv {
        order_multivalue_multi_segment(
            ver,
            snap_seq,
            spec,
            cand_set.as_ref(),
            page,
            on_emit,
        );
        return;
    }

    let mut skipped = 0usize;
    let mut emitted = 0usize;
    let mut accept = |gid: u64, cur: Cursor| -> bool {
        if skipped < page.offset {
            skipped += 1;
            return true;
        }
        on_emit(gid, Some(cur));
        emitted += 1;
        emitted < max_out
    };

    let start_phase = page.cursor.as_ref().map(|c| c.kind);
    let cursor_key: Option<(AggValue, u64)> = page.cursor.as_ref().and_then(|c| {
        if c.kind == CursorKind::Value {
            c.key
                .as_ref()
                .map(|kv| (AggValue::from_query_value(kv.as_borrowed()), c.doc_id))
        } else {
            None
        }
    });

    // Phase 1: present non-null values via k-way merge across all segments.
    if matches!(start_phase, None | Some(CursorKind::Value)) {
        let keep_going = merge_value_phase(
            ver,
            snap_seq,
            &spec.field,
            spec.order,
            cursor_key.as_ref(),
            cand_set.as_ref(),
            &mut accept,
        );
        if !keep_going {
            return;
        }
    }

    // Phase 2: explicit JSON `null` docs across all segments (`doc_id ASC`).
    if matches!(
        start_phase,
        None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray) | Some(CursorKind::Null)
    ) {
        let after_gid = match page.cursor.as_ref() {
            Some(c) if c.kind == CursorKind::Null => Some(c.doc_id),
            _ => None,
        };
        let nulls = collect_phase_docs(
            ver,
            snap_seq,
            &spec.field,
            true,
            cand_set.as_ref(),
            after_gid,
        );
        for gid in nulls {
            if !accept(gid, Cursor::null(gid)) {
                return;
            }
        }
    }

    // Phase 3: missing-field docs across all segments (`doc_id ASC`).
    let after_gid = match page.cursor.as_ref() {
        Some(c) if c.kind == CursorKind::Missing => Some(c.doc_id),
        _ => None,
    };
    let missing = collect_phase_docs(
        ver,
        snap_seq,
        &spec.field,
        false,
        cand_set.as_ref(),
        after_gid,
    );
    for gid in missing {
        if !accept(gid, Cursor::missing(gid)) {
            return;
        }
    }
}

/// Deterministic canonical-key `ORDER BY` + keyset pagination for multi-valued
/// array fields: each doc has ONE canonical key (`min` for `Asc`, `max` for
/// `Desc`), empty arrays `[]` sort after non-empty values and BEFORE `Null`
/// and `Missing` (`Cursor { key: None, kind: CursorKind::Value, doc_id }`), and
/// ties break deterministically by `doc_id ASC`.
fn order_multivalue_multi_segment(
    ver: &Version,
    snap_seq: u64,
    spec: &OrderSpec,
    cand_set: Option<&FlatSet<u64>>,
    page: &PageSpec,
    mut on_emit: impl FnMut(u64, Option<Cursor>),
) {
    let max_out = page.max_take();
    if max_out == 0 {
        return;
    }

    let mut best_key: FlatMap<u64, AggValue> = FlatMap::new();
    let mut present_docs: Vec<u64> = Vec::new();
    let is_desc = spec.order == Order::Desc;

    let mut record = |gid: u64, key: AggValue| {
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            return;
        }
        if !is_doc_visible_at(ver, gid, snap_seq) {
            return;
        }
        if let Some(existing) = best_key.get_mut(&gid) {
            let better = if is_desc {
                key > *existing
            } else {
                key < *existing
            };
            if better {
                *existing = key;
            }
        } else {
            best_key.insert(gid, key);
        }
    };

    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(table) = view.field_table(&spec.field) {
            for idx in 0..table.len() {
                if let Some(lid) = sst_doc_id_at(table, idx)
                    && let Some(gid) = seg.local_to_global(lid)
                    && let Some(k) = sst_key_at(table, idx)
                {
                    record(gid, k);
                }
            }
            for lid in table.iter_present_doc_ids() {
                if let Some(gid) = seg.local_to_global(lid)
                    && cand_set.is_none_or(|cs| cs.contains(&gid))
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    present_docs.push(gid);
                }
            }
        }
    }

    let mut visit_mem = |seg: &MemSegment| {
        for (fk, lid) in seg.table.iter_field_entries(&spec.field) {
            if let Some(gid) = seg.local_to_global(lid) {
                record(gid, field_key_to_agg(fk));
            }
        }
        seg.table.for_each_present(&spec.field, |lid| {
            if let Some(gid) = seg.local_to_global(lid)
                && cand_set.is_none_or(|cs| cs.contains(&gid))
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                present_docs.push(gid);
            }
        });
    };
    for seg in &ver.frozen {
        visit_mem(seg);
    }
    ver.active.for_each_non_empty(|_, seg| visit_mem(seg));

    let mut empty_arrays: Vec<u64> = Vec::new();
    for gid in present_docs {
        if !best_key.contains_key(&gid) {
            empty_arrays.push(gid);
        }
    }
    empty_arrays.sort_unstable();
    empty_arrays.dedup();

    let mut valued: Vec<(AggValue, u64)> = best_key.into_iter().map(|(g, k)| (k, g)).collect();
    valued.sort_unstable_by(|a, b| {
        let ord = if is_desc {
            b.0.cmp(&a.0)
        } else {
            a.0.cmp(&b.0)
        };
        ord.then_with(|| a.1.cmp(&b.1))
    });

    let mut skipped = 0usize;
    let mut emitted = 0usize;
    let mut accept = |gid: u64, cur: Cursor| -> bool {
        if skipped < page.offset {
            skipped += 1;
            return true;
        }
        on_emit(gid, Some(cur));
        emitted += 1;
        emitted < max_out
    };

    // Cursor phases: Value < EmptyArray < Null < Missing.
    let start_phase = page.cursor.as_ref().map(|c| c.kind);

    if matches!(start_phase, None | Some(CursorKind::Value)) {
        let ck = page.cursor.as_ref().and_then(|c| {
            c.key
                .as_ref()
                .map(|kv| (AggValue::from_query_value(kv.as_borrowed()), c.doc_id))
        });
        for (k, gid) in valued {
            if !passes_value_cursor(&k, gid, spec.order, ck.as_ref()) {
                continue;
            }
            if !accept(gid, Cursor::value(k.into_query_value(), gid)) {
                return;
            }
        }
    }

    if matches!(
        start_phase,
        None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray)
    ) {
        let after_gid = match page.cursor.as_ref() {
            Some(c) if c.kind == CursorKind::EmptyArray => Some(c.doc_id),
            _ => None,
        };
        for gid in empty_arrays {
            if after_gid.is_some_and(|a| gid <= a) {
                continue;
            }
            if !accept(gid, Cursor::empty_array(gid)) {
                return;
            }
        }
    }

    if matches!(
        start_phase,
        None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray) | Some(CursorKind::Null)
    ) {
        let after_gid = match page.cursor.as_ref() {
            Some(c) if c.kind == CursorKind::Null => Some(c.doc_id),
            _ => None,
        };
        for gid in collect_phase_docs(ver, snap_seq, &spec.field, true, cand_set, after_gid) {
            if !accept(gid, Cursor::null(gid)) {
                return;
            }
        }
    }

    let after_gid = match page.cursor.as_ref() {
        Some(c) if c.kind == CursorKind::Missing => Some(c.doc_id),
        _ => None,
    };
    for gid in collect_phase_docs(ver, snap_seq, &spec.field, false, cand_set, after_gid) {
        if !accept(gid, Cursor::missing(gid)) {
            return;
        }
    }
}

// ============================================================================
// Phase 1: Flat-Heap K-Way Merge (Value Phase)
// ============================================================================

#[derive(Debug, Clone)]
struct MergeCursorEntry {
    key: AggValue,
    gid: u64,
    cursor_idx: usize,
    desc: bool,
}

impl PartialEq for MergeCursorEntry {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key && self.gid == other.gid && self.cursor_idx == other.cursor_idx
    }
}

impl Eq for MergeCursorEntry {}

impl Ord for MergeCursorEntry {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        let key_ord = if self.desc {
            other.key.cmp(&self.key)
        } else {
            self.key.cmp(&other.key)
        };
        key_ord
            .then_with(|| self.gid.cmp(&other.gid))
            .then_with(|| self.cursor_idx.cmp(&other.cursor_idx))
    }
}

impl PartialOrd for MergeCursorEntry {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

enum SegmentCursor<'a> {
    SstAsc {
        seg: &'a SstSegment,
        table: FieldTable<'a>,
        pos: usize,
        end: usize,
    },
    SstDesc {
        seg: &'a SstSegment,
        table: FieldTable<'a>,
        /// Next equal-key run slice to yield in ascending `doc_id` order.
        run_cur: usize,
        run_end: usize,
        /// Exclusive upper bound of remaining smaller keys (`0..rem_end`).
        rem_end: usize,
    },
    VecCursor {
        items: Vec<(AggValue, u64)>,
        pos: usize,
    },
}

impl<'a> SegmentCursor<'a> {
    fn next_visible(
        &mut self,
        ver: &Version,
        snap_seq: u64,
        cand_set: Option<&FlatSet<u64>>,
    ) -> Option<(AggValue, u64)> {
        match self {
            Self::SstAsc {
                seg,
                table,
                pos,
                end,
            } => {
                while *pos < *end {
                    let idx = *pos;
                    *pos += 1;
                    let Some(lid) = sst_doc_id_at(*table, idx) else {
                        continue;
                    };
                    let Some(gid) = seg.local_to_global(lid) else {
                        continue;
                    };
                    if let Some(cs) = cand_set
                        && !cs.contains(&gid)
                    {
                        continue;
                    }
                    if !is_doc_visible_at(ver, gid, snap_seq) {
                        continue;
                    }
                    if let Some(k) = sst_key_at(*table, idx) {
                        return Some((k, gid));
                    }
                }
                None
            }
            Self::SstDesc {
                seg,
                table,
                run_cur,
                run_end,
                rem_end,
            } => loop {
                while *run_cur < *run_end {
                    let idx = *run_cur;
                    *run_cur += 1;
                    let Some(lid) = sst_doc_id_at(*table, idx) else {
                        continue;
                    };
                    let Some(gid) = seg.local_to_global(lid) else {
                        continue;
                    };
                    if let Some(cs) = cand_set
                        && !cs.contains(&gid)
                    {
                        continue;
                    }
                    if !is_doc_visible_at(ver, gid, snap_seq) {
                        continue;
                    }
                    if let Some(k) = sst_key_at(*table, idx) {
                        return Some((k, gid));
                    }
                }
                if *rem_end == 0 {
                    return None;
                }
                let run_start = sst_equal_run_start(*table, *rem_end);
                *run_cur = run_start;
                *run_end = *rem_end;
                *rem_end = run_start;
            },
            Self::VecCursor { items, pos } => {
                if *pos >= items.len() {
                    return None;
                }
                let idx = *pos;
                *pos += 1;
                Some(items[idx].clone())
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn merge_value_phase(
    ver: &Version,
    snap_seq: u64,
    field: &str,
    order: Order,
    cursor_key: Option<&(AggValue, u64)>,
    cand_set: Option<&FlatSet<u64>>,
    accept: &mut impl FnMut(u64, Cursor) -> bool,
) -> bool {
    let desc = order == Order::Desc;
    let mut cursors: Vec<SegmentCursor<'_>> = Vec::with_capacity(
        ver.sstables.len() + ver.frozen.len() + ACTIVE_SHARDS,
    );

    // 1. SSTable segments (zero-copy O(log N) keyset seek + O(1) memory runs).
    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(table) = view.field_table(field)
            && !table.is_empty()
            && let Some(c) = build_sst_cursor(seg, table, order, cursor_key)
        {
            cursors.push(c);
        }
    }

    // 2. Frozen MemTables.
    for seg in &ver.frozen {
        if let Some(c) = build_mem_cursor(
            seg,
            field,
            order,
            cursor_key,
            ver,
            snap_seq,
            cand_set,
        ) {
            cursors.push(c);
        }
    }

    // 3. Active write stripes (non-empty only).
    for (stripe_idx, seg) in ver.active.stripes.iter().enumerate() {
        if !ver.active.is_non_empty(stripe_idx) {
            continue;
        }
        if let Some(c) = build_mem_cursor(
            seg,
            field,
            order,
            cursor_key,
            ver,
            snap_seq,
            cand_set,
        ) {
            cursors.push(c);
        }
    }

    if cursors.is_empty() {
        return true;
    }

    let mut heap: MinHeap<MergeCursorEntry> = MinHeap::with_capacity(cursors.len());
    for (idx, cursor) in cursors.iter_mut().enumerate() {
        if let Some((key, gid)) = cursor.next_visible(ver, snap_seq, cand_set) {
            heap.push(MergeCursorEntry {
                key,
                gid,
                cursor_idx: idx,
                desc,
            });
        }
    }

    while let Some(top) = heap.pop() {
        let cur = Cursor::value(top.key.into_query_value(), top.gid);
        if !accept(top.gid, cur) {
            return false;
        }
        if let Some((next_key, next_gid)) =
            cursors[top.cursor_idx].next_visible(ver, snap_seq, cand_set)
        {
            heap.push(MergeCursorEntry {
                key: next_key,
                gid: next_gid,
                cursor_idx: top.cursor_idx,
                desc,
            });
        }
    }
    true
}

#[inline]
fn passes_value_cursor(
    key: &AggValue,
    gid: u64,
    order: Order,
    cursor_key: Option<&(AggValue, u64)>,
) -> bool {
    let Some((ck, after_gid)) = cursor_key else {
        return true;
    };
    let ord = match order {
        Order::Asc => key.cmp(ck),
        Order::Desc => ck.cmp(key),
    };
    match ord {
        Ordering::Greater => true,
        Ordering::Equal => gid > *after_gid,
        Ordering::Less => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn build_mem_cursor<'a>(
    seg: &'a MemSegment,
    field: &str,
    order: Order,
    cursor_key: Option<&(AggValue, u64)>,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
) -> Option<SegmentCursor<'a>> {
    let mut items = Vec::new();
    for (fk, lid) in seg.table.iter_field_entries(field) {
        let Some(gid) = seg.local_to_global(lid) else {
            continue;
        };
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            continue;
        }
        if !is_doc_visible_at(ver, gid, snap_seq) {
            continue;
        }
        let key = field_key_to_agg(fk);
        if !passes_value_cursor(&key, gid, order, cursor_key) {
            continue;
        }
        items.push((key, gid));
    }
    if items.is_empty() {
        return None;
    }
    match order {
        Order::Asc => {
            // SkipList is already ordered by (key ASC, local_id ASC) and global_ids
            // are strictly ascending with local_id within one stripe, so `items` is
            // already in (key ASC, gid ASC) order!
        }
        Order::Desc => {
            items.sort_unstable_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)));
        }
    }
    Some(SegmentCursor::VecCursor { items, pos: 0 })
}

fn build_sst_cursor<'a>(
    seg: &'a SstSegment,
    table: FieldTable<'a>,
    order: Order,
    cursor_key: Option<&(AggValue, u64)>,
) -> Option<SegmentCursor<'a>> {
    let n = table.len();
    if n == 0 {
        return None;
    }
    match order {
        Order::Asc => {
            let start = match cursor_key {
                None => 0,
                Some((ck, after_gid)) => sst_seek_asc(seg, table, ck, *after_gid),
            };
            if start >= n {
                return None;
            }
            Some(SegmentCursor::SstAsc {
                seg,
                table,
                pos: start,
                end: n,
            })
        }
        Order::Desc => {
            let (run_cur, run_end, rem_end) = match cursor_key {
                None => (0, 0, n),
                Some((ck, after_gid)) => sst_seek_desc(seg, table, ck, *after_gid),
            };
            if run_cur >= run_end && rem_end == 0 {
                return None;
            }
            Some(SegmentCursor::SstDesc {
                seg,
                table,
                run_cur,
                run_end,
                rem_end,
            })
        }
    }
}

/// Binary searches `[lo..hi]` of `table` (a single equal-key run whose global IDs
/// are strictly ascending) for the first position with `gid > after_gid`.
fn first_gid_gt_in_run(
    seg: &SstSegment,
    table: FieldTable<'_>,
    lo: usize,
    hi: usize,
    after_gid: u64,
) -> usize {
    let mut l = lo;
    let mut r = hi;
    while l < r {
        let mid = l + (r - l) / 2;
        let gid = sst_doc_id_at(table, mid)
            .and_then(|lid| seg.local_to_global(lid))
            .unwrap_or(0);
        if gid <= after_gid {
            l = mid + 1;
        } else {
            r = mid;
        }
    }
    l
}

/// Finds the first index in `table` strictly after `(ck, after_gid)` in `(key ASC, gid ASC)`.
fn sst_seek_asc(seg: &SstSegment, table: FieldTable<'_>, ck: &AggValue, after_gid: u64) -> usize {
    let n = table.len();
    // Binary search by total `AggValue` comparison so cross-segment Int/Float cursors work seamlessly.
    let mut lo = 0usize;
    let mut hi = n;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let ord = sst_key_at(table, mid)
            .map(|k| k.cmp(ck))
            .unwrap_or(Ordering::Less);
        if ord == Ordering::Less {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo == n {
        return n;
    }
    if sst_key_at(table, lo).is_some_and(|k| k == *ck) {
        // Find end of equal-key run.
        let mut eq_hi = lo + 1;
        let mut r = n;
        while eq_hi < r {
            let mid = eq_hi + (r - eq_hi) / 2;
            if sst_key_at(table, mid).is_some_and(|k| k == *ck) {
                eq_hi = mid + 1;
            } else {
                r = mid;
            }
        }
        return first_gid_gt_in_run(seg, table, lo, eq_hi, after_gid);
    }
    lo
}

/// Computes `(same_key_run_start, same_key_run_end, smaller_keys_end)` strictly
/// after `(ck, after_gid)` in `(key DESC, gid ASC)` order.
fn sst_seek_desc(
    seg: &SstSegment,
    table: FieldTable<'_>,
    ck: &AggValue,
    after_gid: u64,
) -> (usize, usize, usize) {
    let n = table.len();
    let mut lo = 0usize;
    let mut hi = n;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        let ord = sst_key_at(table, mid)
            .map(|k| k.cmp(ck))
            .unwrap_or(Ordering::Less);
        if ord == Ordering::Less {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    if lo < n && sst_key_at(table, lo).is_some_and(|k| k == *ck) {
        let mut eq_hi = lo + 1;
        let mut r = n;
        while eq_hi < r {
            let mid = eq_hi + (r - eq_hi) / 2;
            if sst_key_at(table, mid).is_some_and(|k| k == *ck) {
                eq_hi = mid + 1;
            } else {
                r = mid;
            }
        }
        let tail_start = first_gid_gt_in_run(seg, table, lo, eq_hi, after_gid);
        return (tail_start, eq_hi, lo);
    }
    (0, 0, lo)
}

/// Returns the start index of the equal-key run ending at `end` (`end > 0`).
fn sst_equal_run_start(table: FieldTable<'_>, end: usize) -> usize {
    let last = end - 1;
    match table {
        FieldTable::Int(t) => int_run_start(t, last),
        FieldTable::Float(t) => float_run_start(t, last),
        FieldTable::String(t) => string_run_start(t, last),
        FieldTable::Bool(t) => bool_run_start(t, last),
    }
}

fn int_run_start(t: IntTable<'_>, last: usize) -> usize {
    let target = t.key_at(last).unwrap_or(0);
    let mut lo = 0usize;
    let mut hi = last;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if t.key_at(mid).unwrap_or(0) < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

fn float_run_start(t: FloatTable<'_>, last: usize) -> usize {
    if t.is_mixed() {
        let target = t
            .key_number_at(last)
            .unwrap_or(crate::num::NumberKey::Int(0));
        let mut lo = 0usize;
        let mut hi = last;
        while lo < hi {
            let mid = lo + (hi - lo) / 2;
            let k = t
                .key_number_at(mid)
                .unwrap_or(crate::num::NumberKey::Int(0));
            if k.cmp_total(&target) == Ordering::Less {
                lo = mid + 1;
            } else {
                hi = mid;
            }
        }
        return lo;
    }
    let target = t.encoded_key_at(last).unwrap_or(0);
    let mut lo = 0usize;
    let mut hi = last;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if t.encoded_key_at(mid).unwrap_or(0) < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

fn string_run_start(t: StringTable<'_>, last: usize) -> usize {
    let target = t.str_bytes_at(last).unwrap_or(&[]);
    let mut lo = 0usize;
    let mut hi = last;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if t.str_bytes_at(mid).unwrap_or(&[]) < target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

fn bool_run_start(t: BoolTable<'_>, last: usize) -> usize {
    let target = t.key_at(last).unwrap_or(false);
    let mut lo = 0usize;
    let mut hi = last;
    while lo < hi {
        let mid = lo + (hi - lo) / 2;
        if !t.key_at(mid).unwrap_or(false) && target {
            lo = mid + 1;
        } else {
            hi = mid;
        }
    }
    lo
}

#[inline]
pub(super) fn sst_doc_id_at(table: FieldTable<'_>, idx: usize) -> Option<u32> {
    match table {
        FieldTable::Int(t) => t.doc_id_at(idx),
        FieldTable::Float(t) => t.doc_id_at(idx),
        FieldTable::String(t) => t.doc_id_at(idx),
        FieldTable::Bool(t) => t.doc_id_at(idx),
    }
}

#[inline]
pub(super) fn sst_key_at(table: FieldTable<'_>, idx: usize) -> Option<AggValue> {
    match table {
        FieldTable::Int(t) => t.key_at(idx).map(AggValue::Int),
        FieldTable::Float(t) => t.key_number_at(idx).map(|nk| match nk {
            crate::num::NumberKey::Int(i) => AggValue::Int(i),
            crate::num::NumberKey::Float(f) => AggValue::Float(f),
        }),
        FieldTable::String(t) => t.str_at(idx).map(|s| AggValue::Str(s.to_owned())),
        FieldTable::Bool(t) => t.key_at(idx).map(AggValue::Bool),
    }
}

#[inline]
pub(super) fn field_key_to_agg(fk: FieldKey<'_>) -> AggValue {
    match fk {
        FieldKey::Int(v) => AggValue::Int(v),
        FieldKey::Float(enc) => AggValue::Float(crate::num::decode_f64(enc)),
        FieldKey::Bool(b) => AggValue::Bool(b),
        FieldKey::Str(s) => AggValue::Str(s.to_owned()),
    }
}

