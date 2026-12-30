//! Multi-segment predicate evaluators and zero-allocation streaming visitors
//! with 100% parity against static [`crate::Index`] semantics.

use crate::ds::FlatSet;
use crate::extract::{ExtractedValue, PathTrie, extract_fields};
use crate::format::{FieldType, StringTable};
use crate::query::{Op, PlanStrategy, QueryValue};
use crate::set_ops::difference_sorted;

use super::mvcc::{MemSegment, Version, is_doc_visible_at, lookup_doc_raw_in_version};
use super::order::is_field_indexed_in_version;
use super::order_nulls::collect_all_visible_gids;
use super::snapshot::Snapshot;

#[derive(Debug, Clone, Copy)]
pub(super) enum PresenceMode {
    Exists,
    IsNull,
    IsMissing,
}

#[inline]
pub(super) fn classify_op_strategy(op: Op, value: &QueryValue<'_>) -> PlanStrategy {
    match op {
        Op::Eq => PlanStrategy::IndexEq,
        Op::Ne => PlanStrategy::IndexComplement,
        Op::Lt | Op::Lte | Op::Gt | Op::Gte => PlanStrategy::IndexRange,
        Op::Like => match value {
            QueryValue::Str(p)
                if !p.is_empty() && !p.starts_with('*') && !p.starts_with('?') =>
            {
                PlanStrategy::IndexPrefix
            }
            _ => PlanStrategy::IndexGlobScan,
        },
        Op::ILike => match value {
            QueryValue::Str(p) if StringTable::ilike_uses_prefix_branches(p.as_ref()) => {
                PlanStrategy::IndexPrefixMultiBranch
            }
            _ => PlanStrategy::IndexGlobScan,
        },
        Op::Contains => PlanStrategy::IndexSubstringScan,
        Op::ArrayContains => PlanStrategy::IndexArrayContains,
    }
}

/// Zero-allocation direct streaming visitor for single-predicate queries
/// (`op != Op::Ne`) over `&'a str` documents — zero `Vec<u64>`, zero sort,
/// zero route lookup, and zero UTF-8 re-validation on immutable SSTables!
#[inline]
pub(super) fn stream_single_pred_str<'a>(
    snap: &'a Snapshot,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    mut f: impl FnMut(&'a str),
) {
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        if let Some(fid) = seg.index.field_id(field) {
            let all_born = seg.max_birth_seq <= snap_seq;
            let no_dels = all_born && ver.mvcc.segment_has_no_deletes(seg);
            if no_dels {
                seg.index
                    .find_by(fid, op, value.as_borrowed())
                    .for_each_str(&mut f);
            } else if all_born {
                let view = seg.index.view();
                seg.index
                    .find_by(fid, op, value.as_borrowed())
                    .for_each_doc_id(|lid| {
                        if let Some(gid) = seg.local_to_global(lid)
                            && !ver.mvcc.is_deleted_at(gid, snap_seq)
                            && let Some(s) = view.doc_str(lid)
                        {
                            f(s);
                        }
                    });
            } else {
                let view = seg.index.view();
                seg.index
                    .find_by(fid, op, value.as_borrowed())
                    .for_each_doc_id(|lid| {
                        if let Some(gid) = seg.local_to_global(lid)
                            && is_doc_visible_at(ver, gid, snap_seq)
                            && let Some(s) = view.doc_str(lid)
                        {
                            f(s);
                        }
                    });
            }
        }
    }

    for seg in &ver.frozen {
        stream_mem_pred_str(seg, field, op, value, ver, snap_seq, &mut f);
    }

    let mut mask = ver
        .active
        .non_empty_mask
        .load(std::sync::atomic::Ordering::Acquire);
    while mask != 0 {
        let idx = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        if let Some(seg) = ver.active.stripes.get(idx) {
            stream_mem_pred_str(seg, field, op, value, ver, snap_seq, &mut f);
        }
    }
}

/// Zero-allocation direct streaming visitor for single-predicate queries over `&'a [u8]`.
#[inline]
pub(super) fn stream_single_pred_raw<'a>(
    snap: &'a Snapshot,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    mut f: impl FnMut(&'a [u8]),
) {
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        if let Some(fid) = seg.index.field_id(field) {
            let all_born = seg.max_birth_seq <= snap_seq;
            let no_dels = all_born && ver.mvcc.segment_has_no_deletes(seg);
            if no_dels {
                seg.index
                    .find_by(fid, op, value.as_borrowed())
                    .for_each_raw(&mut f);
            } else if all_born {
                let view = seg.index.view();
                seg.index
                    .find_by(fid, op, value.as_borrowed())
                    .for_each_doc_id(|lid| {
                        if let Some(gid) = seg.local_to_global(lid)
                            && !ver.mvcc.is_deleted_at(gid, snap_seq)
                            && let Some(raw) = view.doc_bytes(lid)
                        {
                            f(raw);
                        }
                    });
            } else {
                let view = seg.index.view();
                seg.index
                    .find_by(fid, op, value.as_borrowed())
                    .for_each_doc_id(|lid| {
                        if let Some(gid) = seg.local_to_global(lid)
                            && is_doc_visible_at(ver, gid, snap_seq)
                            && let Some(raw) = view.doc_bytes(lid)
                        {
                            f(raw);
                        }
                    });
            }
        }
    }

    for seg in &ver.frozen {
        stream_mem_pred(seg, field, op, value, ver, snap_seq, &mut f);
    }

    let mut mask = ver
        .active
        .non_empty_mask
        .load(std::sync::atomic::Ordering::Acquire);
    while mask != 0 {
        let idx = mask.trailing_zeros() as usize;
        mask &= mask - 1;
        if let Some(seg) = ver.active.stripes.get(idx) {
            stream_mem_pred(seg, field, op, value, ver, snap_seq, &mut f);
        }
    }
}

/// Zero-allocation direct streaming visitor for single-predicate queries over global `u64` IDs.
#[inline]
pub(super) fn stream_single_pred_doc_id(
    snap: &Snapshot,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    mut f: impl FnMut(u64),
) {
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        if let Some(fid) = seg.index.field_id(field) {
            seg.index
                .find_by(fid, op, value.as_borrowed())
                .for_each_doc_id(|lid| {
                    if let Some(gid) = seg.local_to_global(lid)
                        && is_doc_visible_at(ver, gid, snap_seq)
                    {
                        f(gid);
                    }
                });
        }
    }

    for seg in &ver.frozen {
        stream_mem_pred_ids(seg, field, op, value, ver, snap_seq, &mut f);
    }

    ver.active.for_each_non_empty(|_, seg| {
        stream_mem_pred_ids(seg, field, op, value, ver, snap_seq, &mut f);
    });
}

#[inline]
fn stream_mem_pred_str<'a>(
    seg: &'a MemSegment,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    ver: &Version,
    snap_seq: u64,
    mut f: impl FnMut(&'a str),
) {
    let needs_dedup =
        !matches!(op, Op::Eq | Op::ArrayContains) && seg.table.field_is_multivalue(field);
    if !needs_dedup {
        seg.table
            .for_each_field_match(field, op, value.as_borrowed(), |lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                    && let Some(s) = seg.table.doc_str_including_deleted(lid)
                {
                    f(s);
                }
            });
    } else {
        let mut seen = FlatSet::new();
        seg.table
            .for_each_field_match(field, op, value.as_borrowed(), |lid| {
                if seen.insert(lid)
                    && let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                    && let Some(s) = seg.table.doc_str_including_deleted(lid)
                {
                    f(s);
                }
            });
    }
}

#[inline]
fn stream_mem_pred<'a>(
    seg: &'a MemSegment,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    ver: &Version,
    snap_seq: u64,
    mut f: impl FnMut(&'a [u8]),
) {
    let needs_dedup =
        !matches!(op, Op::Eq | Op::ArrayContains) && seg.table.field_is_multivalue(field);
    if !needs_dedup {
        seg.table
            .for_each_field_match(field, op, value.as_borrowed(), |lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                    && let Some(raw) = seg.table.doc_raw_including_deleted(lid)
                {
                    f(raw);
                }
            });
    } else {
        let mut seen = FlatSet::new();
        seg.table
            .for_each_field_match(field, op, value.as_borrowed(), |lid| {
                if seen.insert(lid)
                    && let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                    && let Some(raw) = seg.table.doc_raw_including_deleted(lid)
                {
                    f(raw);
                }
            });
    }
}

#[inline]
fn stream_mem_pred_ids(
    seg: &MemSegment,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    ver: &Version,
    snap_seq: u64,
    mut f: impl FnMut(u64),
) {
    let needs_dedup =
        !matches!(op, Op::Eq | Op::ArrayContains) && seg.table.field_is_multivalue(field);
    if !needs_dedup {
        seg.table
            .for_each_field_match(field, op, value.as_borrowed(), |lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    f(gid);
                }
            });
    } else {
        let mut seen = FlatSet::new();
        seg.table
            .for_each_field_match(field, op, value.as_borrowed(), |lid| {
                if seen.insert(lid)
                    && let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    f(gid);
                }
            });
    }
}

pub(super) fn eval_predicate_multi(
    snap: &Snapshot,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
) -> (Vec<u64>, PlanStrategy) {
    let strategy = classify_op_strategy(op, value);
    let mut out = Vec::new();
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        let q = seg.index.find(field, op, value.as_borrowed());
        q.for_each_doc_id(|lid| {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        });
    }

    for seg in &ver.frozen {
        eval_mem_predicate(seg, field, op, value, ver, snap_seq, &mut out);
    }

    ver.active.for_each_non_empty(|_, seg| {
        eval_mem_predicate(seg, field, op, value, ver, snap_seq, &mut out);
    });

    out.sort_unstable();
    out.dedup();
    (out, strategy)
}

fn eval_mem_predicate(
    seg: &MemSegment,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
    ver: &Version,
    snap_seq: u64,
    out: &mut Vec<u64>,
) {
    if seg.table.field_index(field).is_none() {
        return;
    }

    if op == Op::Ne {
        let col_type = seg.table.field_type(field);
        let type_matches = matches!(
            (col_type, value),
            (Some(FieldType::Int), QueryValue::Int(_) | QueryValue::Float(_))
                | (Some(FieldType::Float), QueryValue::Float(_) | QueryValue::Int(_))
                | (Some(FieldType::Bool), QueryValue::Bool(_))
                | (Some(FieldType::String), QueryValue::Str(_))
        );
        if seg.table.field_is_multivalue(field) || !type_matches {
            let mut present = Vec::new();
            seg.table.for_each_present(field, |lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    present.push(gid);
                }
            });
            if !type_matches {
                out.extend(present);
                return;
            }
            let mut eq_ids = Vec::new();
            seg.table
                .for_each_field_match(field, Op::Eq, value.as_borrowed(), |lid| {
                    if let Some(gid) = seg.local_to_global(lid)
                        && is_doc_visible_at(ver, gid, snap_seq)
                    {
                        eq_ids.push(gid);
                    }
                });
            present.sort_unstable();
            eq_ids.sort_unstable();
            eq_ids.dedup();
            out.extend(difference_sorted(&present, &eq_ids));
            return;
        }
    }

    seg.table
        .for_each_field_match(field, op, value.as_borrowed(), |lid| {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        });
}

pub(super) fn eval_not_multi(
    snap: &Snapshot,
    field: &str,
    op: Op,
    value: &QueryValue<'_>,
) -> Vec<u64> {
    if !is_field_indexed_in_version(&snap.version, field) {
        return Vec::new();
    }
    let (present, _) = eval_presence_multi(snap, field, PresenceMode::Exists);
    if present.is_empty() {
        return Vec::new();
    }
    let (matched, _) = eval_predicate_multi(snap, field, op, value);
    difference_sorted(&present, &matched)
}

pub(super) fn eval_between_multi(
    snap: &Snapshot,
    field: &str,
    low: &QueryValue<'_>,
    high: &QueryValue<'_>,
) -> Vec<u64> {
    let mut out = Vec::new();
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        seg.index
            .between(field, low.as_borrowed(), high.as_borrowed())
            .for_each_doc_id(|lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    out.push(gid);
                }
            });
    }
    for seg in &ver.frozen {
        seg.table
            .for_each_field_between(field, low.as_borrowed(), high.as_borrowed(), |lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    out.push(gid);
                }
            });
    }
    ver.active.for_each_non_empty(|_, seg| {
        seg.table
            .for_each_field_between(field, low.as_borrowed(), high.as_borrowed(), |lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    out.push(gid);
                }
            });
    });

    out.sort_unstable();
    out.dedup();
    out
}

pub(super) fn eval_in_list_multi(
    snap: &Snapshot,
    field: &str,
    values: &[QueryValue<'_>],
    negate: bool,
) -> Vec<u64> {
    if !is_field_indexed_in_version(&snap.version, field) {
        return Vec::new();
    }
    if values.is_empty() {
        return if negate {
            eval_presence_multi(snap, field, PresenceMode::Exists).0
        } else {
            Vec::new()
        };
    }

    let mut out = Vec::new();
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        let q = if negate {
            seg.index
                .not_in(field, values.iter().map(QueryValue::as_borrowed))
        } else {
            seg.index
                .in_values(field, values.iter().map(QueryValue::as_borrowed))
        };
        q.for_each_doc_id(|lid| {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        });
    }

    let eval_mem = |seg: &MemSegment, dst: &mut Vec<u64>| {
        if seg.table.field_index(field).is_none() {
            return;
        }
        let ids = if negate {
            if seg.table.field_type(field).is_none() {
                seg.table.exists(field)
            } else {
                seg.table.not_in(field, values)
            }
        } else {
            seg.table.in_values(field, values)
        };
        for lid in ids {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                dst.push(gid);
            }
        }
    };

    for seg in &ver.frozen {
        eval_mem(seg, &mut out);
    }
    ver.active.for_each_non_empty(|_, seg| {
        eval_mem(seg, &mut out);
    });

    out.sort_unstable();
    out.dedup();
    out
}

pub(super) fn eval_array_contains_all_multi(
    snap: &Snapshot,
    field: &str,
    values: &[QueryValue<'_>],
) -> Vec<u64> {
    if values.is_empty() || !is_field_indexed_in_version(&snap.version, field) {
        return Vec::new();
    }

    let mut out = Vec::new();
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    for seg in &ver.sstables {
        seg.index
            .array_contains_all(field, values.iter().map(QueryValue::as_borrowed))
            .for_each_doc_id(|lid| {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    out.push(gid);
                }
            });
    }
    for seg in &ver.frozen {
        for lid in seg.table.array_contains_all(field, values) {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        }
    }
    ver.active.for_each_non_empty(|_, seg| {
        for lid in seg.table.array_contains_all(field, values) {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        }
    });

    out.sort_unstable();
    out.dedup();
    out
}

pub(super) fn eval_presence_multi(
    snap: &Snapshot,
    field: &str,
    mode: PresenceMode,
) -> (Vec<u64>, PlanStrategy) {
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;

    if !is_field_indexed_in_version(ver, field) {
        let all = collect_all_visible_gids(ver, snap_seq);
        let trie = PathTrie::new(&[field]);
        let mut scratch = vec![None];
        let mut out = Vec::new();
        for gid in all {
            let Some(raw) = lookup_doc_raw_in_version(ver, gid) else {
                continue;
            };
            let _ = extract_fields(raw, &trie, &mut scratch);
            let hit = match (mode, scratch[0].take()) {
                (PresenceMode::Exists, Some(v)) => !matches!(v, ExtractedValue::Null),
                (PresenceMode::IsNull, Some(ExtractedValue::Null)) => true,
                (PresenceMode::IsMissing, None) => true,
                _ => false,
            };
            if hit {
                out.push(gid);
            }
        }
        return (out, PlanStrategy::FullScan);
    }

    let mut out = Vec::new();
    for seg in &ver.sstables {
        let q = match mode {
            PresenceMode::Exists => seg.index.exists(field),
            PresenceMode::IsNull => seg.index.is_null(field),
            PresenceMode::IsMissing => seg.index.is_missing(field),
        };
        q.for_each_doc_id(|lid| {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        });
    }

    let visit_mem = |seg: &MemSegment, dst: &mut Vec<u64>| {
        let emit = |lid: u32| {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                dst.push(gid);
            }
        };
        match mode {
            PresenceMode::Exists => seg.table.for_each_present(field, emit),
            PresenceMode::IsNull => seg.table.for_each_null(field, emit),
            PresenceMode::IsMissing => seg.table.for_each_missing(field, emit),
        }
    };

    for seg in &ver.frozen {
        visit_mem(seg, &mut out);
    }
    ver.active.for_each_non_empty(|_, seg| {
        visit_mem(seg, &mut out);
    });

    out.sort_unstable();
    out.dedup();
    (out, PlanStrategy::IndexPresenceBitmap)
}
