//! Phase 2 (`Null`) / Phase 3 (`Missing`) collectors, unindexed `ORDER BY`
//! fallback, and visible global-ID helpers for multi-segment ordering.

use std::cmp::Ordering;

use crate::ds::FlatSet;
use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields};
use crate::query::{AggValue, Cursor, CursorKind, Order};

use super::mvcc::{MemSegment, Version, is_doc_visible_at, lookup_doc_raw_in_version};
use super::order::{OrderSpec, PageSpec};

// ============================================================================
// Phase 2 (Null) & Phase 3 (Missing) Multi-Segment Collectors
// ============================================================================

pub(super) fn collect_phase_docs(
    ver: &Version,
    snap_seq: u64,
    field: &str,
    want_null: bool,
    cand_set: Option<&FlatSet<u64>>,
    after_gid: Option<u64>,
) -> Vec<u64> {
    let mut out = Vec::new();
    let mut push_if_ok = |gid: u64| {
        if let Some(after) = after_gid
            && gid <= after
        {
            return;
        }
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            return;
        }
        if is_doc_visible_at(ver, gid, snap_seq) {
            out.push(gid);
        }
    };

    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(table) = view.field_table(field) {
            if want_null {
                if table.has_nulls() {
                    for lid in table.iter_null_doc_ids() {
                        if let Some(gid) = seg.local_to_global(lid) {
                            push_if_ok(gid);
                        }
                    }
                }
            } else if !table.presence().is_all_present() {
                for lid in table.iter_missing_doc_ids() {
                    if let Some(gid) = seg.local_to_global(lid) {
                        push_if_ok(gid);
                    }
                }
            }
        } else if !want_null {
            for lid in 0..seg.index.doc_count() {
                if let Some(gid) = seg.local_to_global(lid) {
                    push_if_ok(gid);
                }
            }
        }
    }

    for seg in &ver.frozen {
        collect_mem_phase_docs(seg, field, want_null, &mut push_if_ok);
    }

    ver.active.for_each_non_empty(|_, seg| {
        collect_mem_phase_docs(seg, field, want_null, &mut push_if_ok);
    });

    out.sort_unstable();
    out.dedup();
    out
}

fn collect_mem_phase_docs(
    seg: &MemSegment,
    field: &str,
    want_null: bool,
    push_if_ok: &mut impl FnMut(u64),
) {
    if want_null {
        seg.table.for_each_null(field, |lid| {
            if let Some(gid) = seg.local_to_global(lid) {
                push_if_ok(gid);
            }
        });
    } else {
        seg.table.for_each_missing(field, |lid| {
            if let Some(gid) = seg.local_to_global(lid) {
                push_if_ok(gid);
            }
        });
    }
}

// ============================================================================
// Fallback Ordering for Unindexed Fields
// ============================================================================

#[derive(Debug, Clone)]
enum ExtractedSortSlot {
    Value(AggValue),
    EmptyArray,
    Null,
    Missing,
}

impl ExtractedSortSlot {
    #[inline]
    fn kind(&self) -> CursorKind {
        match self {
            Self::Value(_) => CursorKind::Value,
            Self::EmptyArray => CursorKind::EmptyArray,
            Self::Null => CursorKind::Null,
            Self::Missing => CursorKind::Missing,
        }
    }

    #[inline]
    fn cmp_dir(&self, other: &Self, order: Order) -> Ordering {
        match (self, other) {
            (Self::Value(a), Self::Value(b)) => match order {
                Order::Asc => a.cmp(b),
                Order::Desc => b.cmp(a),
            },
            _ => self.kind().cmp(&other.kind()),
        }
    }
}

pub(super) fn sort_unindexed_multi_segment(
    ver: &Version,
    snap_seq: u64,
    spec: &OrderSpec,
    candidates: Option<&[u64]>,
    page: &PageSpec,
    mut on_emit: impl FnMut(u64, Option<Cursor>),
) {
    let ids: Vec<u64> = match candidates {
        Some(c) => c.to_vec(),
        None => collect_all_visible_gids(ver, snap_seq),
    };
    let trie = PathTrie::new(&[spec.field.as_str()]);
    let mut scratch = vec![None];
    let mut keyed: Vec<(ExtractedSortSlot, u64)> = Vec::with_capacity(ids.len());

    for gid in ids {
        let Some(raw) = lookup_doc_raw_in_version(ver, gid) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        let slot = match scratch[0].take() {
            None => ExtractedSortSlot::Missing,
            Some(ExtractedValue::Null) => ExtractedSortSlot::Null,
            Some(ExtractedValue::Int(v)) => ExtractedSortSlot::Value(AggValue::Int(v)),
            Some(ExtractedValue::Float(v)) => ExtractedSortSlot::Value(AggValue::Float(v)),
            Some(ExtractedValue::Str(s)) => ExtractedSortSlot::Value(AggValue::Str(s.into_owned())),
            Some(ExtractedValue::Bool(b)) => ExtractedSortSlot::Value(AggValue::Bool(b)),
            Some(ExtractedValue::Array(elems)) => {
                let best = elems.into_iter().map(scalar_to_agg).reduce(|a, b| match spec.order {
                    Order::Asc => a.min(b),
                    Order::Desc => a.max(b),
                });
                match best {
                    Some(v) => ExtractedSortSlot::Value(v),
                    None => ExtractedSortSlot::EmptyArray,
                }
            }
        };
        keyed.push((slot, gid));
    }

    keyed.sort_unstable_by(|a, b| {
        a.0.cmp_dir(&b.0, spec.order)
            .then_with(|| a.1.cmp(&b.1))
    });

    let cursor_slot = page.cursor.as_ref().map(|c| {
        let slot = match c.kind {
            CursorKind::Value => c
                .key
                .as_ref()
                .map(|k| ExtractedSortSlot::Value(AggValue::from_query_value(k.as_borrowed())))
                .unwrap_or(ExtractedSortSlot::Null),
            CursorKind::EmptyArray => ExtractedSortSlot::EmptyArray,
            CursorKind::Null => ExtractedSortSlot::Null,
            CursorKind::Missing => ExtractedSortSlot::Missing,
        };
        (slot, c.doc_id)
    });

    let mut skipped = 0usize;
    let mut emitted = 0usize;
    let max_out = page.max_take();

    for (slot, gid) in keyed {
        if let Some((cs, after_gid)) = &cursor_slot {
            let ord = slot
                .cmp_dir(cs, spec.order)
                .then_with(|| gid.cmp(after_gid));
            if ord != Ordering::Greater {
                continue;
            }
        }
        if skipped < page.offset {
            skipped += 1;
            continue;
        }
        let cur = match slot.kind() {
            CursorKind::Value => match slot {
                ExtractedSortSlot::Value(v) => Cursor::value(v.into_query_value(), gid),
                _ => unreachable!(),
            },
            CursorKind::EmptyArray => Cursor::empty_array(gid),
            CursorKind::Null => Cursor::null(gid),
            CursorKind::Missing => Cursor::missing(gid),
        };
        on_emit(gid, Some(cur));
        emitted += 1;
        if emitted >= max_out {
            break;
        }
    }
}

#[inline]
pub(super) fn scalar_to_agg(s: ScalarValue<'_>) -> AggValue {
    match s {
        ScalarValue::Int(v) => AggValue::Int(v),
        ScalarValue::Float(v) => AggValue::Float(v),
        ScalarValue::Str(s) => AggValue::Str(s.into_owned()),
        ScalarValue::Bool(b) => AggValue::Bool(b),
    }
}

/// Collects all visible global IDs in ascending order across all segments.
pub(super) fn collect_all_visible_gids(ver: &Version, snap_seq: u64) -> Vec<u64> {
    let mut out = Vec::new();
    for seg in &ver.sstables {
        for lid in 0..seg.index.doc_count() {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        }
    }
    for seg in &ver.frozen {
        let cap = seg.effective_doc_count();
        for lid in 0..cap {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                out.push(gid);
            }
        }
    }
    ver.active.for_each_non_empty(|_, seg| {
        let cap = seg.effective_doc_count();
        for lid in 0..cap {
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

/// Builds a `QueryValue` keyset cursor for an arbitrary doc when unordered.
#[inline]
pub(super) fn unordered_cursor(gid: u64) -> Cursor {
    Cursor {
        key: None,
        kind: CursorKind::Value,
        doc_id: gid,
    }
}
