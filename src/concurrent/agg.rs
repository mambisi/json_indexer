//! Zero-JSON-materialization pushdown aggregations (`min`, `max`, `sum`, `avg`,
//! `stats`) across multi-segment LSM snapshots.

use crate::ds::FlatSet;
use crate::extract::{ExtractedValue, PathTrie, extract_fields};
use crate::format::FieldTable;
use crate::num::NumberKey;
use crate::query::{AggValue, FieldStats};

use super::mvcc::{
    MemSegment, SstSegment, Version, is_doc_visible_at, lookup_doc_raw_in_version,
};
use super::order::{field_key_to_agg, is_field_indexed_in_version};
use super::order_nulls::{collect_all_visible_gids, scalar_to_agg};

// ============================================================================
// Stats Accumulator
// ============================================================================

#[derive(Debug, Default)]
pub(super) struct StatsAccum {
    pub(super) count: usize,
    pub(super) min: Option<AggValue>,
    pub(super) max: Option<AggValue>,
    pub(super) int_sum: i128,
    pub(super) has_int_sum: bool,
    pub(super) float_sum: f64,
    pub(super) has_float_sum: bool,
}

impl StatsAccum {
    #[inline]
    pub(super) fn push(&mut self, val: AggValue) {
        self.count += 1;
        match &val {
            AggValue::Int(i) => {
                self.has_int_sum = true;
                self.int_sum += *i as i128;
            }
            AggValue::Float(f) => {
                self.has_float_sum = true;
                self.float_sum += *f;
            }
            AggValue::Str(_) | AggValue::Bool(_) => {}
        }
        match &self.min {
            None => self.min = Some(val.clone()),
            Some(cur) if val < *cur => self.min = Some(val.clone()),
            _ => {}
        }
        match &self.max {
            None => self.max = Some(val),
            Some(cur) if val > *cur => self.max = Some(val),
            _ => {}
        }
    }

    #[inline]
    pub(super) fn push_int(&mut self, i: i64) {
        self.push(AggValue::Int(i));
    }

    #[inline]
    pub(super) fn push_float(&mut self, f: f64) {
        self.push(AggValue::Float(f));
    }

    pub(super) fn finish(self) -> FieldStats {
        let sum = if self.count == 0 {
            None
        } else if self.has_float_sum {
            Some(self.float_sum + self.int_sum as f64)
        } else if self.has_int_sum {
            Some(self.int_sum as f64)
        } else {
            None
        };
        let avg = sum.map(|s| s / self.count as f64);
        FieldStats {
            count: self.count,
            min: self.min,
            max: self.max,
            sum,
            avg,
        }
    }
}

// ============================================================================
// Multi-Segment Pushdown Aggregations (`min`, `max`, `sum`, `avg`, `stats`)
// ============================================================================

/// Computes `min` of `field` across all segments with zero JSON parsing when indexed.
pub(super) fn compute_field_min(
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    field: &str,
) -> Option<AggValue> {
    if !is_field_indexed_in_version(ver, field) {
        return compute_unindexed_stats(ver, snap_seq, cand_set, field).min;
    }

    let mut best: Option<AggValue> = None;
    let mut consider = |v: AggValue| {
        if best.as_ref().is_none_or(|cur| v < *cur) {
            best = Some(v);
        }
    };

    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(table) = view.field_table(field)
            && let Some(v) = sst_first_visible(seg, table, ver, snap_seq, cand_set, false)
        {
            consider(v);
        }
    }
    for seg in &ver.frozen {
        if let Some(v) = mem_first_visible(seg, field, ver, snap_seq, cand_set) {
            consider(v);
        }
    }
    ver.active.for_each_non_empty(|_, seg| {
        if let Some(v) = mem_first_visible(seg, field, ver, snap_seq, cand_set) {
            consider(v);
        }
    });
    best
}

/// Computes `max` of `field` across all segments with zero JSON parsing when indexed.
pub(super) fn compute_field_max(
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    field: &str,
) -> Option<AggValue> {
    if !is_field_indexed_in_version(ver, field) {
        return compute_unindexed_stats(ver, snap_seq, cand_set, field).max;
    }

    let mut best: Option<AggValue> = None;
    let mut consider = |v: AggValue| {
        if best.as_ref().is_none_or(|cur| v > *cur) {
            best = Some(v);
        }
    };

    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(table) = view.field_table(field)
            && let Some(v) = sst_first_visible(seg, table, ver, snap_seq, cand_set, true)
        {
            consider(v);
        }
    }
    for seg in &ver.frozen {
        if let Some(v) = mem_last_visible(seg, field, ver, snap_seq, cand_set) {
            consider(v);
        }
    }
    ver.active.for_each_non_empty(|_, seg| {
        if let Some(v) = mem_last_visible(seg, field, ver, snap_seq, cand_set) {
            consider(v);
        }
    });
    best
}

/// Computes `(count, min, max, sum, avg)` over `field` across all segments with
/// zero JSON materialization when `field` is indexed.
pub(super) fn compute_field_stats(
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    field: &str,
) -> FieldStats {
    if !is_field_indexed_in_version(ver, field) {
        return compute_unindexed_stats(ver, snap_seq, cand_set, field);
    }

    let mut acc = StatsAccum::default();

    for seg in &ver.sstables {
        let view = seg.index.view();
        let Some(table) = view.field_table(field) else {
            continue;
        };
        let all_born = seg.max_birth_seq <= snap_seq;
        if cand_set.is_none() && all_born && ver.mvcc.segment_has_no_deletes(seg) {
            push_whole_sst_table_stats(table, &mut acc);
            continue;
        }
        push_filtered_sst_table_stats(seg, table, ver, snap_seq, cand_set, &mut acc);
    }

    for seg in &ver.frozen {
        push_mem_table_stats(seg, field, ver, snap_seq, cand_set, &mut acc);
    }
    ver.active.for_each_non_empty(|_, seg| {
        push_mem_table_stats(seg, field, ver, snap_seq, cand_set, &mut acc);
    });

    acc.finish()
}

fn push_whole_sst_table_stats(table: FieldTable<'_>, acc: &mut StatsAccum) {
    match table {
        FieldTable::Int(t) => {
            let n = t.len();
            if n > 0 {
                acc.count += n;
                acc.has_int_sum = true;
                acc.int_sum += t.sum_all_i128();
                if let Some(lo) = t.min_key() {
                    let v = AggValue::Int(lo);
                    if acc.min.as_ref().is_none_or(|cur| v < *cur) {
                        acc.min = Some(v);
                    }
                }
                if let Some(hi) = t.max_key() {
                    let v = AggValue::Int(hi);
                    if acc.max.as_ref().is_none_or(|cur| v > *cur) {
                        acc.max = Some(v);
                    }
                }
            }
        }
        FieldTable::Float(t) => {
            if t.is_mixed() {
                for pos in 0..t.non_nan_len() {
                    if let Some(nk) = t.key_number_at(pos) {
                        match nk {
                            NumberKey::Int(i) => acc.push_int(i),
                            NumberKey::Float(f) if !f.is_nan() => acc.push_float(f),
                            _ => {}
                        }
                    }
                }
            } else {
                let n = t.non_nan_len();
                if n > 0 {
                    acc.count += n;
                    acc.has_float_sum = true;
                    acc.float_sum += t.sum_all();
                    if let Some(lo) = t.min_key() {
                        let v = AggValue::Float(lo);
                        if acc.min.as_ref().is_none_or(|cur| v < *cur) {
                            acc.min = Some(v);
                        }
                    }
                    if let Some(hi) = t.max_key() {
                        let v = AggValue::Float(hi);
                        if acc.max.as_ref().is_none_or(|cur| v > *cur) {
                            acc.max = Some(v);
                        }
                    }
                }
            }
        }
        FieldTable::String(t) => {
            let n = t.len();
            if n > 0 {
                acc.count += n;
                if let Some(lo) = t.min_key() {
                    let v = AggValue::Str(lo.to_owned());
                    if acc.min.as_ref().is_none_or(|cur| v < *cur) {
                        acc.min = Some(v);
                    }
                }
                if let Some(hi) = t.max_key() {
                    let v = AggValue::Str(hi.to_owned());
                    if acc.max.as_ref().is_none_or(|cur| v > *cur) {
                        acc.max = Some(v);
                    }
                }
            }
        }
        FieldTable::Bool(t) => {
            let n = t.len();
            if n > 0 {
                acc.count += n;
                if let Some(lo) = t.min_key() {
                    let v = AggValue::Bool(lo);
                    if acc.min.as_ref().is_none_or(|cur| v < *cur) {
                        acc.min = Some(v);
                    }
                }
                if let Some(hi) = t.max_key() {
                    let v = AggValue::Bool(hi);
                    if acc.max.as_ref().is_none_or(|cur| v > *cur) {
                        acc.max = Some(v);
                    }
                }
            }
        }
    }
}

fn push_filtered_sst_table_stats(
    seg: &SstSegment,
    table: FieldTable<'_>,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    acc: &mut StatsAccum,
) {
    let keep = |lid: u32| -> bool {
        let Some(gid) = seg.local_to_global(lid) else {
            return false;
        };
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            return false;
        }
        is_doc_visible_at(ver, gid, snap_seq)
    };

    match table {
        FieldTable::Int(t) => {
            for (k, lid) in t.iter() {
                if keep(lid) {
                    acc.push_int(k);
                }
            }
        }
        FieldTable::Float(t) => {
            if t.is_mixed() {
                for pos in 0..t.non_nan_len() {
                    if let (Some(nk), Some(lid)) = (t.key_number_at(pos), t.doc_id_at(pos))
                        && keep(lid)
                    {
                        match nk {
                            NumberKey::Int(i) => acc.push_int(i),
                            NumberKey::Float(f) if !f.is_nan() => acc.push_float(f),
                            _ => {}
                        }
                    }
                }
            } else {
                for (k, lid) in t.iter() {
                    if !k.is_nan() && keep(lid) {
                        acc.push_float(k);
                    }
                }
            }
        }
        FieldTable::String(t) => {
            let mut min_s: Option<&str> = None;
            let mut max_s: Option<&str> = None;
            for (s, lid) in t.iter() {
                if keep(lid) {
                    acc.count += 1;
                    if min_s.is_none() {
                        min_s = Some(s);
                    }
                    max_s = Some(s);
                }
            }
            if let Some(s) = min_s {
                let v = AggValue::Str(s.to_owned());
                if acc.min.as_ref().is_none_or(|cur| v < *cur) {
                    acc.min = Some(v);
                }
            }
            if let Some(s) = max_s {
                let v = AggValue::Str(s.to_owned());
                if acc.max.as_ref().is_none_or(|cur| v > *cur) {
                    acc.max = Some(v);
                }
            }
        }
        FieldTable::Bool(t) => {
            for (b, lid) in t.iter() {
                if keep(lid) {
                    acc.push(AggValue::Bool(b));
                }
            }
        }
    }
}

fn push_mem_table_stats(
    seg: &MemSegment,
    field: &str,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    acc: &mut StatsAccum,
) {
    for (fk, lid) in seg.table.iter_field_entries(field) {
        let Some(gid) = seg.local_to_global(lid) else {
            continue;
        };
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            continue;
        }
        if is_doc_visible_at(ver, gid, snap_seq) {
            acc.push(field_key_to_agg(fk));
        }
    }
}

fn sst_first_visible(
    seg: &SstSegment,
    table: FieldTable<'_>,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    reverse: bool,
) -> Option<AggValue> {
    let keep = |lid: u32| -> bool {
        let Some(gid) = seg.local_to_global(lid) else {
            return false;
        };
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            return false;
        }
        is_doc_visible_at(ver, gid, snap_seq)
    };
    match table {
        FieldTable::Int(t) => {
            if reverse {
                t.iter().rev().find(|&(_, id)| keep(id)).map(|(k, _)| AggValue::Int(k))
            } else {
                t.iter().find(|&(_, id)| keep(id)).map(|(k, _)| AggValue::Int(k))
            }
        }
        FieldTable::Float(t) => {
            if t.is_mixed() {
                let n = t.non_nan_len();
                let mut check = |pos: usize| -> Option<AggValue> {
                    let lid = t.doc_id_at(pos)?;
                    if !keep(lid) {
                        return None;
                    }
                    match t.key_number_at(pos)? {
                        NumberKey::Int(i) => Some(AggValue::Int(i)),
                        NumberKey::Float(f) if !f.is_nan() => Some(AggValue::Float(f)),
                        _ => None,
                    }
                };
                if reverse {
                    (0..n).rev().find_map(&mut check)
                } else {
                    (0..n).find_map(&mut check)
                }
            } else if reverse {
                t.iter()
                    .rev()
                    .find(|&(k, id)| !k.is_nan() && keep(id))
                    .map(|(k, _)| AggValue::Float(k))
            } else {
                t.iter()
                    .find(|&(k, id)| !k.is_nan() && keep(id))
                    .map(|(k, _)| AggValue::Float(k))
            }
        }
        FieldTable::String(t) => {
            if reverse {
                t.iter()
                    .rev()
                    .find(|&(_, id)| keep(id))
                    .map(|(s, _)| AggValue::Str(s.to_owned()))
            } else {
                t.iter()
                    .find(|&(_, id)| keep(id))
                    .map(|(s, _)| AggValue::Str(s.to_owned()))
            }
        }
        FieldTable::Bool(t) => {
            if reverse {
                t.iter().rev().find(|&(_, id)| keep(id)).map(|(b, _)| AggValue::Bool(b))
            } else {
                t.iter().find(|&(_, id)| keep(id)).map(|(b, _)| AggValue::Bool(b))
            }
        }
    }
}

fn mem_first_visible(
    seg: &MemSegment,
    field: &str,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
) -> Option<AggValue> {
    for (fk, lid) in seg.table.iter_field_entries(field) {
        let Some(gid) = seg.local_to_global(lid) else {
            continue;
        };
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            continue;
        }
        if is_doc_visible_at(ver, gid, snap_seq) {
            return Some(field_key_to_agg(fk));
        }
    }
    None
}

fn mem_last_visible(
    seg: &MemSegment,
    field: &str,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
) -> Option<AggValue> {
    let mut last: Option<AggValue> = None;
    for (fk, lid) in seg.table.iter_field_entries(field) {
        let Some(gid) = seg.local_to_global(lid) else {
            continue;
        };
        if let Some(cs) = cand_set
            && !cs.contains(&gid)
        {
            continue;
        }
        if is_doc_visible_at(ver, gid, snap_seq) {
            last = Some(field_key_to_agg(fk));
        }
    }
    last
}

fn compute_unindexed_stats(
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    field: &str,
) -> FieldStats {
    let ids = match cand_set {
        Some(cs) => cs.iter().copied().collect(),
        None => collect_all_visible_gids(ver, snap_seq),
    };
    let trie = PathTrie::new(&[field]);
    let mut scratch = vec![None];
    let mut acc = StatsAccum::default();
    for gid in ids {
        let Some(raw) = lookup_doc_raw_in_version(ver, gid) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        if let Some(val) = scratch[0].take() {
            push_extracted_into_stats(&mut acc, val);
        }
    }
    acc.finish()
}

fn push_extracted_into_stats(acc: &mut StatsAccum, val: ExtractedValue<'_>) {
    match val {
        ExtractedValue::Int(i) => acc.push_int(i),
        ExtractedValue::Float(f) => acc.push_float(f),
        ExtractedValue::Str(s) => acc.push(AggValue::Str(s.into_owned())),
        ExtractedValue::Bool(b) => acc.push(AggValue::Bool(b)),
        ExtractedValue::Array(elems) => {
            for e in elems {
                acc.push(scalar_to_agg(e));
            }
        }
        ExtractedValue::Null => {}
    }
}

