//! Zero-JSON-materialization pushdown `GROUP BY` ([`SnapshotGroupBy`],
//! [`ConcurrentGroupBy`]) across multi-segment LSM snapshots.

use crate::ds::{FlatMap, FlatSet};
use crate::extract::{ExtractedValue, PathTrie, extract_fields};
use crate::format::{FieldTable, SstableView};
use crate::num::NumberKey;
use crate::query::{AggValue, GroupCount, GroupKey, GroupStats};

use super::agg::StatsAccum;
use super::mvcc::{
    MemSegment, SstSegment, Version, is_doc_visible_at, lookup_doc_raw_in_version,
};
use super::order::{field_key_to_agg, is_field_indexed_in_version};
use super::order_nulls::{collect_all_visible_gids, scalar_to_agg};
use super::query::{ConcurrentQuery, SnapshotQuery};

/// Grouped aggregation builder over a borrowed [`SnapshotQuery`].
#[derive(Debug, Clone)]
pub struct SnapshotGroupBy<'a> {
    pub(super) query: SnapshotQuery<'a>,
    pub(super) group_field: String,
}

impl SnapshotGroupBy<'_> {
    /// Returns document counts per group key (`Value`, `Null`, `Missing`) in
    /// ascending key order.
    pub fn count(&self) -> Vec<GroupCount> {
        let cands = self.query.candidate_set_for_agg();
        compute_group_counts(
            &self.query.snap.version,
            self.query.snap.snap_seq,
            cands.as_ref(),
            &self.group_field,
        )
    }

    /// Returns the top `k` groups ordered by `(count DESC, key ASC)`.
    pub fn top_k(&self, k: usize) -> Vec<GroupCount> {
        if k == 0 {
            return Vec::new();
        }
        let mut counts = self.count();
        counts.sort_unstable_by(|a, b| b.count.cmp(&a.count).then_with(|| a.key.cmp(&b.key)));
        counts.truncate(k);
        counts
    }

    /// Returns per-group `(count, min, max, sum, avg)` statistics over `target_field`.
    pub fn stats(&self, target_field: &str) -> Vec<GroupStats> {
        let cands = self.query.candidate_set_for_agg();
        compute_group_stats(
            &self.query.snap.version,
            self.query.snap.snap_seq,
            cands.as_ref(),
            &self.group_field,
            target_field,
        )
    }

    /// Returns per-group statistics (including `sum`) over numeric `target_field`.
    pub fn sum(&self, target_field: &str) -> Vec<GroupStats> {
        self.stats(target_field)
    }

    /// Returns per-group statistics (including `avg`) over numeric `target_field`.
    pub fn avg(&self, target_field: &str) -> Vec<GroupStats> {
        self.stats(target_field)
    }
}

/// Owned grouped aggregation builder created by [`ConcurrentQuery::group_by`].
#[derive(Debug, Clone)]
pub struct ConcurrentGroupBy {
    pub(super) query: ConcurrentQuery,
    pub(super) group_field: String,
}

impl ConcurrentGroupBy {
    #[inline]
    fn as_snapshot_group_by(&self) -> SnapshotGroupBy<'_> {
        SnapshotGroupBy {
            query: self.query.as_snapshot_query(),
            group_field: self.group_field.clone(),
        }
    }

    /// Returns document counts per group key (`Value`, `Null`, `Missing`) in
    /// ascending key order.
    pub fn count(&self) -> Vec<GroupCount> {
        self.as_snapshot_group_by().count()
    }

    /// Returns the top `k` groups ordered by `(count DESC, key ASC)`.
    pub fn top_k(&self, k: usize) -> Vec<GroupCount> {
        self.as_snapshot_group_by().top_k(k)
    }

    /// Returns per-group `(count, min, max, sum, avg)` statistics over `target_field`.
    pub fn stats(&self, target_field: &str) -> Vec<GroupStats> {
        self.as_snapshot_group_by().stats(target_field)
    }

    /// Returns per-group statistics (including `sum`) over numeric `target_field`.
    pub fn sum(&self, target_field: &str) -> Vec<GroupStats> {
        self.stats(target_field)
    }

    /// Returns per-group statistics (including `avg`) over numeric `target_field`.
    pub fn avg(&self, target_field: &str) -> Vec<GroupStats> {
        self.stats(target_field)
    }
}


// ============================================================================
// Multi-Segment GROUP BY (`count`, `top_k`, `stats`, `sum`, `avg`)
// ============================================================================

fn compute_group_counts(
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    group_field: &str,
) -> Vec<GroupCount> {
    let mut map: FlatMap<GroupKey, usize> = FlatMap::new();

    if is_field_indexed_in_version(ver, group_field) {
        for seg in &ver.sstables {
            accumulate_sst_group_counts(seg, ver, snap_seq, cand_set, group_field, &mut map);
        }
        for seg in &ver.frozen {
            accumulate_mem_group_counts(seg, ver, snap_seq, cand_set, group_field, &mut map);
        }
        ver.active.for_each_non_empty(|_, seg| {
            accumulate_mem_group_counts(seg, ver, snap_seq, cand_set, group_field, &mut map);
        });
    } else {
        let ids = match cand_set {
            Some(cs) => cs.iter().copied().collect(),
            None => collect_all_visible_gids(ver, snap_seq),
        };
        let trie = PathTrie::new(&[group_field]);
        let mut scratch = vec![None];
        for gid in ids {
            let Some(raw) = lookup_doc_raw_in_version(ver, gid) else {
                continue;
            };
            let _ = extract_fields(raw, &trie, &mut scratch);
            for gk in extracted_to_group_keys(scratch[0].take()) {
                *map.entry(gk).or_insert(0) += 1;
            }
        }
    }

    let mut out: Vec<GroupCount> = map
        .into_iter()
        .filter(|&(_, c)| c > 0)
        .map(|(key, count)| GroupCount { key, count })
        .collect();
    out.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    out
}

fn accumulate_sst_group_counts(
    seg: &SstSegment,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    group_field: &str,
    map: &mut FlatMap<GroupKey, usize>,
) {
    let view = seg.index.view();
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

    let Some(table) = view.field_table(group_field) else {
        let mut missing = 0usize;
        for lid in 0..seg.index.doc_count() {
            if keep(lid) {
                missing += 1;
            }
        }
        if missing > 0 {
            *map.entry(GroupKey::Missing).or_insert(0) += missing;
        }
        return;
    };

    let count_run = |doc_ids: crate::format::DocIds<'_>| -> usize {
        doc_ids.iter().filter(|&lid| keep(lid)).count()
    };

    match table {
        FieldTable::Int(t) => t.for_each_key_run(|k, ids| {
            let c = count_run(ids);
            if c > 0 {
                *map.entry(GroupKey::Value(AggValue::Int(k))).or_insert(0) += c;
            }
        }),
        FieldTable::Float(t) => {
            if t.is_mixed() {
                for pos in 0..t.len() {
                    if let (Some(nk), Some(lid)) = (t.key_number_at(pos), t.doc_id_at(pos))
                        && keep(lid)
                    {
                        let av = match nk {
                            NumberKey::Int(i) => AggValue::Int(i),
                            NumberKey::Float(f) => AggValue::Float(f),
                        };
                        *map.entry(GroupKey::Value(av)).or_insert(0) += 1;
                    }
                }
            } else {
                t.for_each_key_run(|k, ids| {
                    let c = count_run(ids);
                    if c > 0 {
                        *map.entry(GroupKey::Value(AggValue::Float(k))).or_insert(0) += c;
                    }
                });
            }
        }
        FieldTable::String(t) => t.for_each_key_run(|s, ids| {
            let c = count_run(ids);
            if c > 0 {
                *map.entry(GroupKey::Value(AggValue::Str(s.to_owned())))
                    .or_insert(0) += c;
            }
        }),
        FieldTable::Bool(t) => t.for_each_key_run(|b, ids| {
            let c = count_run(ids);
            if c > 0 {
                *map.entry(GroupKey::Value(AggValue::Bool(b))).or_insert(0) += c;
            }
        }),
    }

    if table.has_nulls() {
        let nc = table.iter_null_doc_ids().filter(|&id| keep(id)).count();
        if nc > 0 {
            *map.entry(GroupKey::Null).or_insert(0) += nc;
        }
    }
    if !table.presence().is_all_present() {
        let mc = table.iter_missing_doc_ids().filter(|&id| keep(id)).count();
        if mc > 0 {
            *map.entry(GroupKey::Missing).or_insert(0) += mc;
        }
    }
}

fn accumulate_mem_group_counts(
    seg: &MemSegment,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    group_field: &str,
    map: &mut FlatMap<GroupKey, usize>,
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

    for (fk, lid) in seg.table.iter_field_entries(group_field) {
        if keep(lid) {
            *map.entry(GroupKey::Value(field_key_to_agg(fk)))
                .or_insert(0) += 1;
        }
    }

    let mut null_c = 0usize;
    seg.table.for_each_null(group_field, |lid| {
        if keep(lid) {
            null_c += 1;
        }
    });
    if null_c > 0 {
        *map.entry(GroupKey::Null).or_insert(0) += null_c;
    }

    let mut miss_c = 0usize;
    seg.table.for_each_missing(group_field, |lid| {
        if keep(lid) {
            miss_c += 1;
        }
    });
    if miss_c > 0 {
        *map.entry(GroupKey::Missing).or_insert(0) += miss_c;
    }
}

fn compute_group_stats(
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    group_field: &str,
    target_field: &str,
) -> Vec<GroupStats> {
    let mut map: FlatMap<GroupKey, StatsAccum> = FlatMap::new();

    let both_indexed = is_field_indexed_in_version(ver, group_field)
        && is_field_indexed_in_version(ver, target_field);

    if both_indexed {
        // SSTable segments: zero-JSON-materialization column join when scalar group field.
        for seg in &ver.sstables {
            let view = seg.index.view();
            if let (Some(gt), Some(tt)) = (
                view.field_table(group_field),
                view.field_table(target_field),
            ) && !gt.is_multivalue()
            {
                accumulate_sst_group_stats_indexed(
                    seg,
                    &view,
                    gt,
                    tt,
                    ver,
                    snap_seq,
                    cand_set,
                    &mut map,
                );
            } else {
                accumulate_sst_group_stats_extract(
                    seg,
                    ver,
                    snap_seq,
                    cand_set,
                    group_field,
                    target_field,
                    &mut map,
                );
            }
        }

        // Frozen & active MemTable segments: indexed column join when scalar group field.
        for seg in &ver.frozen {
            let cap = seg.effective_doc_count();
            accumulate_mem_group_stats(
                seg,
                cap,
                ver,
                snap_seq,
                cand_set,
                group_field,
                target_field,
                &mut map,
            );
        }
        ver.active.for_each_non_empty(|_, seg| {
            let cap = seg.effective_doc_count();
            accumulate_mem_group_stats(
                seg,
                cap,
                ver,
                snap_seq,
                cand_set,
                group_field,
                target_field,
                &mut map,
            );
        });
    } else {
        let ids = match cand_set {
            Some(cs) => cs.iter().copied().collect(),
            None => collect_all_visible_gids(ver, snap_seq),
        };
        let trie = PathTrie::new(&[group_field, target_field]);
        let mut scratch = vec![None; 2];
        for gid in ids {
            let Some(raw) = lookup_doc_raw_in_version(ver, gid) else {
                continue;
            };
            let _ = extract_fields(raw, &trie, &mut scratch);
            let gkeys = extracted_to_group_keys(scratch[0].take());
            let tval = scratch[1].take();
            for gk in gkeys {
                let acc = map.entry(gk).or_default();
                if let Some(ref tv) = tval {
                    push_extracted_ref_into_stats(acc, tv);
                }
            }
        }
    }

    let mut out: Vec<GroupStats> = map
        .into_iter()
        .map(|(key, acc)| {
            let st = acc.finish();
            GroupStats {
                key,
                count: st.count,
                min: st.min,
                max: st.max,
                sum: st.sum,
                avg: st.avg,
            }
        })
        .collect();
    out.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    out
}

#[allow(clippy::too_many_arguments)]
fn accumulate_sst_group_stats_indexed(
    seg: &SstSegment,
    view: &SstableView<'_>,
    g_table: FieldTable<'_>,
    t_table: FieldTable<'_>,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    out_map: &mut FlatMap<GroupKey, StatsAccum>,
) {
    let doc_count = view.doc_count() as usize;
    if doc_count == 0 {
        return;
    }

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

    // Map each local doc_id to its group key index inside `local_keys`.
    let mut local_keys: Vec<GroupKey> = Vec::new();
    let mut doc_to_group: Vec<u32> = vec![u32::MAX; doc_count];

    let mut assign_run = |gk: GroupKey, ids: crate::format::DocIds<'_>| {
        let mut g_idx: Option<u32> = None;
        for lid in ids.iter() {
            if keep(lid) {
                let idx = *g_idx.get_or_insert_with(|| {
                    let i = local_keys.len() as u32;
                    local_keys.push(gk.clone());
                    i
                });
                doc_to_group[lid as usize] = idx;
            }
        }
    };

    match g_table {
        FieldTable::Int(t) => t.for_each_key_run(|k, ids| {
            assign_run(GroupKey::Value(AggValue::Int(k)), ids);
        }),
        FieldTable::Float(t) => {
            if t.is_mixed() {
                let mut pos = 0usize;
                while pos < t.len() {
                    let Some(nk) = t.key_number_at(pos) else {
                        pos += 1;
                        continue;
                    };
                    let av = match nk {
                        NumberKey::Int(i) => AggValue::Int(i),
                        NumberKey::Float(f) => AggValue::Float(f),
                    };
                    let gk = GroupKey::Value(av);
                    let mut g_idx: Option<u32> = None;
                    while pos < t.len() && t.key_number_at(pos) == Some(nk) {
                        if let Some(lid) = t.doc_id_at(pos)
                            && keep(lid)
                        {
                            let idx = *g_idx.get_or_insert_with(|| {
                                let i = local_keys.len() as u32;
                                local_keys.push(gk.clone());
                                i
                            });
                            doc_to_group[lid as usize] = idx;
                        }
                        pos += 1;
                    }
                }
            } else {
                t.for_each_key_run(|k, ids| {
                    assign_run(GroupKey::Value(AggValue::Float(k)), ids);
                });
            }
        }
        FieldTable::String(t) => t.for_each_key_run(|s, ids| {
            assign_run(GroupKey::Value(AggValue::Str(s.to_owned())), ids);
        }),
        FieldTable::Bool(t) => t.for_each_key_run(|b, ids| {
            assign_run(GroupKey::Value(AggValue::Bool(b)), ids);
        }),
    }

    if g_table.has_nulls() {
        let mut null_idx: Option<u32> = None;
        for lid in g_table.iter_null_doc_ids() {
            if keep(lid) {
                let idx = *null_idx.get_or_insert_with(|| {
                    let i = local_keys.len() as u32;
                    local_keys.push(GroupKey::Null);
                    i
                });
                doc_to_group[lid as usize] = idx;
            }
        }
    }
    if !g_table.presence().is_all_present() {
        let mut miss_idx: Option<u32> = None;
        for lid in g_table.iter_missing_doc_ids() {
            if keep(lid) {
                let idx = *miss_idx.get_or_insert_with(|| {
                    let i = local_keys.len() as u32;
                    local_keys.push(GroupKey::Missing);
                    i
                });
                doc_to_group[lid as usize] = idx;
            }
        }
    }

    if local_keys.is_empty() {
        return;
    }

    let mut local_accs: Vec<StatsAccum> = (0..local_keys.len())
        .map(|_| StatsAccum::default())
        .collect();

    match t_table {
        FieldTable::Int(t) => {
            for (k, lid) in t.iter() {
                let gi = doc_to_group[lid as usize];
                if gi != u32::MAX {
                    local_accs[gi as usize].push_int(k);
                }
            }
        }
        FieldTable::Float(t) => {
            if t.is_mixed() {
                for pos in 0..t.non_nan_len() {
                    if let (Some(nk), Some(lid)) = (t.key_number_at(pos), t.doc_id_at(pos)) {
                        let gi = doc_to_group[lid as usize];
                        if gi != u32::MAX {
                            match nk {
                                NumberKey::Int(i) => local_accs[gi as usize].push_int(i),
                                NumberKey::Float(f) if !f.is_nan() => {
                                    local_accs[gi as usize].push_float(f);
                                }
                                _ => {}
                            }
                        }
                    }
                }
            } else {
                for (k, lid) in t.iter() {
                    if !k.is_nan() {
                        let gi = doc_to_group[lid as usize];
                        if gi != u32::MAX {
                            local_accs[gi as usize].push_float(k);
                        }
                    }
                }
            }
        }
        FieldTable::String(t) => {
            for (s, lid) in t.iter() {
                let gi = doc_to_group[lid as usize];
                if gi != u32::MAX {
                    local_accs[gi as usize].push(AggValue::Str(s.to_owned()));
                }
            }
        }
        FieldTable::Bool(t) => {
            for (b, lid) in t.iter() {
                let gi = doc_to_group[lid as usize];
                if gi != u32::MAX {
                    local_accs[gi as usize].push(AggValue::Bool(b));
                }
            }
        }
    }

    for (gk, lacc) in local_keys.into_iter().zip(local_accs) {
        merge_stats_accum(out_map.entry(gk).or_default(), lacc);
    }
}

fn accumulate_sst_group_stats_extract(
    seg: &SstSegment,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    group_field: &str,
    target_field: &str,
    map: &mut FlatMap<GroupKey, StatsAccum>,
) {
    let trie = PathTrie::new(&[group_field, target_field]);
    let mut scratch = vec![None; 2];
    for lid in 0..seg.index.doc_count() {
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
        let Some(raw) = seg.index.doc_raw(lid) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        let gkeys = extracted_to_group_keys(scratch[0].take());
        let tval = scratch[1].take();
        for gk in gkeys {
            let acc = map.entry(gk).or_default();
            if let Some(ref tv) = tval {
                push_extracted_ref_into_stats(acc, tv);
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn accumulate_mem_group_stats(
    seg: &MemSegment,
    cap: u32,
    ver: &Version,
    snap_seq: u64,
    cand_set: Option<&FlatSet<u64>>,
    group_field: &str,
    target_field: &str,
    out_map: &mut FlatMap<GroupKey, StatsAccum>,
) {
    if cap == 0 {
        return;
    }
    let keep = |lid: u32| -> bool {
        if lid >= cap {
            return false;
        }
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

    if !seg.table.field_is_multivalue(group_field) {
        let mut local_keys: Vec<GroupKey> = Vec::new();
        let mut doc_to_group: Vec<u32> = vec![u32::MAX; cap as usize];
        let mut key_to_idx: FlatMap<GroupKey, u32> = FlatMap::new();

        for (fk, lid) in seg.table.iter_field_entries(group_field) {
            if keep(lid) {
                let gk = GroupKey::Value(field_key_to_agg(fk));
                let gi = *key_to_idx.entry(gk.clone()).or_insert_with(|| {
                    let i = local_keys.len() as u32;
                    local_keys.push(gk);
                    i
                });
                doc_to_group[lid as usize] = gi;
            }
        }
        let mut null_idx: Option<u32> = None;
        seg.table.for_each_null(group_field, |lid| {
            if keep(lid) {
                let gi = *null_idx.get_or_insert_with(|| {
                    let i = local_keys.len() as u32;
                    local_keys.push(GroupKey::Null);
                    i
                });
                doc_to_group[lid as usize] = gi;
            }
        });
        let mut miss_idx: Option<u32> = None;
        seg.table.for_each_missing(group_field, |lid| {
            if keep(lid) {
                let gi = *miss_idx.get_or_insert_with(|| {
                    let i = local_keys.len() as u32;
                    local_keys.push(GroupKey::Missing);
                    i
                });
                doc_to_group[lid as usize] = gi;
            }
        });
        if local_keys.is_empty() {
            return;
        }
        let mut local_accs: Vec<StatsAccum> = (0..local_keys.len())
            .map(|_| StatsAccum::default())
            .collect();
        for (fk, lid) in seg.table.iter_field_entries(target_field) {
            if lid < cap {
                let gi = doc_to_group[lid as usize];
                if gi != u32::MAX {
                    local_accs[gi as usize].push(field_key_to_agg(fk));
                }
            }
        }
        for (gk, lacc) in local_keys.into_iter().zip(local_accs) {
            merge_stats_accum(out_map.entry(gk).or_default(), lacc);
        }
        return;
    }

    // Fallback for multi-value group field in MemTable.
    let trie = PathTrie::new(&[group_field, target_field]);
    let mut scratch = vec![None; 2];
    for lid in 0..cap {
        if !keep(lid) {
            continue;
        }
        let Some(raw) = seg.table.doc_raw_including_deleted(lid) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        let gkeys = extracted_to_group_keys(scratch[0].take());
        let tval = scratch[1].take();
        for gk in gkeys {
            let acc = out_map.entry(gk).or_default();
            if let Some(ref tv) = tval {
                push_extracted_ref_into_stats(acc, tv);
            }
        }
    }
}

fn merge_stats_accum(dst: &mut StatsAccum, src: StatsAccum) {
    if src.count == 0 {
        return;
    }
    dst.count += src.count;
    if src.has_int_sum {
        dst.has_int_sum = true;
        dst.int_sum += src.int_sum;
    }
    if src.has_float_sum {
        dst.has_float_sum = true;
        dst.float_sum += src.float_sum;
    }
    if let Some(m) = src.min
        && dst.min.as_ref().is_none_or(|cur| m < *cur)
    {
        dst.min = Some(m);
    }
    if let Some(m) = src.max
        && dst.max.as_ref().is_none_or(|cur| m > *cur)
    {
        dst.max = Some(m);
    }
}

fn extracted_to_group_keys(val: Option<ExtractedValue<'_>>) -> Vec<GroupKey> {
    match val {
        None => vec![GroupKey::Missing],
        Some(ExtractedValue::Null) => vec![GroupKey::Null],
        Some(ExtractedValue::Int(i)) => vec![GroupKey::Value(AggValue::Int(i))],
        Some(ExtractedValue::Float(f)) => vec![GroupKey::Value(AggValue::Float(f))],
        Some(ExtractedValue::Str(s)) => vec![GroupKey::Value(AggValue::Str(s.into_owned()))],
        Some(ExtractedValue::Bool(b)) => vec![GroupKey::Value(AggValue::Bool(b))],
        Some(ExtractedValue::Array(elems)) => elems
            .into_iter()
            .map(|e| GroupKey::Value(scalar_to_agg(e)))
            .collect(),
    }
}

fn push_extracted_ref_into_stats(acc: &mut StatsAccum, val: &ExtractedValue<'_>) {
    match val {
        ExtractedValue::Int(i) => acc.push_int(*i),
        ExtractedValue::Float(f) => acc.push_float(*f),
        ExtractedValue::Str(s) => acc.push(AggValue::Str(s.as_ref().to_owned())),
        ExtractedValue::Bool(b) => acc.push(AggValue::Bool(*b)),
        ExtractedValue::Array(elems) => {
            for e in elems {
                match e {
                    crate::extract::ScalarValue::Int(i) => acc.push_int(*i),
                    crate::extract::ScalarValue::Float(f) => acc.push_float(*f),
                    crate::extract::ScalarValue::Str(s) => {
                        acc.push(AggValue::Str(s.as_ref().to_owned()))
                    }
                    crate::extract::ScalarValue::Bool(b) => acc.push(AggValue::Bool(*b)),
                }
            }
        }
        ExtractedValue::Null => {}
    }
}
