//! Pushdown aggregations (`min`, `max`, `sum`, `avg`, `stats`) and `GROUP BY`
//! execution for static [`crate::Index`] queries.
//!
//! All indexed aggregations and `GROUP BY` runs execute directly over the flat
//! `JIDX0004` SSTable columns (`for_each_key_run`, `min_key`, `max_key`,
//! `sum_all_i128`, `sum_all`, and `PresenceView`) with **zero JSON parsing or
//! document materialization**, falling back to `PathTrie` extraction only for
//! unindexed fields.

use std::cmp::Ordering;

use crate::ds::FlatMap;
use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields};
use crate::format::{FieldTable, SstableView};
use crate::num::NumberKey;
use crate::set_ops::DocBitset;

use super::composite::composite_order_pushdown_match;
use super::types::{AggValue, FieldStats, GroupCount, GroupKey, GroupStats};

#[inline]
fn number_key_to_agg(k: NumberKey) -> AggValue {
    match k {
        NumberKey::Int(i) => AggValue::Int(i),
        NumberKey::Float(f) => AggValue::Float(f),
    }
}
use super::eval::{MatchSet, for_each_and_slices, for_each_rank_filter};
use super::exec::Query;
use super::order::OrderTarget;
use super::types::{OrderPlan, OrderStrategy, QueryPlan};

/// Running accumulator for computing `(count, min, max, sum, avg)`.
#[derive(Debug, Default)]
struct StatsAccum {
    count: usize,
    min: Option<AggValue>,
    max: Option<AggValue>,
    int_sum: i128,
    has_int_sum: bool,
    float_sum: f64,
    has_float_sum: bool,
}

impl StatsAccum {
    #[inline]
    fn push(&mut self, val: AggValue) {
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

    fn finish(self) -> FieldStats {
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

/// Computes `(count, min, max, sum, avg)` over `matched_bitset` (or all docs if
/// `matched_bitset` is `None`) for `field` without materializing JSON when indexed.
pub(crate) fn compute_field_stats(
    view: &SstableView<'_>,
    matched_bitset: Option<&DocBitset>,
    matched_all_ids: impl FnOnce() -> Vec<u32>,
    field: &str,
) -> FieldStats {
    if let Some(table) = view.field_table(field) {
        return compute_indexed_stats(table, matched_bitset);
    }
    let ids = matched_all_ids();
    compute_unindexed_stats(view, &ids, field)
}

/// Fast $O(1)$ / single-pass indexed `min` over `field`.
pub(crate) fn compute_field_min(
    view: &SstableView<'_>,
    matched_bitset: Option<&DocBitset>,
    matched_all_ids: impl FnOnce() -> Vec<u32>,
    field: &str,
) -> Option<AggValue> {
    if let Some(table) = view.field_table(field) {
        if matched_bitset.is_none() {
            return match table {
                FieldTable::Int(t) => t.min_key().map(AggValue::Int),
                FieldTable::Float(t) => t.min_number_key().map(number_key_to_agg),
                FieldTable::String(t) => t.min_key().map(|s| AggValue::Str(s.to_owned())),
                FieldTable::Bool(t) => t.min_key().map(AggValue::Bool),
            };
        }
        let mask = matched_bitset.unwrap();
        return match table {
            FieldTable::Int(t) => t
                .iter()
                .find(|&(_, id)| mask.contains(id))
                .map(|(k, _)| AggValue::Int(k)),
            FieldTable::Float(t) => t
                .iter_numbers()
                .find(|&(_, id)| mask.contains(id))
                .map(|(k, _)| number_key_to_agg(k)),
            FieldTable::String(t) => t
                .iter()
                .find(|&(_, id)| mask.contains(id))
                .map(|(s, _)| AggValue::Str(s.to_owned())),
            FieldTable::Bool(t) => t
                .iter()
                .find(|&(_, id)| mask.contains(id))
                .map(|(b, _)| AggValue::Bool(b)),
        };
    }
    compute_unindexed_stats(view, &matched_all_ids(), field).min
}

/// Fast $O(1)$ / single-pass indexed `max` over `field`.
pub(crate) fn compute_field_max(
    view: &SstableView<'_>,
    matched_bitset: Option<&DocBitset>,
    matched_all_ids: impl FnOnce() -> Vec<u32>,
    field: &str,
) -> Option<AggValue> {
    if let Some(table) = view.field_table(field) {
        if matched_bitset.is_none() {
            return match table {
                FieldTable::Int(t) => t.max_key().map(AggValue::Int),
                FieldTable::Float(t) => t.max_number_key().map(number_key_to_agg),
                FieldTable::String(t) => t.max_key().map(|s| AggValue::Str(s.to_owned())),
                FieldTable::Bool(t) => t.max_key().map(AggValue::Bool),
            };
        }
        let mask = matched_bitset.unwrap();
        return match table {
            FieldTable::Int(t) => t
                .iter()
                .rev()
                .find(|&(_, id)| mask.contains(id))
                .map(|(k, _)| AggValue::Int(k)),
            FieldTable::Float(t) => t
                .iter_numbers()
                .rev()
                .find(|&(_, id)| mask.contains(id))
                .map(|(k, _)| number_key_to_agg(k)),
            FieldTable::String(t) => t
                .iter()
                .rev()
                .find(|&(_, id)| mask.contains(id))
                .map(|(s, _)| AggValue::Str(s.to_owned())),
            FieldTable::Bool(t) => t
                .iter()
                .rev()
                .find(|&(_, id)| mask.contains(id))
                .map(|(b, _)| AggValue::Bool(b)),
        };
    }
    compute_unindexed_stats(view, &matched_all_ids(), field).max
}

fn compute_indexed_stats(table: FieldTable<'_>, mask: Option<&DocBitset>) -> FieldStats {
    if mask.is_none() {
        return match table {
            FieldTable::Int(t) => {
                let count = t.len();
                if count == 0 {
                    return StatsAccum::default().finish();
                }
                let sum = t.sum_all_i128() as f64;
                FieldStats {
                    count,
                    min: t.min_key().map(AggValue::Int),
                    max: t.max_key().map(AggValue::Int),
                    sum: Some(sum),
                    avg: Some(sum / count as f64),
                }
            }
            FieldTable::Float(t) => {
                let count = t.len();
                if count == 0 {
                    return StatsAccum::default().finish();
                }
                let sum = t.sum_all();
                FieldStats {
                    count,
                    min: t.min_number_key().map(number_key_to_agg),
                    max: t.max_number_key().map(number_key_to_agg),
                    sum: Some(sum),
                    avg: Some(sum / count as f64),
                }
            }
            FieldTable::String(t) => FieldStats {
                count: t.len(),
                min: t.min_key().map(|s| AggValue::Str(s.to_owned())),
                max: t.max_key().map(|s| AggValue::Str(s.to_owned())),
                sum: None,
                avg: None,
            },
            FieldTable::Bool(t) => FieldStats {
                count: t.len(),
                min: t.min_key().map(AggValue::Bool),
                max: t.max_key().map(AggValue::Bool),
                sum: None,
                avg: None,
            },
        };
    }

    let mask = mask.unwrap();
    let mut acc = StatsAccum::default();
    match table {
        FieldTable::Int(t) => {
            for (k, id) in t.iter() {
                if mask.contains(id) {
                    acc.push(AggValue::Int(k));
                }
            }
        }
        FieldTable::Float(t) => {
            for (k, id) in t.iter_numbers() {
                if mask.contains(id) {
                    acc.push(number_key_to_agg(k));
                }
            }
        }
        FieldTable::String(t) => {
            let mut min_s: Option<&str> = None;
            let mut max_s: Option<&str> = None;
            for (s, id) in t.iter() {
                if mask.contains(id) {
                    acc.count += 1;
                    if min_s.is_none() {
                        min_s = Some(s);
                    }
                    max_s = Some(s);
                }
            }
            acc.min = min_s.map(|s| AggValue::Str(s.to_owned()));
            acc.max = max_s.map(|s| AggValue::Str(s.to_owned()));
        }
        FieldTable::Bool(t) => {
            for (b, id) in t.iter() {
                if mask.contains(id) {
                    acc.push(AggValue::Bool(b));
                }
            }
        }
    }
    acc.finish()
}

fn compute_unindexed_stats(view: &SstableView<'_>, ids: &[u32], field: &str) -> FieldStats {
    let trie = PathTrie::new(&[field]);
    let mut scratch = vec![None];
    let mut acc = StatsAccum::default();

    for &id in ids {
        if let Some(raw) = view.doc_bytes(id) {
            let _ = extract_fields(raw, &trie, &mut scratch);
            if let Some(val) = scratch[0].take() {
                push_extracted_into_stats(&mut acc, val);
            }
        }
    }
    acc.finish()
}

fn push_extracted_into_stats(acc: &mut StatsAccum, val: ExtractedValue<'_>) {
    match val {
        ExtractedValue::Int(i) => acc.push(AggValue::Int(i)),
        ExtractedValue::Float(f) => acc.push(AggValue::Float(f)),
        ExtractedValue::Str(s) => acc.push(AggValue::Str(s.into_owned())),
        ExtractedValue::Bool(b) => acc.push(AggValue::Bool(b)),
        ExtractedValue::Array(elems) => {
            for e in elems {
                match e {
                    ScalarValue::Int(i) => acc.push(AggValue::Int(i)),
                    ScalarValue::Float(f) => acc.push(AggValue::Float(f)),
                    ScalarValue::Str(s) => acc.push(AggValue::Str(s.into_owned())),
                    ScalarValue::Bool(b) => acc.push(AggValue::Bool(b)),
                }
            }
        }
        ExtractedValue::Null => {}
    }
}

/// Computes `GROUP BY group_field` counts with zero-`HashMap` run-length pushdown
/// when `group_field` is indexed, including `GroupKey::Null` and `GroupKey::Missing`
/// buckets whenever present among matching documents.
pub(crate) fn compute_group_counts(
    view: &SstableView<'_>,
    matched_bitset: Option<&DocBitset>,
    matched_all_ids: impl FnOnce() -> Vec<u32>,
    group_field: &str,
) -> Vec<GroupCount> {
    if let Some(table) = view.field_table(group_field) {
        let mut groups = Vec::new();
        let count_run = |doc_ids: crate::format::DocIds<'_>| -> usize {
            match matched_bitset {
                None => doc_ids.len(),
                Some(mask) => doc_ids.iter().filter(|&id| mask.contains(id)).count(),
            }
        };
        match table {
            FieldTable::Int(t) => t.for_each_key_run(|k, ids| {
                let c = count_run(ids);
                if c > 0 {
                    groups.push(GroupCount {
                        key: GroupKey::Value(AggValue::Int(k)),
                        count: c,
                    });
                }
            }),
            FieldTable::Float(t) => t.for_each_number_key_run(|k, ids| {
                let c = count_run(ids);
                if c > 0 {
                    groups.push(GroupCount {
                        key: GroupKey::Value(number_key_to_agg(k)),
                        count: c,
                    });
                }
            }),
            FieldTable::String(t) => t.for_each_key_run(|s, ids| {
                let c = count_run(ids);
                if c > 0 {
                    groups.push(GroupCount {
                        key: GroupKey::Value(AggValue::Str(s.to_owned())),
                        count: c,
                    });
                }
            }),
            FieldTable::Bool(t) => t.for_each_key_run(|b, ids| {
                let c = count_run(ids);
                if c > 0 {
                    groups.push(GroupCount {
                        key: GroupKey::Value(AggValue::Bool(b)),
                        count: c,
                    });
                }
            }),
        }

        let null_count = match matched_bitset {
            None => table.null_doc_count(),
            Some(mask) => table
                .iter_null_doc_ids()
                .filter(|&id| mask.contains(id))
                .count(),
        };
        if null_count > 0 {
            groups.push(GroupCount {
                key: GroupKey::Null,
                count: null_count,
            });
        }

        let missing_count = match matched_bitset {
            None => table.missing_doc_count(),
            Some(mask) => table
                .iter_missing_doc_ids()
                .filter(|&id| mask.contains(id))
                .count(),
        };
        if missing_count > 0 {
            groups.push(GroupCount {
                key: GroupKey::Missing,
                count: missing_count,
            });
        }
        return groups;
    }

    // Fallback for unindexed group field.
    let ids = matched_all_ids();
    let trie = PathTrie::new(&[group_field]);
    let mut scratch = vec![None];
    let mut map: FlatMap<GroupKey, usize> = FlatMap::new();
    for &id in &ids {
        let Some(raw) = view.doc_bytes(id) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        for gk in extracted_to_group_keys(scratch[0].take()) {
            *map.entry(gk).or_insert(0) += 1;
        }
    }
    let mut out: Vec<GroupCount> = map
        .into_iter()
        .map(|(key, count)| GroupCount { key, count })
        .collect();
    out.sort_unstable_by(|a, b| a.key.cmp(&b.key));
    out
}

/// Computes top-`k` groups ordered by `(count DESC, key ASC)`.
pub(crate) fn compute_group_top_k(
    view: &SstableView<'_>,
    matched_bitset: Option<&DocBitset>,
    matched_all_ids: impl FnOnce() -> Vec<u32>,
    group_field: &str,
    k: usize,
) -> Vec<GroupCount> {
    if k == 0 {
        return Vec::new();
    }
    let mut counts = compute_group_counts(view, matched_bitset, matched_all_ids, group_field);
    counts.sort_unstable_by(|a, b| {
        b.count
            .cmp(&a.count)
            .then_with(|| a.key.cmp(&b.key))
    });
    counts.truncate(k);
    counts
}

/// Computes per-group summary statistics (`count`, `min`, `max`, `sum`, `avg`)
/// over `target_field` grouped by `group_field`.
///
/// Uses a zero-JSON-materialization column join whenever both `group_field` and
/// `target_field` are indexed in the SSTable.
pub(crate) fn compute_group_stats(
    view: &SstableView<'_>,
    matched_bitset: Option<&DocBitset>,
    matched_all_ids: impl FnOnce() -> Vec<u32>,
    group_field: &str,
    target_field: &str,
) -> Vec<GroupStats> {
    if let (Some(g_table), Some(t_table)) = (
        view.field_table(group_field),
        view.field_table(target_field),
    ) && !g_table.is_multivalue()
    {
        return compute_indexed_group_stats(view.doc_count(), g_table, t_table, matched_bitset);
    }

    // General path (handles unindexed fields or multi-valued group fields).
    let ids = matched_all_ids();
    let same_field = group_field == target_field;
    let paths: Vec<&str> = if same_field {
        vec![group_field]
    } else {
        vec![group_field, target_field]
    };
    let trie = PathTrie::new(&paths);
    let mut scratch = vec![None; paths.len()];
    let mut map: FlatMap<GroupKey, StatsAccum> = FlatMap::new();

    for &id in &ids {
        let Some(raw) = view.doc_bytes(id) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        let g_val = scratch[0].take();
        let t_val = if same_field {
            g_val.clone()
        } else {
            scratch[1].take()
        };
        let gkeys = extracted_to_group_keys(g_val);
        for gk in gkeys {
            let entry = map.entry(gk).or_default();
            if let Some(tv) = t_val.clone() {
                push_extracted_into_stats(entry, tv);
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

/// Zero-JSON-materialization indexed `GROUP BY` + target aggregation join.
fn compute_indexed_group_stats(
    doc_count: u32,
    g_table: FieldTable<'_>,
    t_table: FieldTable<'_>,
    mask: Option<&DocBitset>,
) -> Vec<GroupStats> {
    const UNASSIGNED: u32 = u32::MAX;
    let mut doc_to_group = vec![UNASSIGNED; doc_count as usize];
    let mut keys: Vec<GroupKey> = Vec::new();

    let mut assign_run = |key: GroupKey, doc_ids: crate::format::DocIds<'_>| {
        let gid = keys.len() as u32;
        let mut any = false;
        for id in doc_ids.iter() {
            if mask.is_none_or(|m| m.contains(id))
                && let Some(slot) = doc_to_group.get_mut(id as usize)
            {
                *slot = gid;
                any = true;
            }
        }
        if any {
            keys.push(key);
        }
    };

    match g_table {
        FieldTable::Int(t) => t.for_each_key_run(|k, ids| {
            assign_run(GroupKey::Value(AggValue::Int(k)), ids);
        }),
        FieldTable::Float(t) => t.for_each_number_key_run(|k, ids| {
            assign_run(GroupKey::Value(number_key_to_agg(k)), ids);
        }),
        FieldTable::String(t) => t.for_each_key_run(|s, ids| {
            assign_run(GroupKey::Value(AggValue::Str(s.to_owned())), ids);
        }),
        FieldTable::Bool(t) => t.for_each_key_run(|b, ids| {
            assign_run(GroupKey::Value(AggValue::Bool(b)), ids);
        }),
    }

    // Assign NULL and MISSING group buckets.
    let null_gid = keys.len() as u32;
    let mut any_null = false;
    for id in g_table.iter_null_doc_ids() {
        if mask.is_none_or(|m| m.contains(id))
            && let Some(slot) = doc_to_group.get_mut(id as usize)
        {
            *slot = null_gid;
            any_null = true;
        }
    }
    if any_null {
        keys.push(GroupKey::Null);
    }

    let miss_gid = keys.len() as u32;
    let mut any_miss = false;
    for id in g_table.iter_missing_doc_ids() {
        if mask.is_none_or(|m| m.contains(id))
            && let Some(slot) = doc_to_group.get_mut(id as usize)
        {
            *slot = miss_gid;
            any_miss = true;
        }
    }
    if any_miss {
        keys.push(GroupKey::Missing);
    }

    let mut accums: Vec<StatsAccum> = (0..keys.len()).map(|_| StatsAccum::default()).collect();

    match t_table {
        FieldTable::Int(t) => {
            for (k, id) in t.iter() {
                if let Some(&gid) = doc_to_group.get(id as usize)
                    && gid != UNASSIGNED
                {
                    accums[gid as usize].push(AggValue::Int(k));
                }
            }
        }
        FieldTable::Float(t) => {
            for (k, id) in t.iter_numbers() {
                if let Some(&gid) = doc_to_group.get(id as usize)
                    && gid != UNASSIGNED
                {
                    accums[gid as usize].push(number_key_to_agg(k));
                }
            }
        }
        FieldTable::String(t) => {
            for (s, id) in t.iter() {
                if let Some(&gid) = doc_to_group.get(id as usize)
                    && gid != UNASSIGNED
                {
                    accums[gid as usize].push(AggValue::Str(s.to_owned()));
                }
            }
        }
        FieldTable::Bool(t) => {
            for (b, id) in t.iter() {
                if let Some(&gid) = doc_to_group.get(id as usize)
                    && gid != UNASSIGNED
                {
                    accums[gid as usize].push(AggValue::Bool(b));
                }
            }
        }
    }

    keys.into_iter()
        .zip(accums)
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
        .collect()
}

fn extracted_to_group_keys(val: Option<ExtractedValue<'_>>) -> Vec<GroupKey> {
    match val {
        None => vec![GroupKey::Missing],
        Some(ExtractedValue::Null) => vec![GroupKey::Null],
        Some(ExtractedValue::Int(i)) => vec![GroupKey::Value(AggValue::Int(i))],
        Some(ExtractedValue::Float(f)) => vec![GroupKey::Value(AggValue::Float(f))],
        Some(ExtractedValue::Str(s)) => vec![GroupKey::Value(AggValue::Str(s.into_owned()))],
        Some(ExtractedValue::Bool(b)) => vec![GroupKey::Value(AggValue::Bool(b))],
        Some(ExtractedValue::Array(elems)) => {
            let mut out: Vec<GroupKey> = elems
                .into_iter()
                .map(|e| match e {
                    ScalarValue::Int(i) => GroupKey::Value(AggValue::Int(i)),
                    ScalarValue::Float(f) => GroupKey::Value(AggValue::Float(f)),
                    ScalarValue::Str(s) => GroupKey::Value(AggValue::Str(s.into_owned())),
                    ScalarValue::Bool(b) => GroupKey::Value(AggValue::Bool(b)),
                })
                .collect();
            out.sort_unstable();
            out.dedup();
            out
        }
    }
}

/// Helper comparator ensuring deterministic `(key <dir>, doc_id ASC)` tie-breaking
/// when sorting unindexed dynamic keys.
#[inline]
#[allow(dead_code)]
pub(crate) fn cmp_opt_agg(a: &Option<AggValue>, b: &Option<AggValue>, order: super::Order) -> Ordering {
    match (a, b) {
        (Some(x), Some(y)) => match order {
            super::Order::Asc => x.cmp(y),
            super::Order::Desc => y.cmp(x),
        },
        (Some(_), None) => Ordering::Less,
        (None, Some(_)) => Ordering::Greater,
        (None, None) => Ordering::Equal,
    }
}

impl<'a> Query<'a> {
    // ------------------------------------------------------------------------
    // Pushdown Aggregations & GROUP BY (zero JSON materialization on indexed fields)
    // ------------------------------------------------------------------------

    /// Returns the minimum value of `field` across matching documents.
    pub fn min(&self, field: &str) -> Option<AggValue> {
        let mask = self.build_agg_bitset();
        compute_field_min(&self.view, mask.as_ref(), || self.all_unpaginated_doc_ids(), field)
    }

    /// Returns the maximum value of `field` across matching documents.
    pub fn max(&self, field: &str) -> Option<AggValue> {
        let mask = self.build_agg_bitset();
        compute_field_max(&self.view, mask.as_ref(), || self.all_unpaginated_doc_ids(), field)
    }

    /// Returns the numeric sum of `field` across matching documents (`None` if
    /// no numeric values match).
    pub fn sum(&self, field: &str) -> Option<f64> {
        self.stats(field).sum
    }

    /// Returns the arithmetic mean of `field` across matching documents.
    pub fn avg(&self, field: &str) -> Option<f64> {
        self.stats(field).avg
    }

    /// Returns `(count, min, max, sum, avg)` summary statistics for `field`.
    pub fn stats(&self, field: &str) -> FieldStats {
        let mask = self.build_agg_bitset();
        compute_field_stats(&self.view, mask.as_ref(), || self.all_unpaginated_doc_ids(), field)
    }

    /// Groups matching documents by `field`, returning a [`GroupByQuery`] supporting
    /// `count()`, `top_k(k)`, `sum(target)`, `avg(target)`, and `stats(target)`.
    pub fn group_by(self, field: &str) -> GroupByQuery<'a> {
        GroupByQuery {
            query: self,
            group_field: field.to_owned(),
        }
    }

    /// Returns a structured [`QueryPlan`] describing every filter strategy,
    /// join/intersection plan, ordering strategy, and pagination setting.
    pub fn explain(&self) -> QueryPlan {
        let steps = self.plan.materialize(&self.view);
        let order = self.order.as_ref().map(|spec| {
            let (field, strategy) = match &spec.target {
                OrderTarget::Indexed(fid) => {
                    let name = self
                        .view
                        .field_meta_by_id(*fid)
                        .map(|m| m.name)
                        .unwrap_or("<unknown>")
                        .to_owned();
                    let strat = if self.page.cursor.is_none()
                        && composite_order_pushdown_match(
                            &self.view,
                            self.composite.as_deref(),
                            &name,
                        )
                        .is_some()
                    {
                        OrderStrategy::CompositeRangeOrderPushdown
                    } else if self.page.cursor.is_some() {
                        OrderStrategy::IndexedKeysetSeek
                    } else if let MatchSet::Slice { field_id, .. } = &self.matches
                        && field_id == fid
                    {
                        OrderStrategy::AlreadyOrdered
                    } else if self
                        .view
                        .field_table_by_id(*fid)
                        .is_some_and(|t| !t.presence().is_all_present())
                    {
                        OrderStrategy::IndexedSparseNullsLast
                    } else {
                        OrderStrategy::IndexedTableScan
                    };
                    (name, strat)
                }
                OrderTarget::Unindexed(name) => {
                    let strat = if self.page.cursor.is_none()
                        && composite_order_pushdown_match(
                            &self.view,
                            self.composite.as_deref(),
                            name,
                        )
                        .is_some()
                    {
                        OrderStrategy::CompositeRangeOrderPushdown
                    } else {
                        OrderStrategy::UnindexedFallback
                    };
                    (name.to_string(), strat)
                }
            };
            OrderPlan {
                field,
                order: spec.order,
                strategy,
            }
        });
        QueryPlan {
            steps,
            order,
            offset: self.page.offset,
            limit: self.page.limit,
            has_cursor: self.page.cursor.is_some(),
            segments: None,
        }
    }

    fn build_agg_bitset(&self) -> Option<DocBitset> {
        if matches!(self.matches, MatchSet::All) {
            return None;
        }
        let mut mask = DocBitset::new(self.view.doc_count());
        self.matches.insert_into_bitset(&self.view, &mut mask);
        Some(mask)
    }

    pub(super) fn all_unpaginated_doc_ids(&self) -> Vec<u32> {
        let doc_count = self.view.doc_count();
        match &self.matches {
            MatchSet::All => (0..doc_count).collect(),
            MatchSet::Slice { ids, .. } => ids.to_vec(),
            MatchSet::TwoSlices { first, second, .. } => {
                let mut v = Vec::with_capacity(first.len() + second.len());
                first.copy_into(&mut v);
                second.copy_into(&mut v);
                v
            }
            MatchSet::RankFilter {
                smaller_ids,
                rank_field_id,
                lo,
                hi,
                ..
            } => {
                let mut v = Vec::with_capacity(smaller_ids.len().min(64));
                for_each_rank_filter(&self.view, *smaller_ids, *rank_field_id, *lo, *hi, |id| {
                    v.push(id);
                });
                v
            }
            MatchSet::AndSlices {
                smaller, larger, ..
            } => {
                let mut v = Vec::with_capacity(smaller.len().min(64));
                for_each_and_slices(*smaller, *larger, doc_count, |id| v.push(id));
                v
            }
            MatchSet::Vec { ids, .. } => ids.clone(),
        }
    }
}

/// Grouped aggregation builder created by [`Query::group_by`].
#[derive(Debug, Clone)]
pub struct GroupByQuery<'a> {
    query: Query<'a>,
    group_field: String,
}

impl GroupByQuery<'_> {
    /// Returns document counts per group key (`Value`, `Null`, `Missing`) in
    /// ascending key order.
    pub fn count(&self) -> Vec<GroupCount> {
        let mask = self.query.build_agg_bitset();
        compute_group_counts(
            &self.query.view,
            mask.as_ref(),
            || self.query.all_unpaginated_doc_ids(),
            &self.group_field,
        )
    }

    /// Returns the top `k` groups ordered by `(count DESC, key ASC)`.
    pub fn top_k(&self, k: usize) -> Vec<GroupCount> {
        let mask = self.query.build_agg_bitset();
        compute_group_top_k(
            &self.query.view,
            mask.as_ref(),
            || self.query.all_unpaginated_doc_ids(),
            &self.group_field,
            k,
        )
    }

    /// Returns per-group `(count, min, max, sum, avg)` statistics over `target_field`.
    pub fn stats(&self, target_field: &str) -> Vec<GroupStats> {
        let mask = self.query.build_agg_bitset();
        compute_group_stats(
            &self.query.view,
            mask.as_ref(),
            || self.query.all_unpaginated_doc_ids(),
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
