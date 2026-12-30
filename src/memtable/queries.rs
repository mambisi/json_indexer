//! Lock-free query verb execution (`EQ`, `NE`, ranges, `LIKE`, `ILIKE`,
//! `CONTAINS`, `IN`, `NOT IN`, `ARRAY_CONTAINS`, `ARRAY_CONTAINS_ALL`, sorted
//! iteration, and `min`/`max`) for [`MemTable`].

use std::cmp::Ordering as CmpOrdering;
use std::sync::atomic::Ordering;

use crate::format::prefix8;
#[cfg(test)]
use crate::num::encode_f64;
use crate::num::{NumberKey, TotalNumber, cmp_int_float};
use crate::query::{Op, QueryValue};
use crate::set_ops::{difference_sorted, intersect_sorted};

use super::skiplist::{SkipList, StringKey};
#[cfg(test)]
use super::store::{FieldDocIdIter, FieldKey};
use super::store::{
    FieldEntryIter, FieldEntryIterInner, KIND_BOOL, KIND_FLOAT, KIND_INT, KIND_STRING,
};
use super::table::MemTable;

impl MemTable {
    fn collect_dedup_if_multivalue(&self, field: &str, mut out: Vec<u32>) -> Vec<u32> {
        if self.field_is_multivalue(field) && out.len() > 1 {
            out.sort_unstable();
            out.dedup();
        }
        out
    }

    /// Lock-free equality query (`field == value`), skipping tombstones.
    #[cfg(test)]
    pub fn eq<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::Eq, value, |id| out.push(id));
        out
    }

    /// Lock-free inequality query (`field != value`) among present non-null docs.
    #[cfg(test)]
    pub fn ne<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::Ne, value, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free strictly-less-than query (`field < value`).
    #[cfg(test)]
    pub fn lt<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::Lt, value, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free strictly-greater-than query (`field > value`).
    #[cfg(test)]
    pub fn gt<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::Gt, value, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free greater-than-or-equal query (`field >= value`).
    #[cfg(test)]
    pub fn gte<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::Gte, value, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free inclusive range query (`low <= field <= high`).
    #[cfg(test)]
    pub fn between<'v1, 'v2>(
        &self,
        field: &str,
        low: impl Into<QueryValue<'v1>>,
        high: impl Into<QueryValue<'v2>>,
    ) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_between(field, low, high, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free case-insensitive glob query (`ILIKE`) with multi-branch ASCII `prefix8` seeks.
    #[cfg(test)]
    pub fn ilike(&self, field: &str, pattern: &str) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::ILike, pattern, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free case-sensitive substring query (`CONTAINS`) via SWAR matching.
    #[cfg(test)]
    pub fn contains(&self, field: &str, needle: &str) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::Contains, needle, |id| out.push(id));
        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free multi-valued array membership query (`ARRAY_CONTAINS`), duplicate-free.
    pub fn array_contains<'v>(&self, field: &str, value: impl Into<QueryValue<'v>>) -> Vec<u32> {
        let mut out = Vec::new();
        self.for_each_field_match(field, Op::ArrayContains, value, |id| out.push(id));
        out
    }

    /// Lock-free multi-valued array containment of ALL `values` (`ARRAY_CONTAINS_ALL`),
    /// returning deduplicated live `local_id`s in ascending order.
    pub fn array_contains_all<'v>(
        &self,
        field: &str,
        values: &[QueryValue<'v>],
    ) -> Vec<u32> {
        if values.is_empty() {
            return self.exists(field);
        }
        let mut acc = self.array_contains(field, values[0].as_borrowed());
        if acc.is_empty() {
            return acc;
        }
        for val in &values[1..] {
            let next = self.array_contains(field, val.as_borrowed());
            if next.is_empty() {
                return Vec::new();
            }
            acc = intersect_sorted(&acc, &next);
            if acc.is_empty() {
                return acc;
            }
        }
        acc
    }

    /// Lock-free `IN` membership query for multiple scalar values, deduplicating keys and doc IDs.
    pub fn in_values<'v>(&self, field: &str, values: &[QueryValue<'v>]) -> Vec<u32> {
        let Some(idx) = self.field_index(field) else {
            return Vec::new();
        };
        if values.is_empty() {
            return Vec::new();
        }
        let col = &self.columns[idx];
        let tombstones = &self.tombstones;
        let mut out = Vec::new();

        match col.kind.load(Ordering::Acquire) {
            KIND_INT => {
                let list = col.int_list.get().expect("int_list initialized");
                let mut keys = extract_sorted_int_targets(values);
                keys.sort_unstable();
                keys.dedup();
                list.for_each_in_sorted_by(&keys, |k, t| k.cmp(t), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            KIND_FLOAT => {
                let list = col.float_list.get().expect("float_list initialized");
                let mut keys = extract_sorted_number_targets(values);
                keys.sort_unstable();
                keys.dedup();
                list.for_each_in_sorted_by(&keys, |k, t| k.cmp(t), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            KIND_BOOL => {
                let list = col.bool_list.get().expect("bool_list initialized");
                let mut keys: Vec<u8> = values
                    .iter()
                    .filter_map(|v| match *v {
                        QueryValue::Bool(b) => Some(u8::from(b)),
                        _ => None,
                    })
                    .collect();
                keys.sort_unstable();
                keys.dedup();
                list.for_each_in_sorted_by(&keys, |k, t| k.cmp(t), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            KIND_STRING => {
                let list = col.string_list.get().expect("string_list initialized");
                let mut keys: Vec<(u64, &str)> = values
                    .iter()
                    .filter_map(|v| match v {
                        QueryValue::Str(s) => {
                            let s = s.as_ref();
                            Some((prefix8(s.as_bytes()), s))
                        }
                        _ => None,
                    })
                    .collect();
                keys.sort_unstable_by(|a, b| {
                    a.0.cmp(&b.0).then_with(|| a.1.as_bytes().cmp(b.1.as_bytes()))
                });
                keys.dedup();
                list.for_each_in_sorted_by(&keys, |k, &(p, s)| k.cmp_str(p, s), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            _ => {}
        }

        self.collect_dedup_if_multivalue(field, out)
    }

    /// Lock-free `NOT IN` complement query among present non-null docs.
    ///
    /// Excludes missing and `null` documents. On multi-valued array fields, excludes
    /// any document whose array contains at least one element in `values`.
    pub fn not_in<'v>(&self, field: &str, values: &[QueryValue<'v>]) -> Vec<u32> {
        let Some(idx) = self.field_index(field) else {
            return Vec::new();
        };
        let col = &self.columns[idx];
        if col.is_multivalue() {
            let present = self.exists(field);
            if values.is_empty() || present.is_empty() {
                return present;
            }
            let mut excluded = self.in_values(field, values);
            excluded.sort_unstable();
            excluded.dedup();
            return difference_sorted(&present, &excluded);
        }

        let tombstones = &self.tombstones;
        let mut out = Vec::new();
        match col.kind.load(Ordering::Acquire) {
            KIND_INT => {
                let list = col.int_list.get().expect("int_list initialized");
                let mut keys = extract_sorted_int_targets(values);
                keys.sort_unstable();
                keys.dedup();
                list.for_each_not_in_sorted_by(&keys, |k, t| k.cmp(t), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            KIND_FLOAT => {
                let list = col.float_list.get().expect("float_list initialized");
                let mut keys = extract_sorted_number_targets(values);
                keys.sort_unstable();
                keys.dedup();
                let pos_inf = TotalNumber(NumberKey::Float(f64::INFINITY));
                list.for_each_not_in_sorted_by(&keys, |k, t| k.cmp(t), |&k, id| {
                    if k <= pos_inf && !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            KIND_BOOL => {
                let list = col.bool_list.get().expect("bool_list initialized");
                let mut keys: Vec<u8> = values
                    .iter()
                    .filter_map(|v| match *v {
                        QueryValue::Bool(b) => Some(u8::from(b)),
                        _ => None,
                    })
                    .collect();
                keys.sort_unstable();
                keys.dedup();
                list.for_each_not_in_sorted_by(&keys, |k, t| k.cmp(t), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            KIND_STRING => {
                let list = col.string_list.get().expect("string_list initialized");
                let mut keys: Vec<(u64, &str)> = values
                    .iter()
                    .filter_map(|v| match v {
                        QueryValue::Str(s) => {
                            let s = s.as_ref();
                            Some((prefix8(s.as_bytes()), s))
                        }
                        _ => None,
                    })
                    .collect();
                keys.sort_unstable_by(|a, b| {
                    a.0.cmp(&b.0).then_with(|| a.1.as_bytes().cmp(b.1.as_bytes()))
                });
                keys.dedup();
                list.for_each_not_in_sorted_by(&keys, |k, &(p, s)| k.cmp_str(p, s), |_, id| {
                    if !tombstones.is_set(id) {
                        out.push(id);
                    }
                });
            }
            _ => {}
        }
        out
    }

    /// Lock-free zero-allocation streaming visitor for any `(field, op, value)`
    /// predicate, invoking `f(local_id)` while skipping tombstoned documents.
    pub fn for_each_field_match<'v>(
        &self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
        mut f: impl FnMut(u32),
    ) {
        let Some(idx) = self.field_index(field) else {
            return;
        };
        let col = &self.columns[idx];
        let val = value.into();
        let tombstones = &self.tombstones;
        let mut emit = |id: u32| {
            if !tombstones.is_set(id) {
                f(id);
            }
        };

        match col.kind.load(Ordering::Acquire) {
            KIND_INT => {
                let list = col.int_list.get().expect("int_list initialized");
                match val {
                    QueryValue::Int(v) => eval_int_op(list, op, v, &mut emit),
                    QueryValue::Float(v) => eval_int_vs_float(list, op, v, &mut emit),
                    _ => {}
                }
            }
            KIND_FLOAT => {
                let list = col.float_list.get().expect("float_list initialized");
                let target = match val {
                    QueryValue::Float(fv) => NumberKey::Float(fv),
                    QueryValue::Int(iv) => NumberKey::Int(iv),
                    _ => return,
                };
                eval_number_op(list, op, target, &mut emit);
            }
            KIND_BOOL => {
                let list = col.bool_list.get().expect("bool_list initialized");
                if let QueryValue::Bool(b) = val {
                    let key = u8::from(b);
                    match op {
                        Op::Eq | Op::ArrayContains => {
                            list.for_each_eq_by(|k| k.cmp(&key), |_, id| emit(id));
                        }
                        Op::Ne => list.for_each_ne_by(|k| k.cmp(&key), |_, id| emit(id)),
                        Op::Lt => list.for_each_lt_by(|k| k.cmp(&key), |_, id| emit(id)),
                        Op::Lte => list.for_each_lte_by(|k| k.cmp(&key), |_, id| emit(id)),
                        Op::Gt => list.for_each_gt_by(|k| k.cmp(&key), |_, id| emit(id)),
                        Op::Gte => list.for_each_gte_by(|k| k.cmp(&key), |_, id| emit(id)),
                        Op::Like | Op::ILike | Op::Contains => {}
                    }
                }
            }
            KIND_STRING => {
                let list = col.string_list.get().expect("string_list initialized");
                if let QueryValue::Str(s) = val {
                    eval_string_op(list, op, s.as_ref(), &mut emit);
                }
            }
            _ => {}
        }
    }

    /// Lock-free zero-allocation streaming visitor for an inclusive range
    /// (`low <= field <= high`), skipping tombstoned documents.
    pub fn for_each_field_between<'v1, 'v2>(
        &self,
        field: &str,
        low: impl Into<QueryValue<'v1>>,
        high: impl Into<QueryValue<'v2>>,
        mut f: impl FnMut(u32),
    ) {
        let Some(idx) = self.field_index(field) else {
            return;
        };
        let col = &self.columns[idx];
        let lo_val = low.into();
        let hi_val = high.into();
        let tombstones = &self.tombstones;
        let mut emit = |id: u32| {
            if !tombstones.is_set(id) {
                f(id);
            }
        };

        match col.kind.load(Ordering::Acquire) {
            KIND_INT => {
                let list = col.int_list.get().expect("int_list initialized");
                match (&lo_val, &hi_val) {
                    (&QueryValue::Int(lo), &QueryValue::Int(hi)) if lo <= hi => {
                        list.for_each_between_by(|k| k.cmp(&lo), |k| k.cmp(&hi), |_, id| emit(id));
                    }
                    (&QueryValue::Int(lo), &QueryValue::Float(hi))
                        if !hi.is_nan() && cmp_int_float(lo, hi) != CmpOrdering::Greater =>
                    {
                        list.for_each_between_by(
                            |k| k.cmp(&lo),
                            |&k| cmp_int_float(k, hi),
                            |_, id| emit(id),
                        );
                    }
                    (&QueryValue::Float(lo), &QueryValue::Int(hi))
                        if !lo.is_nan() && cmp_int_float(hi, lo) != CmpOrdering::Less =>
                    {
                        list.for_each_between_by(
                            |&k| cmp_int_float(k, lo),
                            |k| k.cmp(&hi),
                            |_, id| emit(id),
                        );
                    }
                    (&QueryValue::Float(lo), &QueryValue::Float(hi))
                        if !lo.is_nan() && !hi.is_nan() && lo <= hi =>
                    {
                        list.for_each_between_by(
                            |&k| cmp_int_float(k, lo),
                            |&k| cmp_int_float(k, hi),
                            |_, id| emit(id),
                        );
                    }
                    _ => {}
                }
            }
            KIND_FLOAT => {
                let list = col.float_list.get().expect("float_list initialized");
                let lo = match lo_val {
                    QueryValue::Float(v) if !v.is_nan() => TotalNumber(NumberKey::Float(v)),
                    QueryValue::Int(i) => TotalNumber(NumberKey::Int(i)),
                    _ => return,
                };
                let hi = match hi_val {
                    QueryValue::Float(v) if !v.is_nan() => TotalNumber(NumberKey::Float(v)),
                    QueryValue::Int(i) => TotalNumber(NumberKey::Int(i)),
                    _ => return,
                };
                if lo > hi {
                    return;
                }
                list.for_each_between_by(|k| k.cmp(&lo), |k| k.cmp(&hi), |_, id| emit(id));
            }
            KIND_BOOL => {
                let list = col.bool_list.get().expect("bool_list initialized");
                if let (QueryValue::Bool(lo), QueryValue::Bool(hi)) = (lo_val, hi_val) {
                    let lo_u = u8::from(lo);
                    let hi_u = u8::from(hi);
                    if lo_u <= hi_u {
                        list.for_each_between_by(
                            |k| k.cmp(&lo_u),
                            |k| k.cmp(&hi_u),
                            |_, id| emit(id),
                        );
                    }
                }
            }
            KIND_STRING => {
                let list = col.string_list.get().expect("string_list initialized");
                if let (QueryValue::Str(lo), QueryValue::Str(hi)) = (lo_val, hi_val) {
                    let lo_s = lo.as_ref();
                    let hi_s = hi.as_ref();
                    if lo_s.as_bytes() <= hi_s.as_bytes() {
                        let lo_p8 = prefix8(lo_s.as_bytes());
                        let hi_p8 = prefix8(hi_s.as_bytes());
                        list.for_each_between_by(
                            |k| k.cmp_str(lo_p8, lo_s),
                            |k| k.cmp_str(hi_p8, hi_s),
                            |_, id| emit(id),
                        );
                    }
                }
            }
            _ => {}
        }
    }

    /// Returns a lock-free ascending iterator over live `local_id`s for `field`
    /// in sorted key order (for `ORDER BY`).
    #[cfg(test)]
    pub fn iter_field_doc_ids(&self, field: &str) -> FieldDocIdIter<'_> {
        FieldDocIdIter {
            inner: self.iter_field_entries(field),
        }
    }

    /// Returns a lock-free ascending iterator over live `(FieldKey<'_>, local_id)`
    /// entries for `field` in sorted key order (for cross-segment `ORDER BY`,
    /// keyset pagination, pushdown aggregations, and `GROUP BY`).
    pub fn iter_field_entries(&self, field: &str) -> FieldEntryIter<'_> {
        let Some(idx) = self.field_index(field) else {
            return FieldEntryIter::empty(&self.tombstones);
        };
        let col = &self.columns[idx];
        let inner = match col.kind.load(Ordering::Acquire) {
            KIND_INT => FieldEntryIterInner::Int(col.int_list.get().expect("int_list").iter()),
            KIND_FLOAT => {
                FieldEntryIterInner::Float(col.float_list.get().expect("float_list").iter())
            }
            KIND_BOOL => FieldEntryIterInner::Bool(col.bool_list.get().expect("bool_list").iter()),
            KIND_STRING => {
                FieldEntryIterInner::String(col.string_list.get().expect("string_list").iter())
            }
            _ => FieldEntryIterInner::Empty,
        };
        FieldEntryIter {
            tombstones: &self.tombstones,
            inner,
        }
    }

    /// Returns the smallest live `(FieldKey<'_>, local_id)` entry for `field`.
    #[cfg(test)]
    pub fn min_entry(&self, field: &str) -> Option<(FieldKey<'_>, u32)> {
        self.iter_field_entries(field).next()
    }

    /// Returns the largest live `(FieldKey<'_>, local_id)` entry for `field`.
    ///
    /// Fast-paths in $O(\log N)$ when the SkipList's tail node is live, falling
    /// back to a level-0 scan only if the tail entry is tombstoned.
    #[cfg(test)]
    pub fn max_entry(&self, field: &str) -> Option<(FieldKey<'_>, u32)> {
        let idx = self.field_index(field)?;
        let col = &self.columns[idx];
        let fast = match col.kind.load(Ordering::Acquire) {
            KIND_INT => col
                .int_list
                .get()?
                .max_entry()
                .map(|(&k, id)| (FieldKey::Int(k), id)),
            KIND_FLOAT => col.float_list.get()?.max_entry().map(|(&k, id)| {
                let fk = match k.0 {
                    NumberKey::Int(i) => FieldKey::Int(i),
                    NumberKey::Float(f) => FieldKey::Float(encode_f64(f)),
                };
                (fk, id)
            }),
            KIND_BOOL => col
                .bool_list
                .get()?
                .max_entry()
                .map(|(&k, id)| (FieldKey::Bool(k != 0), id)),
            KIND_STRING => col
                .string_list
                .get()?
                .max_entry()
                .map(|(k, id)| (FieldKey::Str(k.as_str()), id)),
            _ => None,
        };
        if let Some((k, id)) = fast
            && !self.tombstones.is_set(id)
        {
            return Some((k, id));
        }
        self.iter_field_entries(field).last()
    }
}

// ============================================================================
// Typed Predicate Evaluators
// ============================================================================

fn extract_sorted_int_targets(values: &[QueryValue<'_>]) -> Vec<i64> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        match *v {
            QueryValue::Int(i) => out.push(i),
            QueryValue::Float(f) if f.is_finite() => {
                let trunc = f.trunc();
                if f == trunc
                    && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0).contains(&trunc)
                {
                    let candidate = trunc as i64;
                    if cmp_int_float(candidate, f) == CmpOrdering::Equal {
                        out.push(candidate);
                    }
                }
            }
            _ => {}
        }
    }
    out
}

fn extract_sorted_number_targets(values: &[QueryValue<'_>]) -> Vec<TotalNumber> {
    let mut out = Vec::with_capacity(values.len());
    for v in values {
        match *v {
            QueryValue::Float(f) if !f.is_nan() => out.push(TotalNumber(NumberKey::Float(f))),
            QueryValue::Int(i) => out.push(TotalNumber(NumberKey::Int(i))),
            _ => {}
        }
    }
    out
}

fn eval_int_op(list: &SkipList<i64>, op: Op, v: i64, emit: &mut impl FnMut(u32)) {
    match op {
        Op::Eq | Op::ArrayContains => list.for_each_eq_by(|k| k.cmp(&v), |_, id| emit(id)),
        Op::Ne => list.for_each_ne_by(|k| k.cmp(&v), |_, id| emit(id)),
        Op::Lt => list.for_each_lt_by(|k| k.cmp(&v), |_, id| emit(id)),
        Op::Lte => list.for_each_lte_by(|k| k.cmp(&v), |_, id| emit(id)),
        Op::Gt => list.for_each_gt_by(|k| k.cmp(&v), |_, id| emit(id)),
        Op::Gte => list.for_each_gte_by(|k| k.cmp(&v), |_, id| emit(id)),
        Op::Like | Op::ILike | Op::Contains => {}
    }
}

fn eval_int_vs_float(list: &SkipList<i64>, op: Op, v: f64, emit: &mut impl FnMut(u32)) {
    if v.is_nan() {
        return;
    }
    match op {
        Op::Eq | Op::ArrayContains => {
            list.for_each_eq_by(|&k| cmp_int_float(k, v), |_, id| emit(id));
        }
        Op::Ne => list.for_each_ne_by(|&k| cmp_int_float(k, v), |_, id| emit(id)),
        Op::Lt => list.for_each_lt_by(|&k| cmp_int_float(k, v), |_, id| emit(id)),
        Op::Lte => list.for_each_lte_by(|&k| cmp_int_float(k, v), |_, id| emit(id)),
        Op::Gt => list.for_each_gt_by(|&k| cmp_int_float(k, v), |_, id| emit(id)),
        Op::Gte => list.for_each_gte_by(|&k| cmp_int_float(k, v), |_, id| emit(id)),
        Op::Like | Op::ILike | Op::Contains => {}
    }
}

fn eval_number_op(
    list: &SkipList<TotalNumber>,
    op: Op,
    target: NumberKey,
    emit: &mut impl FnMut(u32),
) {
    if matches!(target, NumberKey::Float(f) if f.is_nan()) {
        return;
    }
    let tn = TotalNumber(target);
    let pos_inf = TotalNumber(NumberKey::Float(f64::INFINITY));
    match op {
        Op::Eq | Op::ArrayContains => list.for_each_eq_by(|k| k.cmp(&tn), |_, id| emit(id)),
        Op::Ne => list.for_each_ne_by(
            |k| k.cmp(&tn),
            |&k, id| {
                if k <= pos_inf {
                    emit(id);
                }
            },
        ),
        Op::Lt => list.for_each_lt_by(|k| k.cmp(&tn), |_, id| emit(id)),
        Op::Lte => list.for_each_lte_by(|k| k.cmp(&tn), |_, id| emit(id)),
        Op::Gt => list.for_each_gt_by(
            |k| k.cmp(&tn),
            |&k, id| {
                if k <= pos_inf {
                    emit(id);
                }
            },
        ),
        Op::Gte => list.for_each_gte_by(
            |k| k.cmp(&tn),
            |&k, id| {
                if k <= pos_inf {
                    emit(id);
                }
            },
        ),
        Op::Like | Op::ILike | Op::Contains => {}
    }
}

fn eval_string_op(list: &SkipList<StringKey>, op: Op, target: &str, emit: &mut impl FnMut(u32)) {
    let p8 = prefix8(target.as_bytes());
    match op {
        Op::Eq | Op::ArrayContains => {
            list.for_each_eq_by(|k| k.cmp_str(p8, target), |_, id| emit(id));
        }
        Op::Ne => list.for_each_ne_by(|k| k.cmp_str(p8, target), |_, id| emit(id)),
        Op::Lt => list.for_each_lt_by(|k| k.cmp_str(p8, target), |_, id| emit(id)),
        Op::Lte => list.for_each_lte_by(|k| k.cmp_str(p8, target), |_, id| emit(id)),
        Op::Gt => list.for_each_gt_by(|k| k.cmp_str(p8, target), |_, id| emit(id)),
        Op::Gte => list.for_each_gte_by(|k| k.cmp_str(p8, target), |_, id| emit(id)),
        Op::Like => list.for_each_like(target, |_, id| emit(id)),
        Op::ILike => list.for_each_ilike(target, |_, id| emit(id)),
        Op::Contains => list.for_each_contains(target, |_, id| emit(id)),
    }
}
