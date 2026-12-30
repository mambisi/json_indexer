//! Predicate evaluation, `MatchSet` representations, dense rank-filter
//! intersections, and zero-allocation `EXPLAIN` step recording for static
//! [`crate::Index`] queries.

use std::ops::Range;

use crate::format::{DocIds, FieldId, FieldTable, IntTable, SstableView, StringTable};
use crate::num::NumberKey;
use crate::set_ops::{
    DocBitset, STACK_BITSET_MAX_DOCS, StackBitset,
};

use super::eval_ops::{GlobKind, classify_glob, eval_int_vs_float, eval_ne_table};
use super::types::{Op, PlanStep, PlanStrategy, QueryValue};

/// Zero-allocation inline detail tag converted to a human-readable string only
/// when [`super::Query::explain`] is invoked.
#[derive(Debug, Clone, Copy)]
pub(crate) enum PlanDetail {
    AllDocs,
    Op(Op),
    Between,
    InList(usize),
    NotInList(usize),
    NotOp(Op),
    Exists,
    IsNull,
    IsMissing,
    ArrayContainsAll(usize),
    CompositePrefix(usize),
    CompositeEqRange(usize),
    FullTextAll,
    FullTextAny,
    FullTextPhrase,
    AndCombinator,
    OrCombinator,
}

impl PlanDetail {
    pub(crate) fn describe(self, view: &SstableView<'_>) -> String {
        match self {
            Self::AllDocs => "all documents".to_string(),
            Self::Op(op) => format!("{op}"),
            Self::Between => "BETWEEN".to_string(),
            Self::InList(n) => format!("IN ({n} unique keys)"),
            Self::NotInList(n) => format!("NOT IN ({n} unique keys)"),
            Self::NotOp(op) => format!("NOT ({op})"),
            Self::Exists => "EXISTS (present non-null)".to_string(),
            Self::IsNull => "IS NULL".to_string(),
            Self::IsMissing => "IS MISSING".to_string(),
            Self::ArrayContainsAll(n) => format!("ARRAY_CONTAINS_ALL ({n} keys)"),
            Self::CompositePrefix(idx) => {
                let name = view
                    .composite_table_by_idx(idx)
                    .map_or("<composite>", |c| c.name());
                format!("composite '{name}' prefix scan")
            }
            Self::CompositeEqRange(idx) => {
                let name = view
                    .composite_table_by_idx(idx)
                    .map_or("<composite>", |c| c.name());
                format!("composite '{name}' eq+range scan")
            }
            Self::FullTextAll => "FULLTEXT MATCH_ALL".to_string(),
            Self::FullTextAny => "FULLTEXT MATCH_ANY".to_string(),
            Self::FullTextPhrase => "FULLTEXT MATCH_PHRASE".to_string(),
            Self::AndCombinator => "AND intersection".to_string(),
            Self::OrCombinator => "OR union".to_string(),
        }
    }
}

/// Zero-allocation step record kept inline inside [`super::Query`].
#[derive(Debug, Clone, Copy)]
pub(crate) struct InlinePlanStep {
    pub(crate) op: &'static str,
    pub(crate) field_id: Option<FieldId>,
    pub(crate) strategy: PlanStrategy,
    pub(crate) detail: PlanDetail,
}

/// Compact single-step inline plan log: zero heap allocation for 1-step queries
/// (and compact 32-byte stack footprint inside [`super::Query`]).
#[derive(Debug, Clone)]
pub(crate) struct PlanLog {
    first: InlinePlanStep,
    // Boxed intentionally so cold multi-step chains occupy only 8 bytes on the hot `Query` stack frame.
    #[allow(clippy::box_collection)]
    overflow: Option<Box<Vec<InlinePlanStep>>>,
}

impl PlanLog {
    #[inline]
    pub(crate) const fn one(step: InlinePlanStep) -> Self {
        Self {
            first: step,
            overflow: None,
        }
    }

    #[inline]
    pub(crate) fn push(&mut self, step: InlinePlanStep) {
        self.overflow
            .get_or_insert_with(|| Box::new(Vec::new()))
            .push(step);
    }

    pub(crate) fn materialize(&self, view: &SstableView<'_>) -> Vec<PlanStep> {
        let cap = 1 + self.overflow.as_ref().map_or(0, |v| v.len());
        let mut out = Vec::with_capacity(cap);
        out.push(to_plan_step(self.first, view));
        if let Some(extra) = &self.overflow {
            for &step in extra.iter() {
                out.push(to_plan_step(step, view));
            }
        }
        out
    }
}

fn to_plan_step(step: InlinePlanStep, view: &SstableView<'_>) -> PlanStep {
    PlanStep {
        op: step.op,
        field: step
            .field_id
            .and_then(|id| view.field_meta_by_id(id).map(|m| m.name))
            .map(str::to_owned),
        strategy: step.strategy,
        detail: step.detail.describe(view),
    }
}

/// Internal representation of the current matching document set inside [`super::Query`].
#[derive(Debug, Clone)]
pub(crate) enum MatchSet<'a> {
    /// Matches every document `0..view.doc_count()`.
    All,
    /// Zero-copy contiguous slice of `doc_id`s directly inside one SSTable field table.
    Slice {
        field_id: FieldId,
        ids: DocIds<'a>,
        sorted_by_doc_id: bool,
        rank_range: Option<Range<usize>>,
    },
    /// Zero-copy pair of disjoint slices from one SSTable field table (`NE` index complement).
    TwoSlices {
        field_id: FieldId,
        first: DocIds<'a>,
        second: DocIds<'a>,
    },
    /// Lazy $O(|smaller|)$ `AND` intersection using a dense $O(1)$ inverse rank array.
    RankFilter {
        smaller_ids: DocIds<'a>,
        smaller_field_id: FieldId,
        smaller_sorted_by_doc_id: bool,
        rank_field_id: FieldId,
        lo: usize,
        hi: usize,
    },
    /// Lazy zero-allocation `AND` intersection of two SSTable `DocIds` slices.
    AndSlices {
        smaller: DocIds<'a>,
        larger: DocIds<'a>,
        larger_field_id: FieldId,
        larger_sorted_by_doc_id: bool,
    },
    /// Materialized list of matching `doc_id`s (deduplicated).
    Vec {
        ids: Vec<u32>,
        ordered_by: Option<FieldId>,
        sorted_by_doc_id: bool,
    },
}

impl<'a> MatchSet<'a> {
    #[inline]
    pub(crate) fn empty() -> Self {
        Self::Vec {
            ids: Vec::new(),
            ordered_by: None,
            sorted_by_doc_id: true,
        }
    }

    #[inline]
    pub(crate) fn len(&self, view: &SstableView<'a>) -> usize {
        let doc_count = view.doc_count();
        match self {
            Self::All => doc_count as usize,
            Self::Slice { ids, .. } => ids.len(),
            Self::TwoSlices { first, second, .. } => first.len() + second.len(),
            Self::RankFilter {
                smaller_ids,
                rank_field_id,
                lo,
                hi,
                ..
            } => count_rank_filter(view, *smaller_ids, *rank_field_id, *lo, *hi),
            Self::AndSlices {
                smaller, larger, ..
            } => count_and_slices(*smaller, *larger, doc_count),
            Self::Vec { ids, .. } => ids.len(),
        }
    }

    #[inline]
    pub(crate) fn capacity_hint(&self, doc_count: u32) -> usize {
        match self {
            Self::All => doc_count as usize,
            Self::Slice { ids, .. } => ids.len(),
            Self::TwoSlices { first, second, .. } => first.len() + second.len(),
            Self::RankFilter { smaller_ids, .. } => smaller_ids.len().min(64),
            Self::AndSlices { smaller, .. } => smaller.len().min(64),
            Self::Vec { ids, .. } => ids.len(),
        }
    }

    #[inline]
    pub(crate) fn is_empty(&self, view: &SstableView<'a>) -> bool {
        match self {
            Self::All => view.doc_count() == 0,
            Self::Slice { ids, .. } => ids.is_empty(),
            Self::TwoSlices { first, second, .. } => first.is_empty() && second.is_empty(),
            Self::RankFilter {
                smaller_ids,
                lo,
                hi,
                ..
            } => smaller_ids.is_empty() || lo >= hi || self.len(view) == 0,
            Self::AndSlices {
                smaller, larger, ..
            } => smaller.is_empty() || larger.is_empty() || self.len(view) == 0,
            Self::Vec { ids, .. } => ids.is_empty(),
        }
    }

    #[inline]
    pub(crate) fn is_sorted_by_doc_id(&self) -> bool {
        match self {
            Self::All => true,
            Self::Slice {
                sorted_by_doc_id, ..
            }
            | Self::Vec {
                sorted_by_doc_id, ..
            } => *sorted_by_doc_id,
            Self::TwoSlices { .. } => false,
            Self::RankFilter {
                smaller_sorted_by_doc_id,
                ..
            } => *smaller_sorted_by_doc_id,
            Self::AndSlices {
                larger_sorted_by_doc_id,
                ..
            } => *larger_sorted_by_doc_id,
        }
    }

    pub(crate) fn insert_into_bitset(&self, view: &SstableView<'a>, bitset: &mut DocBitset) {
        match self {
            Self::All => {}
            Self::Slice { ids, .. } => {
                for id in ids.iter() {
                    bitset.insert(id);
                }
            }
            Self::TwoSlices { first, second, .. } => {
                for id in first.iter() {
                    bitset.insert(id);
                }
                for id in second.iter() {
                    bitset.insert(id);
                }
            }
            Self::RankFilter {
                smaller_ids,
                rank_field_id,
                lo,
                hi,
                ..
            } => {
                for_each_rank_filter(view, *smaller_ids, *rank_field_id, *lo, *hi, |id| {
                    bitset.insert(id);
                });
            }
            Self::AndSlices {
                smaller, larger, ..
            } => {
                for_each_and_slices(*smaller, *larger, view.doc_count(), |id| bitset.insert(id));
            }
            Self::Vec { ids, .. } => {
                for &id in ids {
                    bitset.insert(id);
                }
            }
        }
    }

    pub(crate) fn materialize_if_lazy(self, view: &SstableView<'a>) -> Self {
        match self {
            Self::RankFilter {
                smaller_ids,
                smaller_field_id,
                smaller_sorted_by_doc_id,
                rank_field_id,
                lo,
                hi,
            } => {
                let mut ids = Vec::with_capacity(smaller_ids.len().min(64));
                for_each_rank_filter(view, smaller_ids, rank_field_id, lo, hi, |id| ids.push(id));
                Self::Vec {
                    ids,
                    ordered_by: Some(smaller_field_id),
                    sorted_by_doc_id: smaller_sorted_by_doc_id,
                }
            }
            Self::AndSlices {
                smaller,
                larger,
                larger_field_id,
                larger_sorted_by_doc_id,
            } => {
                let mut ids = Vec::with_capacity(smaller.len().min(64));
                for_each_and_slices(smaller, larger, view.doc_count(), |id| ids.push(id));
                Self::Vec {
                    ids,
                    ordered_by: Some(larger_field_id),
                    sorted_by_doc_id: larger_sorted_by_doc_id,
                }
            }
            Self::TwoSlices {
                field_id,
                first,
                second,
            } => {
                let mut ids = Vec::with_capacity(first.len() + second.len());
                first.copy_into(&mut ids);
                second.copy_into(&mut ids);
                Self::Vec {
                    ids,
                    ordered_by: Some(field_id),
                    sorted_by_doc_id: false,
                }
            }
            other => other,
        }
    }

    pub(crate) fn filter_by_bitset(
        &self,
        mask: &mut DocBitset,
        capacity: usize,
    ) -> (Vec<u32>, Option<FieldId>, bool) {
        let mut out = Vec::with_capacity(capacity);
        match self {
            Self::Slice {
                field_id,
                ids,
                sorted_by_doc_id,
                ..
            } => {
                for id in ids.iter() {
                    if mask.remove(id) {
                        out.push(id);
                    }
                }
                (out, Some(*field_id), *sorted_by_doc_id)
            }
            Self::Vec {
                ids,
                ordered_by,
                sorted_by_doc_id,
            } => {
                for &id in ids {
                    if mask.remove(id) {
                        out.push(id);
                    }
                }
                (out, *ordered_by, *sorted_by_doc_id)
            }
            _ => unreachable!("lazy MatchSet materialized before bitset filter"),
        }
    }

    pub(crate) fn insert_into_stack_bitset<const W: usize>(&self, bitset: &mut StackBitset<W>) {
        match self {
            Self::Slice { ids, .. } => {
                for id in ids.iter() {
                    bitset.insert(id);
                }
            }
            Self::Vec { ids, .. } => {
                for &id in ids {
                    bitset.insert(id);
                }
            }
            _ => {}
        }
    }

    pub(crate) fn filter_by_stack_bitset<const W: usize>(
        &self,
        mask: &mut StackBitset<W>,
        capacity: usize,
    ) -> (Vec<u32>, Option<FieldId>, bool) {
        let mut out = Vec::with_capacity(capacity);
        match self {
            Self::Slice {
                field_id,
                ids,
                sorted_by_doc_id,
                ..
            } => {
                for id in ids.iter() {
                    if mask.contains(id) {
                        out.push(id);
                    }
                }
                (out, Some(*field_id), *sorted_by_doc_id)
            }
            Self::Vec {
                ids,
                ordered_by,
                sorted_by_doc_id,
            } => {
                for &id in ids {
                    if mask.remove(id) {
                        out.push(id);
                    }
                }
                (out, *ordered_by, *sorted_by_doc_id)
            }
            _ => unreachable!("lazy MatchSet materialized before stack bitset filter"),
        }
    }

    pub(crate) fn into_sorted_doc_ids(self, view: &SstableView<'a>) -> Vec<u32> {
        let doc_count = view.doc_count();
        match self.materialize_if_lazy(view) {
            Self::All => (0..doc_count).collect(),
            Self::Slice {
                ids,
                sorted_by_doc_id,
                ..
            } => {
                let mut v = ids.to_vec();
                if !sorted_by_doc_id {
                    v.sort_unstable();
                    v.dedup();
                }
                v
            }
            Self::Vec {
                mut ids,
                sorted_by_doc_id,
                ..
            } => {
                if !sorted_by_doc_id {
                    ids.sort_unstable();
                    ids.dedup();
                }
                ids
            }
            _ => unreachable!(),
        }
    }
}

#[inline]
pub(crate) fn has_rank_index(view: &SstableView<'_>, field_id: FieldId) -> bool {
    match view.field_table_by_id(field_id) {
        Some(FieldTable::Int(t)) => t.has_rank_index(),
        Some(FieldTable::Float(t)) => t.has_rank_index(),
        _ => false,
    }
}

/// Evaluates `smaller ∩ larger` (zero-copy SSTable `DocIds`) via stack/heap bitset.
pub(crate) fn for_each_and_slices(
    smaller: DocIds<'_>,
    larger: DocIds<'_>,
    doc_count: u32,
    mut f: impl FnMut(u32),
) {
    if doc_count <= STACK_BITSET_MAX_DOCS {
        let mut words = [0u64; 512];
        for id in smaller.iter() {
            if id < doc_count {
                words[(id as usize) >> 6] |= 1u64 << (id & 63);
            }
        }
        let mut it = larger.iter();
        while it.len() >= 4 {
            let a = it.next().unwrap();
            let b = it.next().unwrap();
            let c = it.next().unwrap();
            let d = it.next().unwrap();
            let ha = (words[((a as usize) >> 6) & 511] >> (a & 63)) & 1;
            let hb = (words[((b as usize) >> 6) & 511] >> (b & 63)) & 1;
            let hc = (words[((c as usize) >> 6) & 511] >> (c & 63)) & 1;
            let hd = (words[((d as usize) >> 6) & 511] >> (d & 63)) & 1;
            if (ha | hb | hc | hd) != 0 {
                if ha != 0 && a < doc_count {
                    f(a);
                }
                if hb != 0 && b < doc_count {
                    f(b);
                }
                if hc != 0 && c < doc_count {
                    f(c);
                }
                if hd != 0 && d < doc_count {
                    f(d);
                }
            }
        }
        for id in it {
            if id < doc_count && ((words[((id as usize) >> 6) & 511] >> (id & 63)) & 1) != 0 {
                f(id);
            }
        }
    } else {
        let mut mask = DocBitset::new(doc_count);
        for id in smaller.iter() {
            mask.insert(id);
        }
        for id in larger.iter() {
            if mask.contains(id) {
                f(id);
            }
        }
    }
}

#[inline(always)]
fn for_each_rank_u16(
    smaller_ids: DocIds<'_>,
    ranks_u16: &[u8],
    lo: usize,
    hi: usize,
    mut f: impl FnMut(u32),
) {
    let ranks = ranks_u16.as_chunks::<2>().0;
    let lo16 = lo as u16;
    let span16 = (hi - lo) as u16;
    let mut it = smaller_ids.iter();
    while it.len() >= 4 {
        let a = it.next().unwrap();
        let b = it.next().unwrap();
        let c = it.next().unwrap();
        let d = it.next().unwrap();
        let ha = ranks
            .get(a as usize)
            .is_some_and(|&raw| u16::from_le_bytes(raw).wrapping_sub(lo16) < span16);
        let hb = ranks
            .get(b as usize)
            .is_some_and(|&raw| u16::from_le_bytes(raw).wrapping_sub(lo16) < span16);
        let hc = ranks
            .get(c as usize)
            .is_some_and(|&raw| u16::from_le_bytes(raw).wrapping_sub(lo16) < span16);
        let hd = ranks
            .get(d as usize)
            .is_some_and(|&raw| u16::from_le_bytes(raw).wrapping_sub(lo16) < span16);
        if ha || hb || hc || hd {
            if ha {
                f(a);
            }
            if hb {
                f(b);
            }
            if hc {
                f(c);
            }
            if hd {
                f(d);
            }
        }
    }
    for id in it {
        if ranks
            .get(id as usize)
            .is_some_and(|&raw| u16::from_le_bytes(raw).wrapping_sub(lo16) < span16)
        {
            f(id);
        }
    }
}

#[inline(always)]
fn for_each_rank_u32(
    smaller_ids: DocIds<'_>,
    ranks_u32: &[u8],
    lo: usize,
    hi: usize,
    mut f: impl FnMut(u32),
) {
    let ranks = ranks_u32.as_chunks::<4>().0;
    let lo32 = lo as u32;
    let span32 = (hi - lo) as u32;
    let mut it = smaller_ids.iter();
    while it.len() >= 4 {
        let a = it.next().unwrap();
        let b = it.next().unwrap();
        let c = it.next().unwrap();
        let d = it.next().unwrap();
        let ha = ranks
            .get(a as usize)
            .is_some_and(|&raw| u32::from_le_bytes(raw).wrapping_sub(lo32) < span32);
        let hb = ranks
            .get(b as usize)
            .is_some_and(|&raw| u32::from_le_bytes(raw).wrapping_sub(lo32) < span32);
        let hc = ranks
            .get(c as usize)
            .is_some_and(|&raw| u32::from_le_bytes(raw).wrapping_sub(lo32) < span32);
        let hd = ranks
            .get(d as usize)
            .is_some_and(|&raw| u32::from_le_bytes(raw).wrapping_sub(lo32) < span32);
        if ha || hb || hc || hd {
            if ha {
                f(a);
            }
            if hb {
                f(b);
            }
            if hc {
                f(c);
            }
            if hd {
                f(d);
            }
        }
    }
    for id in it {
        if ranks
            .get(id as usize)
            .is_some_and(|&raw| u32::from_le_bytes(raw).wrapping_sub(lo32) < span32)
        {
            f(id);
        }
    }
}

/// Evaluates `smaller_ids ∩ rank_field[lo..hi]` in $O(|smaller|)$ time with
/// hoisted `U16`/`U32` rank-array dispatch.
#[inline]
pub(crate) fn for_each_rank_filter(
    view: &SstableView<'_>,
    smaller_ids: DocIds<'_>,
    rank_field_id: FieldId,
    lo: usize,
    hi: usize,
    f: impl FnMut(u32),
) {
    if lo >= hi || smaller_ids.is_empty() {
        return;
    }
    let (entry_count, u16_bytes, u32_bytes) = match view.field_table_by_id(rank_field_id) {
        Some(FieldTable::Int(t)) => (t.len(), t.rank_u16_bytes(), t.rank_u32_bytes()),
        Some(FieldTable::Float(t)) => (t.len(), t.rank_u16_bytes(), t.rank_u32_bytes()),
        _ => return,
    };
    let hi = hi.min(entry_count);
    if lo >= hi {
        return;
    }
    if let Some(ranks_u16) = u16_bytes {
        for_each_rank_u16(smaller_ids, ranks_u16, lo, hi, f);
    } else if let Some(ranks_u32) = u32_bytes {
        for_each_rank_u32(smaller_ids, ranks_u32, lo, hi, f);
    }
}

#[inline]
pub(crate) fn count_rank_filter(
    view: &SstableView<'_>,
    smaller_ids: DocIds<'_>,
    rank_field_id: FieldId,
    lo: usize,
    hi: usize,
) -> usize {
    let mut n = 0usize;
    for_each_rank_filter(view, smaller_ids, rank_field_id, lo, hi, |_| n += 1);
    n
}

#[inline]
pub(crate) fn count_and_slices(smaller: DocIds<'_>, larger: DocIds<'_>, doc_count: u32) -> usize {
    let mut n = 0usize;
    for_each_and_slices(smaller, larger, doc_count, |_| n += 1);
    n
}

/// Evaluates a single `(field_id, op, value)` predicate and returns `(MatchSet, PlanStrategy)`.
#[cold]
#[inline(never)]
fn dedup_multivalue_matches<'a>(view: &SstableView<'a>, ms: MatchSet<'a>) -> MatchSet<'a> {
    let deduped = ms.into_sorted_doc_ids(view);
    MatchSet::Vec {
        ids: deduped,
        ordered_by: None,
        sorted_by_doc_id: true,
    }
}

/// Evaluates `field <op> value` on an indexed `FieldId`, returning the matched
/// [`MatchSet`] and the [`PlanStrategy`] selected.
#[inline]
pub(crate) fn eval_predicate_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
    op: Op,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };

    if op == Op::Ne {
        return eval_ne_table(field_id, table, value);
    }

    let eff_op = if op == Op::ArrayContains { Op::Eq } else { op };
    let strat_override = if op == Op::ArrayContains {
        Some(PlanStrategy::IndexArrayContains)
    } else {
        None
    };

    let (mut ms, mut strat) = match table {
        FieldTable::Int(t) => eval_int_pred(field_id, t, eff_op, value),
        FieldTable::Float(t) => eval_float_pred(field_id, t, eff_op, value),
        FieldTable::Bool(t) => eval_bool_pred(field_id, t, eff_op, value),
        FieldTable::String(t) => eval_string_pred(field_id, t, eff_op, value),
    };

    if let Some(s) = strat_override {
        strat = s;
    }

    // Deduplicate multi-valued range/glob/contains matches so each document
    // appears at most once (Eq / ArrayContains are already deduplicated at build).
    if table.is_multivalue() && eff_op != Op::Eq {
        ms = dedup_multivalue_matches(view, ms);
    }

    (ms, strat)
}

#[inline]
fn eval_int_pred<'a>(
    field_id: FieldId,
    t: IntTable<'a>,
    op: Op,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    match *value {
        QueryValue::Int(v) => {
            let (range, strat) = match op {
                Op::Eq => (t.eq_range(v), PlanStrategy::IndexEq),
                Op::Lt => (t.lt_range(v), PlanStrategy::IndexRange),
                Op::Lte => (t.lte_range(v), PlanStrategy::IndexRange),
                Op::Gt => (t.gt_range(v), PlanStrategy::IndexRange),
                Op::Gte => (t.gte_range(v), PlanStrategy::IndexRange),
                _ => return (MatchSet::empty(), PlanStrategy::Empty),
            };
            (
                MatchSet::Slice {
                    field_id,
                    ids: t.doc_ids().slice(range.clone()),
                    sorted_by_doc_id: op == Op::Eq,
                    rank_range: Some(range),
                },
                strat,
            )
        }
        QueryValue::Float(v) => eval_int_vs_float(field_id, t, op, v),
        _ => (MatchSet::empty(), PlanStrategy::Empty),
    }
}

#[inline]
fn eval_float_pred<'a>(
    field_id: FieldId,
    t: crate::format::FloatTable<'a>,
    op: Op,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    let v = match *value {
        QueryValue::Float(f) => NumberKey::Float(f),
        QueryValue::Int(i) => NumberKey::Int(i),
        _ => return (MatchSet::empty(), PlanStrategy::Empty),
    };
    let (range, strat) = match op {
        Op::Eq => (t.eq_number_range(v), PlanStrategy::IndexEq),
        Op::Lt => (t.lt_number_range(v), PlanStrategy::IndexRange),
        Op::Lte => (t.lte_number_range(v), PlanStrategy::IndexRange),
        Op::Gt => (t.gt_number_range(v), PlanStrategy::IndexRange),
        Op::Gte => (t.gte_number_range(v), PlanStrategy::IndexRange),
        _ => return (MatchSet::empty(), PlanStrategy::Empty),
    };
    (
        MatchSet::Slice {
            field_id,
            ids: t.doc_ids().slice(range.clone()),
            sorted_by_doc_id: op == Op::Eq,
            rank_range: Some(range),
        },
        strat,
    )
}

#[inline]
fn eval_bool_pred<'a>(
    field_id: FieldId,
    t: crate::format::BoolTable<'a>,
    op: Op,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    let QueryValue::Bool(v) = *value else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };
    let (ids, strat) = match op {
        Op::Eq => (t.eq(v), PlanStrategy::IndexEq),
        Op::Lt => (t.lt(v), PlanStrategy::IndexRange),
        Op::Lte => (t.lte(v), PlanStrategy::IndexRange),
        Op::Gt => (t.gt(v), PlanStrategy::IndexRange),
        Op::Gte => (t.gte(v), PlanStrategy::IndexRange),
        _ => return (MatchSet::empty(), PlanStrategy::Empty),
    };
    (
        MatchSet::Slice {
            field_id,
            ids,
            sorted_by_doc_id: op == Op::Eq,
            rank_range: None,
        },
        strat,
    )
}

#[inline]
fn eval_string_pred<'a>(
    field_id: FieldId,
    t: StringTable<'a>,
    op: Op,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    let QueryValue::Str(s) = value else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };
    let s = s.as_ref();
    match op {
        Op::Eq => (
            MatchSet::Slice {
                field_id,
                ids: t.eq(s),
                sorted_by_doc_id: true,
                rank_range: None,
            },
            PlanStrategy::IndexEq,
        ),
        Op::Lt => (
            MatchSet::Slice {
                field_id,
                ids: t.lt(s),
                sorted_by_doc_id: false,
                rank_range: None,
            },
            PlanStrategy::IndexRange,
        ),
        Op::Lte => (
            MatchSet::Slice {
                field_id,
                ids: t.lte(s),
                sorted_by_doc_id: false,
                rank_range: None,
            },
            PlanStrategy::IndexRange,
        ),
        Op::Gt => (
            MatchSet::Slice {
                field_id,
                ids: t.gt(s),
                sorted_by_doc_id: false,
                rank_range: None,
            },
            PlanStrategy::IndexRange,
        ),
        Op::Gte => (
            MatchSet::Slice {
                field_id,
                ids: t.gte(s),
                sorted_by_doc_id: false,
                rank_range: None,
            },
            PlanStrategy::IndexRange,
        ),
        Op::Like => match classify_glob(s) {
            GlobKind::Exact => (
                MatchSet::Slice {
                    field_id,
                    ids: t.eq(s),
                    sorted_by_doc_id: true,
                    rank_range: None,
                },
                PlanStrategy::IndexEq,
            ),
            GlobKind::Prefix(prefix) => (
                MatchSet::Slice {
                    field_id,
                    ids: t.prefix_range(prefix),
                    sorted_by_doc_id: false,
                    rank_range: None,
                },
                PlanStrategy::IndexPrefix,
            ),
            GlobKind::General => (
                MatchSet::Vec {
                    ids: t.like(s).collect(),
                    ordered_by: Some(field_id),
                    sorted_by_doc_id: false,
                },
                PlanStrategy::IndexGlobScan,
            ),
        },
        Op::ILike => {
            let strat = if StringTable::ilike_uses_prefix_branches(s) {
                PlanStrategy::IndexPrefixMultiBranch
            } else {
                PlanStrategy::IndexGlobScan
            };
            (
                MatchSet::Vec {
                    ids: t.ilike(s).collect(),
                    ordered_by: None,
                    sorted_by_doc_id: false,
                },
                strat,
            )
        }
        Op::Contains => (
            MatchSet::Vec {
                ids: t.contains(s).collect(),
                ordered_by: Some(field_id),
                sorted_by_doc_id: false,
            },
            PlanStrategy::IndexSubstringScan,
        ),
        _ => (MatchSet::empty(), PlanStrategy::Empty),
    }
}

