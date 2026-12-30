//! Compound filter combinators (`and`, `and_by`, `and_ne`, `and_not`, `and_in`,
//! `and_not_in`, `and_exists`, `and_is_null`, `and_is_missing`,
//! `and_array_contains`, `and_array_contains_all`, `or`, `or_by`) for static
//! [`Query`].

use crate::format::{FieldId, FieldTable};
use crate::set_ops::{
    DocBitset, STACK_BITSET_MAX_DOCS, StackBitset, intersect_sorted, union_sorted,
};

use super::composite::{try_pushdown_composite_and, try_pushdown_composite_between};
use super::eval::{InlinePlanStep, MatchSet, PlanDetail, eval_predicate_by_id, has_rank_index};
use super::eval_ops::{
    PresenceKind, eval_array_contains_all_by_id, eval_between_by_id, eval_exists_by_id,
    eval_in_list_by_id, eval_is_missing_by_id, eval_is_null_by_id, eval_not_by_id,
    eval_presence_unindexed,
};
use super::exec::Query;
use super::types::{Op, PlanStrategy, QueryValue};

impl<'a> Query<'a> {
    // ------------------------------------------------------------------------
    // Compound Filter Combinators (AND / OR / NOT / IN / Presence / Arrays)
    // ------------------------------------------------------------------------

    /// Intersects the current result set with `field <op> value` (`AND`).
    ///
    /// Automatically pushes down into a single contiguous range scan when
    /// chained on an active composite index prefix (`eq(c0).and(c1, op, val)`).
    #[inline]
    pub fn and<'v>(mut self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        if let Some(state) = self.composite.as_deref()
            && let Some((comp_idx, range, next_state, strat)) =
                try_pushdown_composite_and(&self.view, state, field, op, &val)
            && let Some(comp) = self.view.composite_table_by_idx(comp_idx)
        {
            let ids = comp.doc_ids_in_range(range);
            self.matches = MatchSet::Slice {
                field_id: FieldId::new(usize::MAX),
                ids,
                sorted_by_doc_id: false,
                rank_range: None,
            };
            let detail = match strat {
                PlanStrategy::CompositePrefixScan => PlanDetail::CompositePrefix(comp_idx),
                _ => PlanDetail::CompositeEqRange(comp_idx),
            };
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: self.view.field_id(field),
                strategy: strat,
                detail,
            });
            self.composite = Some(Box::new(next_state));
            return self;
        }
        self.composite = None;
        match self.view.field_id(field) {
            Some(id) => self.and_by(id, op, val),
            None => Self::empty_with_plan(self.view, "AND", PlanDetail::Op(op)),
        }
    }

    /// Intersects the current result set with `low <= field <= high` (`AND BETWEEN`),
    /// pushing down into an active composite index prefix when available.
    #[inline]
    pub fn and_between<'v1, 'v2>(
        mut self,
        field: &str,
        low: impl Into<QueryValue<'v1>>,
        high: impl Into<QueryValue<'v2>>,
    ) -> Self {
        let lo = low.into();
        let hi = high.into();
        if let Some(state) = self.composite.as_deref()
            && let Some((comp_idx, range, next_state, strat)) =
                try_pushdown_composite_between(&self.view, state, field, &lo, &hi)
            && let Some(comp) = self.view.composite_table_by_idx(comp_idx)
        {
            let ids = comp.doc_ids_in_range(range);
            self.matches = MatchSet::Slice {
                field_id: FieldId::new(usize::MAX),
                ids,
                sorted_by_doc_id: false,
                rank_range: None,
            };
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: self.view.field_id(field),
                strategy: strat,
                detail: PlanDetail::CompositeEqRange(comp_idx),
            });
            self.composite = Some(Box::new(next_state));
            return self;
        }
        self.composite = None;
        match self.view.field_id(field) {
            Some(id) => {
                let (rhs, strat) = eval_between_by_id(&self.view, id, &lo, &hi);
                self.intersect_with(Some(id), rhs, strat, PlanDetail::Between)
            }
            None => Self::empty_with_plan(self.view, "AND", PlanDetail::Between),
        }
    }

    /// Intersects the current result set with `field <op> value` using a
    /// pre-resolved [`FieldId`].
    #[inline]
    pub fn and_by<'v>(self, field: FieldId, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let (rhs, rhs_strat) = eval_predicate_by_id(&self.view, field, op, &value.into());
        self.intersect_with(Some(field), rhs, rhs_strat, PlanDetail::Op(op))
    }

    /// Intersects the current result set with `field != value`.
    #[inline]
    pub fn and_ne<'v>(self, field: &str, value: impl Into<QueryValue<'v>>) -> Self {
        self.and(field, Op::Ne, value)
    }

    /// Intersects the current result set with `NOT (field <op> value)` via index complement.
    pub fn and_not<'v>(self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        match self.view.field_id(field) {
            Some(id) => {
                let (rhs, strat) = eval_not_by_id(&self.view, id, op, &value.into());
                self.intersect_with(Some(id), rhs, strat, PlanDetail::NotOp(op))
            }
            None => Self::empty_with_plan(self.view, "AND_NOT", PlanDetail::NotOp(op)),
        }
    }

    /// Intersects the current result set with `field IN (values)`.
    pub fn and_in<'v, I, V>(self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        match self.view.field_id(field) {
            Some(id) => {
                let (rhs, strat) = eval_in_list_by_id(&self.view, id, &vals, false);
                self.intersect_with(Some(id), rhs, strat, PlanDetail::InList(vals.len()))
            }
            None => Self::empty_with_plan(self.view, "AND_IN", PlanDetail::InList(vals.len())),
        }
    }

    /// Intersects the current result set with `field NOT IN (values)`.
    pub fn and_not_in<'v, I, V>(self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        match self.view.field_id(field) {
            Some(id) => {
                let (rhs, strat) = eval_in_list_by_id(&self.view, id, &vals, true);
                self.intersect_with(Some(id), rhs, strat, PlanDetail::NotInList(vals.len()))
            }
            None => {
                Self::empty_with_plan(self.view, "AND_NOT_IN", PlanDetail::NotInList(vals.len()))
            }
        }
    }

    /// Intersects the current result set with `EXISTS(field)` (present non-null).
    pub fn and_exists(self, field: &str) -> Self {
        self.and_presence(field, PresenceKind::Exists)
    }

    /// Intersects the current result set with `IS_NULL(field)`.
    pub fn and_is_null(self, field: &str) -> Self {
        self.and_presence(field, PresenceKind::IsNull)
    }

    /// Intersects the current result set with `IS_MISSING(field)`.
    pub fn and_is_missing(self, field: &str) -> Self {
        self.and_presence(field, PresenceKind::IsMissing)
    }

    /// Intersects the current result set with `ARRAY_CONTAINS(field, value)`.
    #[inline]
    pub fn and_array_contains<'v>(self, field: &str, value: impl Into<QueryValue<'v>>) -> Self {
        self.and(field, Op::ArrayContains, value)
    }

    /// Intersects the current result set with `ARRAY_CONTAINS_ALL(field, values)`.
    pub fn and_array_contains_all<'v, I, V>(self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        match self.view.field_id(field) {
            Some(id) => {
                let (rhs, strat) = eval_array_contains_all_by_id(&self.view, id, &vals);
                self.intersect_with(
                    Some(id),
                    rhs,
                    strat,
                    PlanDetail::ArrayContainsAll(vals.len()),
                )
            }
            None => Self::empty_with_plan(
                self.view,
                "AND_ARRAY_ALL",
                PlanDetail::ArrayContainsAll(vals.len()),
            ),
        }
    }

    fn and_presence(self, field: &str, kind: PresenceKind) -> Self {
        let detail = match kind {
            PresenceKind::Exists => PlanDetail::Exists,
            PresenceKind::IsNull => PlanDetail::IsNull,
            PresenceKind::IsMissing => PlanDetail::IsMissing,
        };
        let (fid, rhs, strat) = match self.view.field_id(field) {
            Some(id) => {
                let (m, s) = match kind {
                    PresenceKind::Exists => eval_exists_by_id(&self.view, id),
                    PresenceKind::IsNull => eval_is_null_by_id(&self.view, id),
                    PresenceKind::IsMissing => eval_is_missing_by_id(&self.view, id),
                };
                (Some(id), m, s)
            }
            None => {
                let (m, s) = eval_presence_unindexed(&self.view, field, kind);
                (None, m, s)
            }
        };
        self.intersect_with(fid, rhs, strat, detail)
    }

    /// Core `AND` intersection selecting the cheapest strategy:
    /// 1. $O(|smaller|)$ dense inverse rank filter (`MatchSet::RankFilter`)
    /// 2. Zero-alloc lazy `AndSlices` / stack bitset (`doc_count <= 32,768`)
    /// 3. Cache-resident heap `DocBitset`
    /// 4. Galloping / two-pointer sorted posting-list intersection
    pub(super) fn intersect_with(
        mut self,
        rhs_field: Option<FieldId>,
        rhs: MatchSet<'a>,
        rhs_strat: PlanStrategy,
        rhs_detail: PlanDetail,
    ) -> Self {
        self.composite = None;
        let doc_count = self.view.doc_count();
        if !matches!(
            self.matches,
            MatchSet::RankFilter { .. } | MatchSet::AndSlices { .. }
        ) && self.matches.is_empty(&self.view)
        {
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: rhs_field,
                strategy: PlanStrategy::Empty,
                detail: rhs_detail,
            });
            return self;
        }
        if rhs.is_empty(&self.view) {
            self.matches = MatchSet::empty();
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: rhs_field,
                strategy: PlanStrategy::Empty,
                detail: rhs_detail,
            });
            return self;
        }
        if matches!(self.matches, MatchSet::All) {
            self.matches = rhs;
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: rhs_field,
                strategy: rhs_strat,
                detail: rhs_detail,
            });
            return self;
        }
        if matches!(rhs, MatchSet::All) {
            return self;
        }

        // Fast path 1: two Slices -> try O(|smaller|) RankFilter or lazy AndSlices.
        if let (
            MatchSet::Slice {
                field_id: lhs_fid,
                ids: lhs_ids,
                sorted_by_doc_id: lhs_sorted,
                rank_range: lhs_rr,
            },
            MatchSet::Slice {
                field_id: rhs_fid,
                ids: rhs_ids,
                sorted_by_doc_id: rhs_sorted,
                rank_range: rhs_rr,
            },
        ) = (&self.matches, &rhs)
        {
            let lhs_len = lhs_ids.len();
            let rhs_len = rhs_ids.len();
            if rhs_len <= lhs_len
                && let Some(rr) = lhs_rr
                && has_rank_index(&self.view, *lhs_fid)
            {
                self.matches = MatchSet::RankFilter {
                    smaller_ids: *rhs_ids,
                    smaller_field_id: *rhs_fid,
                    smaller_sorted_by_doc_id: *rhs_sorted,
                    rank_field_id: *lhs_fid,
                    lo: rr.start,
                    hi: rr.end,
                };
                self.plan.push(InlinePlanStep {
                    op: "AND",
                    field_id: rhs_field,
                    strategy: PlanStrategy::RankFilterIntersection,
                    detail: rhs_detail,
                });
                return self;
            }
            if lhs_len < rhs_len
                && let Some(rr) = rhs_rr
                && has_rank_index(&self.view, *rhs_fid)
            {
                self.matches = MatchSet::RankFilter {
                    smaller_ids: *lhs_ids,
                    smaller_field_id: *lhs_fid,
                    smaller_sorted_by_doc_id: *lhs_sorted,
                    rank_field_id: *rhs_fid,
                    lo: rr.start,
                    hi: rr.end,
                };
                self.plan.push(InlinePlanStep {
                    op: "AND",
                    field_id: rhs_field,
                    strategy: PlanStrategy::RankFilterIntersection,
                    detail: rhs_detail,
                });
                return self;
            }

            let bitset_words = (doc_count as usize).div_ceil(64);
            let large_len = lhs_len.max(rhs_len);
            if !(*lhs_sorted && *rhs_sorted)
                && bitset_words <= 32_768
                && large_len >= 64
                && (doc_count <= STACK_BITSET_MAX_DOCS || bitset_words <= (lhs_len + rhs_len) * 2)
            {
                let (smaller, larger, larger_field_id, larger_sorted_by_doc_id) =
                    if rhs_len <= lhs_len {
                        (*rhs_ids, *lhs_ids, *lhs_fid, *lhs_sorted)
                    } else {
                        (*lhs_ids, *rhs_ids, *rhs_fid, *rhs_sorted)
                    };
                self.matches = MatchSet::AndSlices {
                    smaller,
                    larger,
                    larger_field_id,
                    larger_sorted_by_doc_id,
                };
                self.plan.push(InlinePlanStep {
                    op: "AND",
                    field_id: rhs_field,
                    strategy: PlanStrategy::BitsetIntersection,
                    detail: rhs_detail,
                });
                return self;
            }
        }

        // Materialize lazy MatchSets before general bitset / galloping intersection.
        self.matches = self.matches.materialize_if_lazy(&self.view);
        let rhs = rhs.materialize_if_lazy(&self.view);

        // Fast path 2: Vec filtered in-place by a rank-indexed rhs Slice.
        if let (
            MatchSet::Vec { ids, .. },
            MatchSet::Slice {
                field_id: rhs_fid,
                ids: rhs_ids,
                rank_range: Some(rr),
                ..
            },
        ) = (&mut self.matches, &rhs)
            && ids.len() < rhs_ids.len()
            && has_rank_index(&self.view, *rhs_fid)
        {
            let lo = rr.start;
            let span = rr.end.saturating_sub(lo);
            match self.view.field_table_by_id(*rhs_fid) {
                Some(FieldTable::Int(t)) => {
                    ids.retain(|&id| t.rank_of(id).is_some_and(|r| r.wrapping_sub(lo) < span));
                }
                Some(FieldTable::Float(t)) => {
                    ids.retain(|&id| t.rank_of(id).is_some_and(|r| r.wrapping_sub(lo) < span));
                }
                _ => {}
            }
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: rhs_field,
                strategy: PlanStrategy::RankFilterIntersection,
                detail: rhs_detail,
            });
            return self;
        }

        let lhs_len = self.matches.len(&self.view);
        let rhs_len = rhs.len(&self.view);
        let both_sorted = self.matches.is_sorted_by_doc_id() && rhs.is_sorted_by_doc_id();
        let bitset_words = (doc_count as usize).div_ceil(64);
        let init_cap = lhs_len.min(rhs_len).min(64);

        if !both_sorted && doc_count <= STACK_BITSET_MAX_DOCS && lhs_len.max(rhs_len) >= 64 {
            let mut mask = StackBitset::<512>::new(doc_count);
            let (ids, ordered_by, sorted_by_doc_id) = if rhs_len <= lhs_len {
                rhs.insert_into_stack_bitset(&mut mask);
                self.matches.filter_by_stack_bitset(&mut mask, init_cap)
            } else {
                self.matches.insert_into_stack_bitset(&mut mask);
                rhs.filter_by_stack_bitset(&mut mask, init_cap)
            };
            self.matches = MatchSet::Vec {
                ids,
                ordered_by,
                sorted_by_doc_id,
            };
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: rhs_field,
                strategy: PlanStrategy::BitsetIntersection,
                detail: rhs_detail,
            });
            return self;
        }

        if !both_sorted
            && bitset_words <= 32_768
            && lhs_len.max(rhs_len) >= 64
            && bitset_words <= (lhs_len + rhs_len) * 2
        {
            let mut mask = DocBitset::new(doc_count);
            let (ids, ordered_by, sorted_by_doc_id) = if rhs_len <= lhs_len {
                rhs.insert_into_bitset(&self.view, &mut mask);
                self.matches.filter_by_bitset(&mut mask, init_cap)
            } else {
                self.matches.insert_into_bitset(&self.view, &mut mask);
                rhs.filter_by_bitset(&mut mask, init_cap)
            };
            self.matches = MatchSet::Vec {
                ids,
                ordered_by,
                sorted_by_doc_id,
            };
            self.plan.push(InlinePlanStep {
                op: "AND",
                field_id: rhs_field,
                strategy: PlanStrategy::BitsetIntersection,
                detail: rhs_detail,
            });
            return self;
        }

        let lhs_sorted = self.matches.into_sorted_doc_ids(&self.view);
        let rhs_sorted = rhs.into_sorted_doc_ids(&self.view);
        let intersected = intersect_sorted(&lhs_sorted, &rhs_sorted);
        self.matches = MatchSet::Vec {
            ids: intersected,
            ordered_by: None,
            sorted_by_doc_id: true,
        };
        self.plan.push(InlinePlanStep {
            op: "AND",
            field_id: rhs_field,
            strategy: PlanStrategy::PostingListIntersection,
            detail: PlanDetail::AndCombinator,
        });
        self
    }

    /// Unions the current result set with `field <op> value` (`OR`).
    #[inline]
    pub fn or<'v>(self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        match self.view.field_id(field) {
            Some(id) => self.or_by(id, op, value),
            None => self,
        }
    }

    /// Unions the current result set with `field <op> value` using a pre-resolved [`FieldId`].
    pub fn or_by<'v>(mut self, field: FieldId, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        self.composite = None;
        if matches!(self.matches, MatchSet::All) {
            return self;
        }
        let (rhs, _) = eval_predicate_by_id(&self.view, field, op, &value.into());
        if matches!(rhs, MatchSet::All) {
            self.matches = MatchSet::All;
            return self;
        }
        if rhs.is_empty(&self.view) {
            return self;
        }
        if self.matches.is_empty(&self.view) {
            self.matches = rhs;
            return self;
        }
        let lhs_sorted = self.matches.into_sorted_doc_ids(&self.view);
        let rhs_sorted = rhs.into_sorted_doc_ids(&self.view);
        let unioned = union_sorted(&lhs_sorted, &rhs_sorted);
        self.matches = MatchSet::Vec {
            ids: unioned,
            ordered_by: None,
            sorted_by_doc_id: true,
        };
        self.plan.push(InlinePlanStep {
            op: "OR",
            field_id: Some(field),
            strategy: PlanStrategy::PostingListUnion,
            detail: PlanDetail::OrCombinator,
        });
        self
    }

}
