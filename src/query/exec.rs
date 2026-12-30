//! Composable static [`Query`] and [`GroupByQuery`] handles over [`crate::Index`].
//!
//! Supports all query verbs (`eq`, `ne`, `not`, `lt`, `lte`, `gt`, `gte`,
//! `between`, `like`, `ilike`, `contains`, `in_values`, `not_in`, `exists`,
//! `is_missing`, `is_null`, `array_contains`, `array_contains_all`), compound
//! `and` / `or` combinators, deterministic `order_by` (`NULLS LAST`, tie-broken
//! by `doc_id ASC`), `offset`, `limit`, $O(\log N)$ keyset pagination
//! (`after(Cursor)` / `next_cursor()`), zero-JSON-materialization pushdown
//! aggregations (`min`, `max`, `sum`, `avg`, `stats`), `group_by`, and `explain`.

use crate::format::{FieldId, SstableView};
use crate::set_ops::DocBitset;

use super::composite::{
    CompositeState, composite_order_pushdown_match, match_composite_leading_eq,
    scan_composite_range_ordered,
};
use super::eval::{
    InlinePlanStep, MatchSet, PlanDetail, PlanLog, eval_predicate_by_id, for_each_and_slices,
    for_each_rank_filter,
};
use super::eval_ops::{
    PresenceKind, eval_array_contains_all_by_id, eval_between_by_id, eval_exists_by_id,
    eval_in_list_by_id, eval_is_missing_by_id, eval_is_null_by_id, eval_not_by_id,
    eval_presence_unindexed,
};
use super::order::{
    OrderSpec, OrderTarget, PageSpec, scan_indexed_ordered, scan_ordered_slice_range,
};
use super::order_unindexed::sort_by_unindexed_field;
use super::types::{Cursor, Op, Order, PlanStrategy, QueryValue};

/// Composable zero-copy query handle bound to an [`crate::Index`].
///
/// Created via [`crate::Index::find`], shorthand predicate methods (`eq`, `ne`,
/// `not`, `lt`, `lte`, `gt`, `gte`, `between`, `like`, `ilike`, `contains`,
/// `in_values`, `not_in`, `exists`, `is_missing`, `is_null`, `array_contains`,
/// `array_contains_all`), [`crate::Index::all`], or [`crate::Index::order_by`].
#[derive(Debug, Clone)]
pub struct Query<'a> {
    pub(super) view: SstableView<'a>,
    pub(super) matches: MatchSet<'a>,
    pub(super) order: Option<OrderSpec>,
    pub(super) page: PageSpec,
    pub(super) plan: PlanLog,
    pub(super) composite: Option<Box<CompositeState>>,
}

impl<'a> Query<'a> {
    #[inline]
    pub(crate) fn all(view: SstableView<'a>) -> Self {
        Self {
            view,
            matches: MatchSet::All,
            order: None,
            page: PageSpec::empty(),
            plan: PlanLog::one(InlinePlanStep {
                op: "SCAN",
                field_id: None,
                strategy: PlanStrategy::FullScan,
                detail: PlanDetail::AllDocs,
            }),
            composite: None,
        }
    }

    #[inline]
    pub(crate) fn from_predicate<'v>(
        view: SstableView<'a>,
        field: &str,
        op: Op,
        value: QueryValue<'v>,
    ) -> Self {
        // Automatic composite-index prefix reuse & pushdown seeding (zero cost when composite_count == 0).
        if op == Op::Eq
            && view.composite_count() > 0
            && let Some((comp_idx, range, state)) = match_composite_leading_eq(&view, field, &value)
        {
            if let Some(id) = view.field_id(field) {
                let mut q = Self::from_predicate_by_id(view, id, op, value);
                q.composite = Some(Box::new(state));
                return q;
            }
            if let Some(comp) = view.composite_table_by_idx(comp_idx) {
                let ids = comp.doc_ids_in_range(range);
                return Self {
                    view,
                    matches: MatchSet::Slice {
                        field_id: FieldId::new(usize::MAX),
                        ids,
                        sorted_by_doc_id: false,
                        rank_range: None,
                    },
                    order: None,
                    page: PageSpec::empty(),
                    plan: PlanLog::one(InlinePlanStep {
                        op: "FILTER",
                        field_id: None,
                        strategy: PlanStrategy::CompositePrefixScan,
                        detail: PlanDetail::CompositePrefix(comp_idx),
                    }),
                    composite: Some(Box::new(state)),
                };
            }
        }
        match view.field_id(field) {
            Some(id) => Self::from_predicate_by_id(view, id, op, value),
            None => Self::empty_with_plan(view, "FILTER", PlanDetail::Op(op)),
        }
    }

    #[inline]
    pub(crate) fn from_predicate_by_id<'v>(
        view: SstableView<'a>,
        id: FieldId,
        op: Op,
        value: QueryValue<'v>,
    ) -> Self {
        let (matches, strategy) = eval_predicate_by_id(&view, id, op, &value);
        Self {
            view,
            matches,
            order: None,
            page: PageSpec::empty(),
            plan: PlanLog::one(InlinePlanStep {
                op: "FILTER",
                field_id: Some(id),
                strategy,
                detail: PlanDetail::Op(op),
            }),
            composite: None,
        }
    }

    #[inline]
    pub(crate) fn from_not<'v>(
        view: SstableView<'a>,
        field: &str,
        op: Op,
        value: QueryValue<'v>,
    ) -> Self {
        match view.field_id(field) {
            Some(id) => {
                let (matches, strategy) = eval_not_by_id(&view, id, op, &value);
                Self {
                    view,
                    matches,
                    order: None,
                    page: PageSpec::empty(),
                    plan: PlanLog::one(InlinePlanStep {
                        op: "NOT",
                        field_id: Some(id),
                        strategy,
                        detail: PlanDetail::NotOp(op),
                    }),
                    composite: None,
                }
            }
            None => Self::empty_with_plan(view, "NOT", PlanDetail::NotOp(op)),
        }
    }

    #[inline]
    pub(crate) fn from_between<'v1, 'v2>(
        view: SstableView<'a>,
        field: &str,
        low: QueryValue<'v1>,
        high: QueryValue<'v2>,
    ) -> Self {
        match view.field_id(field) {
            Some(id) => {
                let (matches, strategy) = eval_between_by_id(&view, id, &low, &high);
                Self {
                    view,
                    matches,
                    order: None,
                    page: PageSpec::empty(),
                    plan: PlanLog::one(InlinePlanStep {
                        op: "FILTER",
                        field_id: Some(id),
                        strategy,
                        detail: PlanDetail::Between,
                    }),
                    composite: None,
                }
            }
            None => Self::empty_with_plan(view, "FILTER", PlanDetail::Between),
        }
    }

    pub(crate) fn from_in_list(
        view: SstableView<'a>,
        field: &str,
        values: &[QueryValue<'_>],
        negate: bool,
    ) -> Self {
        let op_name = if negate { "NOT_IN" } else { "IN" };
        let detail = if negate {
            PlanDetail::NotInList(values.len())
        } else {
            PlanDetail::InList(values.len())
        };
        match view.field_id(field) {
            Some(id) => {
                let (matches, strategy) = eval_in_list_by_id(&view, id, values, negate);
                Self {
                    view,
                    matches,
                    order: None,
                    page: PageSpec::empty(),
                    plan: PlanLog::one(InlinePlanStep {
                        op: op_name,
                        field_id: Some(id),
                        strategy,
                        detail,
                    }),
                    composite: None,
                }
            }
            None => Self::empty_with_plan(view, op_name, detail),
        }
    }

    pub(crate) fn from_array_contains_all(
        view: SstableView<'a>,
        field: &str,
        values: &[QueryValue<'_>],
    ) -> Self {
        match view.field_id(field) {
            Some(id) => {
                let (matches, strategy) = eval_array_contains_all_by_id(&view, id, values);
                Self {
                    view,
                    matches,
                    order: None,
                    page: PageSpec::empty(),
                    plan: PlanLog::one(InlinePlanStep {
                        op: "ARRAY_ALL",
                        field_id: Some(id),
                        strategy,
                        detail: PlanDetail::ArrayContainsAll(values.len()),
                    }),
                    composite: None,
                }
            }
            None => Self::empty_with_plan(
                view,
                "ARRAY_ALL",
                PlanDetail::ArrayContainsAll(values.len()),
            ),
        }
    }

    pub(crate) fn from_presence(view: SstableView<'a>, field: &str, kind: PresenceKind) -> Self {
        let (op_name, detail) = match kind {
            PresenceKind::Exists => ("EXISTS", PlanDetail::Exists),
            PresenceKind::IsNull => ("IS_NULL", PlanDetail::IsNull),
            PresenceKind::IsMissing => ("IS_MISSING", PlanDetail::IsMissing),
        };
        let (field_id, matches, strategy) = match view.field_id(field) {
            Some(id) => {
                let (m, s) = match kind {
                    PresenceKind::Exists => eval_exists_by_id(&view, id),
                    PresenceKind::IsNull => eval_is_null_by_id(&view, id),
                    PresenceKind::IsMissing => eval_is_missing_by_id(&view, id),
                };
                (Some(id), m, s)
            }
            None => {
                let (m, s) = eval_presence_unindexed(&view, field, kind);
                (None, m, s)
            }
        };
        Self {
            view,
            matches,
            order: None,
            page: PageSpec::empty(),
            plan: PlanLog::one(InlinePlanStep {
                op: op_name,
                field_id,
                strategy,
                detail,
            }),
            composite: None,
        }
    }

    #[inline]
    pub(super) fn empty_with_plan(view: SstableView<'a>, op: &'static str, detail: PlanDetail) -> Self {
        Self {
            view,
            matches: MatchSet::empty(),
            order: None,
            page: PageSpec::empty(),
            plan: PlanLog::one(InlinePlanStep {
                op,
                field_id: None,
                strategy: PlanStrategy::Empty,
                detail,
            }),
            composite: None,
        }
    }

    // ------------------------------------------------------------------------
    // Ordering, Pagination & Keyset Cursors
    // ------------------------------------------------------------------------

    /// Orders matching documents by `field` with deterministic `(key <dir>, doc_id ASC)`
    /// tie-breaking and `NULLS LAST` (`Value < Null < Missing`).
    #[inline]
    pub fn order_by(mut self, field: &str, order: Order) -> Self {
        let target = match self.view.field_id(field) {
            Some(id) => OrderTarget::Indexed(id),
            None => OrderTarget::Unindexed(field.into()),
        };
        self.order = Some(OrderSpec { target, order });
        self
    }

    /// Orders matching documents by a pre-resolved [`FieldId`] with zero field-name lookup.
    #[inline]
    pub fn order_by_id(mut self, field: FieldId, order: Order) -> Self {
        self.order = Some(OrderSpec {
            target: OrderTarget::Indexed(field),
            order,
        });
        self
    }

    /// Skips the first `n` matching documents after ordering and cursor filtering.
    #[inline]
    pub fn offset(mut self, n: usize) -> Self {
        self.page.offset = n;
        self
    }

    /// Limits the number of returned documents to at most `n`.
    #[inline]
    pub fn limit(mut self, n: usize) -> Self {
        self.page.limit = Some(n);
        self
    }

    /// Applies $O(\log N)$ keyset pagination, returning only documents strictly
    /// after `cursor` under `(sort_key <dir>, doc_id ASC)` ordering.
    #[inline]
    pub fn after(mut self, cursor: Cursor) -> Self {
        self.page.cursor = Some(Box::new(cursor));
        self
    }

    /// Returns the keyset pagination [`Cursor`] pointing at the last document
    /// emitted by this query, or `None` if the page is empty.
    pub fn next_cursor(&self) -> Option<Cursor> {
        let mut last: Option<Cursor> = None;
        self.for_each_doc_with_cursor::<true>(|id, cur| {
            last = cur.or(Some(Cursor {
                key: None,
                kind: super::CursorKind::Value,
                doc_id: id as u64,
            }));
        });
        last
    }

    // ------------------------------------------------------------------------
    // Execution & Result Consumers
    // ------------------------------------------------------------------------

    /// Returns the number of matching documents after applying `after`, `offset`,
    /// and `limit`.
    ///
    /// Runs in $O(1)$ time for single-slice / unfiltered queries without a cursor,
    /// $O(|smaller|)$ for `RankFilter` intersections, and linear in the output
    /// window when keyset pagination is active.
    #[inline]
    pub fn count(&self) -> usize {
        if self.page.cursor.is_some() {
            let mut n = 0usize;
            self.for_each_doc_id(|_| n += 1);
            return n;
        }
        let total = self.matches.len(&self.view).saturating_sub(self.page.offset);
        match self.page.limit {
            Some(lim) => total.min(lim),
            None => total,
        }
    }

    /// Returns `true` if the query yields zero documents.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    /// Streams every matching `doc_id` (respecting `order_by`, `after`, `offset`,
    /// and `limit`) directly into `f` without allocating an output `Vec`.
    #[inline]
    pub fn for_each_doc_id(&self, mut f: impl FnMut(u32)) {
        self.for_each_doc_with_cursor::<false>(|id, _| f(id));
    }

    #[inline]
    fn for_each_doc_with_cursor<const WANT_CURSOR: bool>(
        &self,
        mut f: impl FnMut(u32, Option<Cursor>),
    ) {
        let max_out = self.page.max_take();
        if max_out == 0 {
            return;
        }
        if !matches!(
            self.matches,
            MatchSet::RankFilter { .. } | MatchSet::AndSlices { .. }
        ) && self.matches.is_empty(&self.view)
        {
            return;
        }

        if let Some(spec) = &self.order {
            self.for_each_ordered::<WANT_CURSOR>(spec, f);
            return;
        }

        // Unordered streaming with optional cursor/offset/limit.
        let offset = self.page.offset;
        let after_id = self.page.cursor.as_ref().map(|c| c.doc_id);

        // Enforce deterministic `doc_id ASC` order when `after(cursor)` is used
        // without `order_by()` so unordered range/prefix slices never drop rows.
        if let Some(after) = after_id
            && !matches!(self.matches, MatchSet::All)
            && !self.matches.is_sorted_by_doc_id()
        {
            let sorted = self.matches.clone().into_sorted_doc_ids(&self.view);
            let start = sorted.partition_point(|&id| (id as u64) <= after);
            let page_start = start.saturating_add(offset).min(sorted.len());
            let page_end = page_start.saturating_add(max_out).min(sorted.len());
            for &id in &sorted[page_start..page_end] {
                f(id, None);
            }
            return;
        }

        let mut skipped = 0usize;
        let mut emitted = 0usize;

        let mut emit = |id: u32| -> bool {
            if let Some(after) = after_id
                && (id as u64) <= after
            {
                return true;
            }
            if skipped < offset {
                skipped += 1;
                return true;
            }
            f(id, None);
            emitted += 1;
            emitted < max_out
        };

        match &self.matches {
            MatchSet::All => {
                let doc_count = self.view.doc_count();
                let start_id = after_id
                    .map(|a| (a.saturating_add(1)).min(doc_count as u64) as u32)
                    .unwrap_or(0)
                    .saturating_add(offset.min(doc_count as usize) as u32)
                    .min(doc_count);
                let end_id = start_id
                    .saturating_add(max_out.min(doc_count as usize) as u32)
                    .min(doc_count);
                for id in start_id..end_id {
                    f(id, None);
                }
            }
            MatchSet::Slice { ids, .. } if after_id.is_none() => {
                let start = offset.min(ids.len());
                let end = start.saturating_add(max_out).min(ids.len());
                for id in ids.slice(start..end).iter() {
                    f(id, None);
                }
            }
            MatchSet::Slice { ids, .. } => {
                for id in ids.iter() {
                    if !emit(id) {
                        break;
                    }
                }
            }
            MatchSet::TwoSlices { first, second, .. } => {
                for id in first.iter() {
                    if !emit(id) {
                        return;
                    }
                }
                for id in second.iter() {
                    if !emit(id) {
                        break;
                    }
                }
            }
            MatchSet::RankFilter {
                smaller_ids,
                rank_field_id,
                lo,
                hi,
                ..
            } => {
                if offset == 0 && max_out == usize::MAX && after_id.is_none() {
                    for_each_rank_filter(&self.view, *smaller_ids, *rank_field_id, *lo, *hi, |id| {
                        f(id, None);
                    });
                } else {
                    let mut done = false;
                    for_each_rank_filter(&self.view, *smaller_ids, *rank_field_id, *lo, *hi, |id| {
                        if !done && !emit(id) {
                            done = true;
                        }
                    });
                }
            }
            MatchSet::AndSlices {
                smaller, larger, ..
            } => {
                let doc_count = self.view.doc_count();
                if offset == 0 && max_out == usize::MAX && after_id.is_none() {
                    for_each_and_slices(*smaller, *larger, doc_count, |id| f(id, None));
                } else {
                    let mut done = false;
                    for_each_and_slices(*smaller, *larger, doc_count, |id| {
                        if !done && !emit(id) {
                            done = true;
                        }
                    });
                }
            }
            MatchSet::Vec { ids, .. } if after_id.is_none() => {
                let start = offset.min(ids.len());
                let end = start.saturating_add(max_out).min(ids.len());
                for &id in &ids[start..end] {
                    f(id, None);
                }
            }
            MatchSet::Vec { ids, .. } => {
                for &id in ids {
                    if !emit(id) {
                        break;
                    }
                }
            }
        }
    }

    #[inline]
    fn for_each_ordered<const WANT_CURSOR: bool>(
        &self,
        spec: &OrderSpec,
        f: impl FnMut(u32, Option<Cursor>),
    ) {
        // Zero-sort, zero-bitset composite ORDER BY pushdown when the trailing
        // range column of an active composite scan matches the requested sort field.
        if self.page.cursor.is_none() && self.composite.is_some() {
            let order_field = match &spec.target {
                OrderTarget::Indexed(fid) => self.view.field_meta_by_id(*fid).map(|m| m.name),
                OrderTarget::Unindexed(name) => Some(name.as_ref()),
            };
            if let Some(name) = order_field
                && let Some((comp_idx, range, order_col)) =
                    composite_order_pushdown_match(&self.view, self.composite.as_deref(), name)
                && let Some(comp) = self.view.composite_table_by_idx(comp_idx)
            {
                scan_composite_range_ordered::<WANT_CURSOR>(
                    comp,
                    range,
                    order_col,
                    spec.order,
                    &self.page,
                    f,
                );
                return;
            }
        }

        let doc_count = self.view.doc_count();
        if let OrderTarget::Indexed(target_id) = spec.target {
            let Some(table) = self.view.field_table_by_id(target_id) else {
                return;
            };
            // Zero-allocation fast path: Slice already ordered by target_id with no cursor.
            if self.page.cursor.is_none()
                && !table.is_multivalue()
                && let MatchSet::Slice {
                    field_id,
                    rank_range: Some(range),
                    ..
                } = &self.matches
                && *field_id == target_id
            {
                scan_ordered_slice_range::<WANT_CURSOR>(
                    table,
                    range.clone(),
                    spec.order,
                    self.page.offset,
                    self.page.max_take(),
                    f,
                );
                return;
            }

            if matches!(self.matches, MatchSet::All) {
                scan_indexed_ordered::<WANT_CURSOR>(table, spec.order, None, &self.page, f);
                return;
            }

            let mut mask = DocBitset::new(doc_count);
            self.matches.insert_into_bitset(&self.view, &mut mask);
            scan_indexed_ordered::<WANT_CURSOR>(table, spec.order, Some(&mut mask), &self.page, f);
            return;
        }

        let OrderTarget::Unindexed(field_path) = &spec.target else {
            unreachable!();
        };
        let candidates = self.all_unpaginated_doc_ids();
        sort_by_unindexed_field(&self.view, &candidates, field_path, spec.order, &self.page, f);
    }

    /// Streams zero-copy raw JSON byte slices (`&[u8]`) directly into `f`.
    #[inline]
    pub fn for_each_raw(&self, mut f: impl FnMut(&'a [u8])) {
        let view = &self.view;
        self.for_each_doc_id(|id| {
            if let Some(bytes) = view.doc_bytes(id) {
                f(bytes);
            }
        });
    }

    /// Streams zero-copy UTF-8 JSON string slices (`&str`) directly into `f`
    /// with zero UTF-8 re-validation.
    #[inline]
    pub fn for_each_str(&self, mut f: impl FnMut(&'a str)) {
        let view = &self.view;
        self.for_each_doc_id(|id| {
            if let Some(s) = view.doc_str(id) {
                f(s);
            }
        });
    }

    /// Materializes and returns matching document IDs (`Vec<u32>`).
    #[inline]
    pub fn doc_ids(&self) -> Vec<u32> {
        let cap = self
            .matches
            .capacity_hint(self.view.doc_count())
            .min(self.page.max_take());
        if cap == 0 {
            return Vec::new();
        }
        if self.order.is_none()
            && self.page.cursor.is_none()
            && let MatchSet::Slice { ids, .. } = &self.matches
        {
            let start = self.page.offset.min(ids.len());
            let end = start.saturating_add(self.page.max_take()).min(ids.len());
            return ids.slice(start..end).to_vec();
        }
        let mut out = Vec::with_capacity(cap);
        self.for_each_doc_id(|id| out.push(id));
        out
    }

    /// Consumes this query and returns matching document IDs without copying
    /// when already materialized and unpaginated.
    #[inline]
    pub fn into_doc_ids(self) -> Vec<u32> {
        if self.order.is_none()
            && self.page.offset == 0
            && self.page.cursor.is_none()
            && let MatchSet::Vec { mut ids, .. } = self.matches
        {
            if let Some(lim) = self.page.limit {
                ids.truncate(lim);
            }
            return ids;
        }
        self.doc_ids()
    }

    /// Returns zero-copy raw JSON byte slices (`&[u8]`) in a single allocation.
    #[inline]
    pub fn raw_docs(&self) -> Vec<&'a [u8]> {
        let cap = self
            .matches
            .capacity_hint(self.view.doc_count())
            .min(self.page.max_take());
        if cap == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(cap);
        self.for_each_raw(|bytes| out.push(bytes));
        out
    }

    /// Returns zero-copy UTF-8 JSON string slices (`&str`) in a single allocation
    /// with zero UTF-8 re-validation.
    #[inline]
    pub fn str_docs(&self) -> Vec<&'a str> {
        let cap = self
            .matches
            .capacity_hint(self.view.doc_count())
            .min(self.page.max_take());
        if cap == 0 {
            return Vec::new();
        }
        let mut out = Vec::with_capacity(cap);
        self.for_each_str(|s| out.push(s));
        out
    }

}
