//! Composable [`SnapshotQuery`] and thin [`ConcurrentQuery`] wrapper supporting
//! all Round-2 query verbs, compound combinators, keyset pagination, pushdown
//! aggregations, `GROUP BY`, and `EXPLAIN`.

use crate::ds::FlatSet;
use crate::query::{
    AggValue, Cursor, FieldStats, Op, Order, OrderPlan, OrderStrategy, PlanStep, PlanStrategy,
    QueryPlan, QueryValue, SegmentPlan,
};

use super::agg::{compute_field_max, compute_field_min, compute_field_stats};
use super::composite::{
    eval_composite_eq_and_range, find_composite_for_prefix, op_to_composite_range_op,
};
use super::eval::{
    PresenceMode, eval_array_contains_all_multi, eval_in_list_multi, eval_not_multi,
    eval_predicate_multi, eval_presence_multi, stream_single_pred_doc_id, stream_single_pred_raw,
    stream_single_pred_str,
};
use super::group_by::{ConcurrentGroupBy, SnapshotGroupBy};
use super::order::{OrderSpec, PageSpec, for_each_ordered_multi_segment, is_field_indexed_in_version};
use super::order_nulls::{collect_all_visible_gids, unordered_cursor};
use super::snapshot::{InlineQueryValue, MatchState, QueryState, Snapshot};

// ============================================================================
// SnapshotQuery<'a>
// ============================================================================

/// Composable zero-copy query handle bound to a [`Snapshot`].
#[derive(Debug, Clone)]
pub struct SnapshotQuery<'a> {
    pub(super) snap: &'a Snapshot,
    pub(super) state: QueryState,
}

impl<'a> SnapshotQuery<'a> {
    #[inline]
    pub(super) fn from_ids(snap: &'a Snapshot, ids: Vec<u64>, step: PlanStep) -> Self {
        Self {
            snap,
            state: QueryState {
                matches: MatchState::Ids(ids),
                order: None,
                page: PageSpec::empty(),
                steps: Some(vec![step]),
                composite_eq_prefix: None,
                composite_order_col: None,
            },
        }
    }

    /// Converts this borrowed query into an owned [`ConcurrentQuery`] (cloning the `Snapshot` handle).
    #[inline]
    pub(super) fn into_owned(self) -> ConcurrentQuery {
        ConcurrentQuery {
            snap: self.snap.clone(),
            state: self.state,
        }
    }

    /// Intersects the current result set with `field <op> value` (`AND`).
    pub fn and<'v>(mut self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        // Fast composite multi-column pushdown when composite indexes are configured.
        if !self.snap.version.composite_specs.is_empty() && op_to_composite_range_op(op).is_some() {
            if let Some(mut prefix_pairs) = self.state.composite_eq_prefix.take() {
                let mut col_names: Vec<&str> = prefix_pairs
                    .iter()
                    .map(|(f, _)| f.as_str())
                    .collect();
                col_names.push(field);
                if let Some(spec) = find_composite_for_prefix(&self.snap.version, &col_names) {
                    let prefix_vals: Vec<QueryValue<'_>> =
                        prefix_pairs.iter().map(|(_, v)| v.as_query_value()).collect();
                    let ids = eval_composite_eq_and_range(
                        self.snap,
                        &spec.name,
                        &prefix_vals,
                        op,
                        &val,
                    );
                    let detail = format!("{} AND {field} {op} ?", col_names[..col_names.len() - 1].join(" = ? AND "));
                    let (strategy, step_op) = if op == Op::Eq {
                        prefix_pairs.push((
                            field.to_owned(),
                            InlineQueryValue::from_query_value(val),
                        ));
                        let next_col = spec.fields.get(prefix_pairs.len()).cloned();
                        self.state.composite_eq_prefix = Some(prefix_pairs);
                        self.state.composite_order_col = next_col;
                        (PlanStrategy::CompositePrefixScan, "COMPOSITE_PREFIX")
                    } else {
                        self.state.composite_order_col = Some(field.to_owned());
                        (PlanStrategy::CompositeEqRangeScan, "COMPOSITE_EQ_RANGE")
                    };
                    self.state.matches = MatchState::Ids(ids);
                    self.state.steps = Some(vec![PlanStep {
                        op: step_op,
                        field: Some(spec.name.clone()),
                        strategy,
                        detail,
                    }]);
                    return self;
                }
            } else if let MatchState::SinglePred {
                field_idx,
                op: Op::Eq,
                value: ref first_val,
            } = self.state.matches
            {
                let first_field = self.snap.version.field_names[field_idx].as_str();
                if let Some(spec) =
                    find_composite_for_prefix(&self.snap.version, &[first_field, field])
                {
                    let first_qv = first_val.as_query_value();
                    let ids = eval_composite_eq_and_range(
                        self.snap,
                        &spec.name,
                        std::slice::from_ref(&first_qv),
                        op,
                        &val,
                    );
                    let first_val_cloned = first_val.clone();
                    let (strategy, step_op) = if op == Op::Eq {
                        let pairs = vec![
                            (first_field.to_owned(), first_val_cloned),
                            (field.to_owned(), InlineQueryValue::from_query_value(val)),
                        ];
                        let next_col = spec.fields.get(2).cloned();
                        self.state.composite_eq_prefix = Some(pairs);
                        self.state.composite_order_col = next_col;
                        (PlanStrategy::CompositePrefixScan, "COMPOSITE_PREFIX")
                    } else {
                        self.state.composite_order_col = Some(field.to_owned());
                        (PlanStrategy::CompositeEqRangeScan, "COMPOSITE_EQ_RANGE")
                    };
                    self.state.matches = MatchState::Ids(ids);
                    self.state.steps = Some(vec![PlanStep {
                        op: step_op,
                        field: Some(spec.name.clone()),
                        strategy,
                        detail: format!("{first_field} = ? AND {field} {op} ?"),
                    }]);
                    return self;
                }
            }
        }
        self.state.composite_eq_prefix = None;
        self.state.composite_order_col = None;
        let (rhs, strat) = eval_predicate_multi(self.snap, field, op, &val);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: format!("{op}"),
            },
        );
        self
    }

    /// Intersects the current result set with `field != value`.
    #[inline]
    pub fn and_ne<'v>(self, field: &str, value: impl Into<QueryValue<'v>>) -> Self {
        self.and(field, Op::Ne, value)
    }

    /// Intersects the current result set with `NOT (field <op> value)`.
    pub fn and_not<'v>(mut self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        let rhs = eval_not_multi(self.snap, field, op, &val);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_NOT",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexComplement,
                detail: format!("NOT ({op})"),
            },
        );
        self
    }

    /// Intersects the current result set with `field IN (values)`.
    pub fn and_in<'v, I, V>(mut self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        let rhs = eval_in_list_multi(self.snap, field, &vals, false);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_IN",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexInList,
                detail: format!("IN ({} keys)", vals.len()),
            },
        );
        self
    }

    /// Intersects the current result set with `field NOT IN (values)`.
    pub fn and_not_in<'v, I, V>(mut self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        let rhs = eval_in_list_multi(self.snap, field, &vals, true);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_NOT_IN",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexNotInList,
                detail: format!("NOT IN ({} keys)", vals.len()),
            },
        );
        self
    }

    /// Intersects the current result set with `EXISTS(field)`.
    pub fn and_exists(mut self, field: &str) -> Self {
        let (rhs, strat) = eval_presence_multi(self.snap, field, PresenceMode::Exists);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_EXISTS",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: "EXISTS (present non-null)".to_owned(),
            },
        );
        self
    }

    /// Intersects the current result set with `IS_NULL(field)`.
    pub fn and_is_null(mut self, field: &str) -> Self {
        let (rhs, strat) = eval_presence_multi(self.snap, field, PresenceMode::IsNull);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_IS_NULL",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: "IS NULL".to_owned(),
            },
        );
        self
    }

    /// Intersects the current result set with `IS_MISSING(field)`.
    pub fn and_is_missing(mut self, field: &str) -> Self {
        let (rhs, strat) = eval_presence_multi(self.snap, field, PresenceMode::IsMissing);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_IS_MISSING",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: "IS MISSING".to_owned(),
            },
        );
        self
    }

    /// Intersects the current result set with `ARRAY_CONTAINS(field, value)`.
    #[inline]
    pub fn and_array_contains<'v>(self, field: &str, value: impl Into<QueryValue<'v>>) -> Self {
        self.and(field, Op::ArrayContains, value)
    }

    /// Intersects the current result set with `ARRAY_CONTAINS_ALL(field, values)`.
    pub fn and_array_contains_all<'v, I, V>(mut self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        let rhs = eval_array_contains_all_multi(self.snap, field, &vals);
        self.state.intersect_with(
            self.snap,
            rhs,
            PlanStep {
                op: "AND_ARRAY_ALL",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexArrayContainsAll,
                detail: format!("ARRAY_CONTAINS_ALL ({} keys)", vals.len()),
            },
        );
        self
    }

    /// Unions the current result set with `field <op> value` (`OR`).
    pub fn or<'v>(mut self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        let (rhs, _) = eval_predicate_multi(self.snap, field, op, &val);
        self.state.union_with(
            self.snap,
            rhs,
            PlanStep {
                op: "OR",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::PostingListUnion,
                detail: format!("{op}"),
            },
        );
        self
    }

    /// Orders matching documents by `field` (`NULLS LAST`, tie-broken by `doc_id ASC`).
    #[inline]
    pub fn order_by(mut self, field: &str, order: Order) -> Self {
        self.state.order = Some(OrderSpec {
            field: field.to_owned(),
            order,
        });
        self
    }

    /// Skips the first `n` matching documents after ordering and cursor filtering.
    #[inline]
    pub fn offset(mut self, n: usize) -> Self {
        self.state.page.offset = n;
        self
    }

    /// Limits the number of returned documents to at most `n`.
    #[inline]
    pub fn limit(mut self, n: usize) -> Self {
        self.state.page.limit = Some(n);
        self
    }

    /// Applies keyset pagination strictly after `cursor` under `(sort_key <dir>, doc_id ASC)`.
    #[inline]
    pub fn after(mut self, cursor: Cursor) -> Self {
        self.state.page.cursor = Some(cursor);
        self
    }

    /// Returns the keyset [`Cursor`] for the last document emitted by this query,
    /// or `None` if the page is empty.
    pub fn next_cursor(&self) -> Option<Cursor> {
        let mut last: Option<Cursor> = None;
        self.for_each_doc_with_cursor(|gid, cur| {
            last = cur.or_else(|| Some(unordered_cursor(gid)));
        });
        last
    }

    /// Returns the number of matching documents after applying `after`, `offset`, and `limit`.
    pub fn count(&self) -> usize {
        if self.state.page.cursor.is_some() {
            let mut n = 0usize;
            self.for_each_doc_id(|_| n += 1);
            return n;
        }
        let base = match &self.state.matches {
            MatchState::All => self.snap.doc_count(),
            MatchState::SinglePred {
                field_idx,
                op,
                value,
            } => {
                let field = self.snap.version.field_names[*field_idx].as_str();
                let qv = value.as_query_value();
                let mut n = 0usize;
                stream_single_pred_doc_id(self.snap, field, *op, &qv, |_| n += 1);
                n
            }
            MatchState::Ids(ids) => ids.len(),
        };
        let after_off = base.saturating_sub(self.state.page.offset);
        match self.state.page.limit {
            Some(lim) => after_off.min(lim),
            None => after_off,
        }
    }

    /// Returns `true` if the query yields zero documents.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.count() == 0
    }

    /// Streams every matching global `u64` document ID into `f`.
    #[inline]
    pub fn for_each_doc_id(&self, mut f: impl FnMut(u64)) {
        if self.state.order.is_none()
            && self.state.page.cursor.is_none()
            && self.state.page.offset == 0
            && self.state.page.limit.is_none()
            && let MatchState::SinglePred {
                field_idx,
                op,
                value,
            } = &self.state.matches
        {
            let field = self.snap.version.field_names[*field_idx].as_str();
            let qv = value.as_query_value();
            stream_single_pred_doc_id(self.snap, field, *op, &qv, f);
            return;
        }
        self.for_each_doc_with_cursor(|gid, _| f(gid));
    }

    fn for_each_doc_with_cursor(&self, mut f: impl FnMut(u64, Option<Cursor>)) {
        let max_out = self.state.page.max_take();
        if max_out == 0 {
            return;
        }

        if let Some(spec) = &self.state.order {
            let owned_cands: Option<Vec<u64>>;
            let cands: Option<&[u64]> = match &self.state.matches {
                MatchState::All => None,
                MatchState::SinglePred {
                    field_idx,
                    op,
                    value,
                } => {
                    let field = self.snap.version.field_names[*field_idx].as_str();
                    let qv = value.as_query_value();
                    let (ids, _) = eval_predicate_multi(self.snap, field, *op, &qv);
                    owned_cands = Some(ids);
                    owned_cands.as_deref()
                }
                MatchState::Ids(ids) => Some(ids.as_slice()),
            };
            for_each_ordered_multi_segment(
                &self.snap.version,
                self.snap.snap_seq,
                spec,
                cands,
                &self.state.page,
                f,
            );
            return;
        }

        let after_id = self.state.page.cursor.as_ref().map(|c| c.doc_id);
        let offset = self.state.page.offset;
        let mut skipped = 0usize;
        let mut emitted = 0usize;

        let mut emit = |gid: u64| -> bool {
            if let Some(after) = after_id
                && gid <= after
            {
                return true;
            }
            if skipped < offset {
                skipped += 1;
                return true;
            }
            f(gid, None);
            emitted += 1;
            emitted < max_out
        };

        match &self.state.matches {
            MatchState::All => {
                let ids = collect_all_visible_gids(&self.snap.version, self.snap.snap_seq);
                for gid in ids {
                    if !emit(gid) {
                        break;
                    }
                }
            }
            MatchState::SinglePred {
                field_idx,
                op,
                value,
            } => {
                let field = self.snap.version.field_names[*field_idx].as_str();
                let qv = value.as_query_value();
                let (ids, _) = eval_predicate_multi(self.snap, field, *op, &qv);
                for gid in ids {
                    if !emit(gid) {
                        break;
                    }
                }
            }
            MatchState::Ids(ids) => {
                for &gid in ids {
                    if !emit(gid) {
                        break;
                    }
                }
            }
        }
    }

    /// Streams zero-copy raw JSON byte slices (`&'a [u8]`) directly into `f`.
    #[inline]
    pub fn for_each_raw(&self, mut f: impl FnMut(&'a [u8])) {
        if self.state.order.is_none()
            && self.state.page.cursor.is_none()
            && self.state.page.offset == 0
            && self.state.page.limit.is_none()
            && let MatchState::SinglePred {
                field_idx,
                op,
                value,
            } = &self.state.matches
        {
            let field = self.snap.version.field_names[*field_idx].as_str();
            let qv = value.as_query_value();
            stream_single_pred_raw(self.snap, field, *op, &qv, f);
            return;
        }
        let snap = self.snap;
        self.for_each_doc_id(|gid| {
            if let Some(raw) = snap.doc_raw(gid) {
                f(raw);
            }
        });
    }

    /// Streams zero-copy UTF-8 JSON string slices (`&'a str`) directly into `f`.
    #[inline]
    pub fn for_each_str(&self, mut f: impl FnMut(&'a str)) {
        if self.state.order.is_none()
            && self.state.page.cursor.is_none()
            && self.state.page.offset == 0
            && self.state.page.limit.is_none()
            && let MatchState::SinglePred {
                field_idx,
                op,
                value,
            } = &self.state.matches
        {
            let field = self.snap.version.field_names[*field_idx].as_str();
            let qv = value.as_query_value();
            stream_single_pred_str(self.snap, field, *op, &qv, f);
            return;
        }
        let snap = self.snap;
        self.for_each_doc_id(|gid| {
            if let Some(s) = snap.doc_str(gid) {
                f(s);
            }
        });
    }

    /// Materializes and returns matching global document IDs (`Vec<u64>`).
    pub fn doc_ids(&self) -> Vec<u64> {
        if self.state.order.is_none()
            && self.state.page.cursor.is_none()
            && self.state.page.offset == 0
            && self.state.page.limit.is_none()
            && let MatchState::SinglePred {
                field_idx,
                op,
                value,
            } = &self.state.matches
        {
            let field = self.snap.version.field_names[*field_idx].as_str();
            let qv = value.as_query_value();
            return eval_predicate_multi(self.snap, field, *op, &qv).0;
        }
        let mut out = Vec::new();
        self.for_each_doc_id(|gid| out.push(gid));
        out
    }

    /// Returns zero-copy raw JSON byte slices (`Vec<&'a [u8]>`).
    pub fn raw_docs(&self) -> Vec<&'a [u8]> {
        let mut out = Vec::new();
        self.for_each_raw(|raw| out.push(raw));
        out
    }

    /// Returns zero-copy UTF-8 JSON string slices (`Vec<&'a str>`).
    pub fn str_docs(&self) -> Vec<&'a str> {
        let mut out = Vec::new();
        self.for_each_str(|s| out.push(s));
        out
    }

    // ------------------------------------------------------------------------
    // Pushdown Aggregations, GROUP BY & EXPLAIN
    // ------------------------------------------------------------------------

    pub(super) fn candidate_set_for_agg(&self) -> Option<FlatSet<u64>> {
        match &self.state.matches {
            MatchState::All => None,
            MatchState::SinglePred {
                field_idx,
                op,
                value,
            } => {
                let field = self.snap.version.field_names[*field_idx].as_str();
                let qv = value.as_query_value();
                let mut set = FlatSet::new();
                stream_single_pred_doc_id(self.snap, field, *op, &qv, |gid| {
                    set.insert(gid);
                });
                Some(set)
            }
            MatchState::Ids(ids) => {
                let mut set = FlatSet::with_capacity(ids.len());
                for &id in ids {
                    set.insert(id);
                }
                Some(set)
            }
        }
    }

    /// Returns the minimum value of `field` across matching documents.
    pub fn min(&self, field: &str) -> Option<AggValue> {
        let cands = self.candidate_set_for_agg();
        compute_field_min(
            &self.snap.version,
            self.snap.snap_seq,
            cands.as_ref(),
            field,
        )
    }

    /// Returns the maximum value of `field` across matching documents.
    pub fn max(&self, field: &str) -> Option<AggValue> {
        let cands = self.candidate_set_for_agg();
        compute_field_max(
            &self.snap.version,
            self.snap.snap_seq,
            cands.as_ref(),
            field,
        )
    }

    /// Returns the numeric sum of `field` across matching documents.
    pub fn sum(&self, field: &str) -> Option<f64> {
        self.stats(field).sum
    }

    /// Returns the arithmetic mean of `field` across matching documents.
    pub fn avg(&self, field: &str) -> Option<f64> {
        self.stats(field).avg
    }

    /// Returns `(count, min, max, sum, avg)` summary statistics for `field`.
    pub fn stats(&self, field: &str) -> FieldStats {
        let cands = self.candidate_set_for_agg();
        compute_field_stats(
            &self.snap.version,
            self.snap.snap_seq,
            cands.as_ref(),
            field,
        )
    }

    /// Groups matching documents by `field`, returning a [`SnapshotGroupBy`].
    pub fn group_by(self, field: &str) -> SnapshotGroupBy<'a> {
        SnapshotGroupBy {
            query: self,
            group_field: field.to_owned(),
        }
    }

    /// Returns a structured [`QueryPlan`] including the live LSM [`SegmentPlan`].
    pub fn explain(&self) -> QueryPlan {
        let active_stripes = self
            .snap
            .version
            .active
            .non_empty_mask
            .load(std::sync::atomic::Ordering::Acquire)
            .count_ones() as usize;
        let order = self.state.order.as_ref().map(|spec| {
            let is_composite_order = self
                .state
                .composite_order_col
                .as_deref()
                .is_some_and(|c| c == spec.field)
                || match &self.state.matches {
                    MatchState::SinglePred {
                        field_idx,
                        op: Op::Eq,
                        ..
                    } if !self.snap.version.composite_specs.is_empty() => {
                        let first = self.snap.version.field_names[*field_idx].as_str();
                        find_composite_for_prefix(
                            &self.snap.version,
                            &[first, spec.field.as_str()],
                        )
                        .is_some()
                    }
                    _ => false,
                };
            let strat = if is_composite_order {
                OrderStrategy::CompositeRangeOrderPushdown
            } else if !is_field_indexed_in_version(&self.snap.version, &spec.field) {
                OrderStrategy::UnindexedFallback
            } else if self.state.page.cursor.is_some() {
                OrderStrategy::IndexedKeysetSeek
            } else {
                OrderStrategy::IndexedSparseNullsLast
            };
            OrderPlan {
                field: spec.field.clone(),
                order: spec.order,
                strategy: strat,
            }
        });
        QueryPlan {
            steps: self.state.materialize_steps(self.snap),
            order,
            offset: self.state.page.offset,
            limit: self.state.page.limit,
            has_cursor: self.state.page.cursor.is_some(),
            segments: Some(SegmentPlan {
                sstable_segments: self.snap.version.sstables.len(),
                frozen_memtables: self.snap.version.frozen.len(),
                active_stripes,
            }),
        }
    }
}

// ============================================================================
// Thin ConcurrentQuery Wrapper (Zero Duplicated Execution Logic)
// ============================================================================

/// Owned composable query handle returned by [`super::ConcurrentIndex`] methods.
///
/// Wraps a pinned MVCC [`Snapshot`] and delegates all combinators, execution,
/// aggregations, and `EXPLAIN` directly to [`SnapshotQuery`] with zero
/// duplicated query logic.
#[derive(Debug, Clone)]
pub struct ConcurrentQuery {
    pub(super) snap: Snapshot,
    pub(super) state: QueryState,
}

impl ConcurrentQuery {
    #[inline]
    pub(super) fn as_snapshot_query(&self) -> SnapshotQuery<'_> {
        SnapshotQuery {
            snap: &self.snap,
            state: self.state.clone(),
        }
    }

    #[inline]
    pub(super) fn map_state(mut self, f: impl FnOnce(SnapshotQuery<'_>) -> SnapshotQuery<'_>) -> Self {
        let next_state = f(SnapshotQuery {
            snap: &self.snap,
            state: self.state,
        })
        .state;
        self.state = next_state;
        self
    }

    /// Intersects the current result set with `field <op> value` (`AND`).
    pub fn and<'v>(self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        self.map_state(|q| q.and(field, op, val))
    }

    /// Intersects the current result set with `field != value`.
    #[inline]
    pub fn and_ne<'v>(self, field: &str, value: impl Into<QueryValue<'v>>) -> Self {
        self.and(field, Op::Ne, value)
    }

    /// Intersects the current result set with `NOT (field <op> value)`.
    pub fn and_not<'v>(self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        self.map_state(|q| q.and_not(field, op, val))
    }

    /// Intersects the current result set with `field IN (values)`.
    pub fn and_in<'v, I, V>(self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        self.map_state(|q| q.and_in(field, vals))
    }

    /// Intersects the current result set with `field NOT IN (values)`.
    pub fn and_not_in<'v, I, V>(self, field: &str, values: I) -> Self
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        self.map_state(|q| q.and_not_in(field, vals))
    }

    /// Intersects the current result set with `EXISTS(field)`.
    pub fn and_exists(self, field: &str) -> Self {
        self.map_state(|q| q.and_exists(field))
    }

    /// Intersects the current result set with `IS_NULL(field)`.
    pub fn and_is_null(self, field: &str) -> Self {
        self.map_state(|q| q.and_is_null(field))
    }

    /// Intersects the current result set with `IS_MISSING(field)`.
    pub fn and_is_missing(self, field: &str) -> Self {
        self.map_state(|q| q.and_is_missing(field))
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
        self.map_state(|q| q.and_array_contains_all(field, vals))
    }

    /// Unions the current result set with `field <op> value` (`OR`).
    pub fn or<'v>(self, field: &str, op: Op, value: impl Into<QueryValue<'v>>) -> Self {
        let val = value.into();
        self.map_state(|q| q.or(field, op, val))
    }

    /// Orders matching documents by `field` (`NULLS LAST`, tie-broken by `doc_id ASC`).
    #[inline]
    pub fn order_by(mut self, field: &str, order: Order) -> Self {
        self.state.order = Some(OrderSpec {
            field: field.to_owned(),
            order,
        });
        self
    }

    /// Skips the first `n` matching documents.
    #[inline]
    pub fn offset(mut self, n: usize) -> Self {
        self.state.page.offset = n;
        self
    }

    /// Limits the number of returned documents to at most `n`.
    #[inline]
    pub fn limit(mut self, n: usize) -> Self {
        self.state.page.limit = Some(n);
        self
    }

    /// Applies keyset pagination strictly after `cursor`.
    #[inline]
    pub fn after(mut self, cursor: Cursor) -> Self {
        self.state.page.cursor = Some(cursor);
        self
    }

    /// Returns the keyset [`Cursor`] pointing at the last emitted document.
    #[inline]
    pub fn next_cursor(&self) -> Option<Cursor> {
        self.as_snapshot_query().next_cursor()
    }

    /// Returns the number of matching documents.
    #[inline]
    pub fn count(&self) -> usize {
        self.as_snapshot_query().count()
    }

    /// Returns `true` if the query yields zero documents.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.as_snapshot_query().is_empty()
    }

    /// Streams every matching global `u64` document ID into `f`.
    #[inline]
    pub fn for_each_doc_id(&self, f: impl FnMut(u64)) {
        self.as_snapshot_query().for_each_doc_id(f);
    }

    /// Streams matching raw JSON byte slices (`&[u8]`) directly into `f`.
    #[inline]
    pub fn for_each_raw(&self, f: impl FnMut(&[u8])) {
        self.as_snapshot_query().for_each_raw(f);
    }

    /// Streams matching UTF-8 JSON string slices (`&str`) directly into `f`.
    #[inline]
    pub fn for_each_str(&self, f: impl FnMut(&str)) {
        self.as_snapshot_query().for_each_str(f);
    }

    /// Returns matching global document IDs (`Vec<u64>`).
    #[inline]
    pub fn doc_ids(&self) -> Vec<u64> {
        self.as_snapshot_query().doc_ids()
    }

    /// Returns owned copies of matching raw JSON documents (`Vec<Vec<u8>>`).
    #[inline]
    pub fn raw_docs(&self) -> Vec<Vec<u8>> {
        let mut out = Vec::new();
        self.as_snapshot_query()
            .for_each_raw(|raw| out.push(raw.to_vec()));
        out
    }

    /// Returns owned copies of matching UTF-8 JSON strings (`Vec<String>`).
    #[inline]
    pub fn str_docs(&self) -> Vec<String> {
        let mut out = Vec::new();
        self.as_snapshot_query()
            .for_each_str(|s| out.push(s.to_owned()));
        out
    }

    /// Returns the minimum value of `field` across matching documents.
    #[inline]
    pub fn min(&self, field: &str) -> Option<AggValue> {
        self.as_snapshot_query().min(field)
    }

    /// Returns the maximum value of `field` across matching documents.
    #[inline]
    pub fn max(&self, field: &str) -> Option<AggValue> {
        self.as_snapshot_query().max(field)
    }

    /// Returns the numeric sum of `field` across matching documents.
    #[inline]
    pub fn sum(&self, field: &str) -> Option<f64> {
        self.as_snapshot_query().sum(field)
    }

    /// Returns the arithmetic mean of `field` across matching documents.
    #[inline]
    pub fn avg(&self, field: &str) -> Option<f64> {
        self.as_snapshot_query().avg(field)
    }

    /// Returns `(count, min, max, sum, avg)` summary statistics for `field`.
    #[inline]
    pub fn stats(&self, field: &str) -> FieldStats {
        self.as_snapshot_query().stats(field)
    }

    /// Groups matching documents by `field`, returning a [`ConcurrentGroupBy`].
    #[inline]
    pub fn group_by(self, field: &str) -> ConcurrentGroupBy {
        ConcurrentGroupBy {
            query: self,
            group_field: field.to_owned(),
        }
    }

    /// Returns a structured [`QueryPlan`] describing this query and its LSM segments.
    #[inline]
    pub fn explain(&self) -> QueryPlan {
        self.as_snapshot_query().explain()
    }
}

