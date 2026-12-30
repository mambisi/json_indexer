//! Point-in-time linearizable MVCC [`Snapshot`] and zero-allocation lazy query state.

use std::path::Path;
use std::sync::Arc;

use crate::error::Result;
use crate::query::{Op, Order, PlanStep, PlanStrategy, QueryValue};
use crate::set_ops::{intersect_sorted, union_sorted};
use crate::Index;

use super::compact::{compact_sstables_to_segment, flush_one_mem_segment};
use super::composite::{eval_composite_prefix_eq, find_composite_for_prefix};
use super::eval::{
    PresenceMode, classify_op_strategy, eval_array_contains_all_multi, eval_between_multi,
    eval_in_list_multi, eval_not_multi, eval_predicate_multi, eval_presence_multi,
};
use super::mvcc::{
    SstSegment, Version, build_empty_index, is_doc_visible_at, lookup_doc_raw_in_version,
    lookup_doc_str_in_version,
};
use super::order::{OrderSpec, PageSpec};
use super::query::SnapshotQuery;

/// Point-in-time linearizable MVCC snapshot of a [`super::ConcurrentIndex`].
///
/// Captures only a shard-local `Arc<Version>` and commit watermark `snap_seq`
/// (zero global `Arc` refcount bouncing, zero cross-stripe watermark scans),
/// so readers NEVER block on writers, flushes, or compactions.
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub(super) version: Arc<Version>,
    pub(super) snap_seq: u64,
}

impl Snapshot {
    /// Returns the exact number of visible (live) documents in this snapshot.
    pub fn doc_count(&self) -> usize {
        let mut n = 0usize;
        for seg in &self.version.sstables {
            for lid in 0..seg.index.doc_count() {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(&self.version, gid, self.snap_seq)
                {
                    n += 1;
                }
            }
        }
        for seg in &self.version.frozen {
            let cap = seg.effective_doc_count();
            for lid in 0..cap {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(&self.version, gid, self.snap_seq)
                {
                    n += 1;
                }
            }
        }
        self.version.active.for_each_non_empty(|_, seg| {
            let cap = seg.effective_doc_count();
            for lid in 0..cap {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(&self.version, gid, self.snap_seq)
                {
                    n += 1;
                }
            }
        });
        n
    }

    /// Returns the number of immutable SSTable segments pinned by this snapshot.
    #[inline]
    pub fn sstable_count(&self) -> usize {
        self.version.sstables.len()
    }

    /// Returns the number of frozen `MemTable`s pinned by this snapshot.
    #[inline]
    pub fn frozen_memtable_count(&self) -> usize {
        self.version.frozen.len()
    }

    /// Returns the names of all registered composite multi-column indexes.
    pub fn composite_index_names(&self) -> Vec<&str> {
        self.version
            .composite_specs
            .iter()
            .map(|c| c.name.as_str())
            .collect()
    }

    /// Returns the field paths of all registered full-text inverted indexes.
    pub fn fulltext_fields(&self) -> Vec<&str> {
        self.version
            .fulltext_fields
            .iter()
            .map(String::as_str)
            .collect()
    }

    /// Zero-copy point lookup of a document's raw JSON bytes as of this snapshot.
    #[inline]
    pub fn doc_raw(&self, doc_id: u64) -> Option<&[u8]> {
        if !is_doc_visible_at(&self.version, doc_id, self.snap_seq) {
            return None;
        }
        lookup_doc_raw_in_version(&self.version, doc_id)
    }

    /// Alias for [`Snapshot::doc_raw`].
    #[inline]
    pub fn get_raw(&self, doc_id: u64) -> Option<&[u8]> {
        self.doc_raw(doc_id)
    }

    /// Zero-copy point lookup of a document's UTF-8 JSON string as of this snapshot
    /// (zero UTF-8 re-validation for SSTable documents).
    #[inline]
    pub fn doc_str(&self, doc_id: u64) -> Option<&str> {
        if !is_doc_visible_at(&self.version, doc_id, self.snap_seq) {
            return None;
        }
        lookup_doc_str_in_version(&self.version, doc_id)
    }

    /// Materializes this snapshot into a single unified immutable flat SSTable [`Index`].
    pub fn to_index(&self) -> Result<Index> {
        let mut all_ssts: Vec<SstSegment> = self.version.sstables.clone();
        let field_names = &self.version.field_names;
        let field_specs = &self.version.field_specs;

        for seg in &self.version.frozen {
            if let Some(sst) = flush_one_mem_segment(
                seg,
                field_names,
                &self.version.mvcc,
                self.snap_seq,
            )? {
                all_ssts.push(sst);
            }
        }

        let mut active_segs: Vec<SstSegment> = Vec::new();
        for seg in self.version.active.stripes.iter() {
            let cap = seg.effective_doc_count();
            if cap == 0 {
                continue;
            }
            let (bytes, surviving_locals) =
                seg.table.flush_to_sstable_with_filter(field_names, |lid| {
                    if lid >= cap {
                        return true;
                    }
                    match seg.local_to_global(lid) {
                        Some(gid) => !is_doc_visible_at(&self.version, gid, self.snap_seq),
                        None => true,
                    }
                })?;
            if surviving_locals.is_empty() {
                continue;
            }
            let index = Index::from_bytes(bytes)?;
            let mut gids = Vec::with_capacity(surviving_locals.len());
            for lid in surviving_locals {
                if let Some(gid) = seg.local_to_global(lid) {
                    gids.push(gid);
                }
            }
            active_segs.push(SstSegment {
                seg_id: seg.seg_id,
                index: Arc::new(index),
                id_map: super::mvcc::IdMap::Explicit(gids),
                max_birth_seq: self.snap_seq,
            });
        }
        all_ssts.extend(active_segs);

        if all_ssts.is_empty() {
            return build_empty_index(field_specs);
        }

        let merged = compact_sstables_to_segment(
            &all_ssts,
            field_specs,
            &self.version.composite_specs,
            &self.version.fulltext_fields,
            1,
            &self.version.mvcc,
            self.snap_seq,
        )?;
        match merged {
            Some(seg) => Ok(Arc::try_unwrap(seg.index).unwrap_or_else(|arc| (*arc).clone())),
            None => build_empty_index(field_specs),
        }
    }

    /// Compacts this snapshot and streams it to `path` as a `JIDX0004` SSTable file.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        let index = self.to_index()?;
        index.save(path)
    }

    // ------------------------------------------------------------------------
    // Query Entry Points (100% Symmetric with `Index` & `ConcurrentIndex`)
    // ------------------------------------------------------------------------

    /// Starts a [`SnapshotQuery`] matching documents where `field <op> value`.
    ///
    /// Uses a zero-allocation lazy single-predicate representation when `field`
    /// is indexed and `op != Op::Ne`, so streaming visitors (`for_each_str`,
    /// `for_each_raw`, `for_each_doc_id`, `count`) incur zero heap allocations.
    #[inline]
    pub fn find<'a, 'v>(
        &'a self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        let val = value.into();
        if op != Op::Ne
            && let Some(field_idx) = self.version.field_index(field)
        {
            return SnapshotQuery {
                snap: self,
                state: QueryState {
                    matches: MatchState::SinglePred {
                        field_idx,
                        op,
                        value: InlineQueryValue::from_query_value(val),
                    },
                    order: None,
                    page: PageSpec::empty(),
                    steps: None,
                    composite_eq_prefix: None,
                    composite_order_col: None,
                },
            };
        }
        if op == Op::Eq
            && !self.version.composite_specs.is_empty()
            && let Some(spec) = find_composite_for_prefix(&self.version, &[field])
        {
            let ids = eval_composite_prefix_eq(self, &spec.name, std::slice::from_ref(&val));
            let next_col = spec.fields.get(1).cloned();
            return SnapshotQuery {
                snap: self,
                state: QueryState {
                    matches: MatchState::Ids(ids),
                    order: None,
                    page: PageSpec::empty(),
                    steps: Some(vec![PlanStep {
                        op: "COMPOSITE_PREFIX",
                        field: Some(spec.name.clone()),
                        strategy: PlanStrategy::CompositePrefixScan,
                        detail: format!("{field} = ?"),
                    }]),
                    composite_eq_prefix: Some(vec![(
                        field.to_owned(),
                        InlineQueryValue::from_query_value(val),
                    )]),
                    composite_order_col: next_col,
                },
            };
        }
        let (ids, strategy) = eval_predicate_multi(self, field, op, &val);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "FILTER",
                field: Some(field.to_owned()),
                strategy,
                detail: format!("{op}"),
            },
        )
    }

    /// Shorthand for `self.find(field, Op::Eq, value)`.
    #[inline]
    pub fn eq<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::Eq, value)
    }

    /// Shorthand for `self.find(field, Op::Ne, value)` (present non-null values `!= value`).
    #[inline]
    pub fn ne<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::Ne, value)
    }

    /// Starts a [`SnapshotQuery`] matching `NOT (field <op> value)` over present non-null docs.
    pub fn not<'a, 'v>(
        &'a self,
        field: &str,
        op: Op,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        let val = value.into();
        let ids = eval_not_multi(self, field, op, &val);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "NOT",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexComplement,
                detail: format!("NOT ({op})"),
            },
        )
    }

    /// Shorthand for `self.find(field, Op::Lt, value)`.
    #[inline]
    pub fn lt<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::Lt, value)
    }

    /// Shorthand for `self.find(field, Op::Lte, value)`.
    #[inline]
    pub fn lte<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::Lte, value)
    }

    /// Shorthand for `self.find(field, Op::Gt, value)`.
    #[inline]
    pub fn gt<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::Gt, value)
    }

    /// Shorthand for `self.find(field, Op::Gte, value)`.
    #[inline]
    pub fn gte<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::Gte, value)
    }

    /// Starts a [`SnapshotQuery`] matching `low <= field <= high` (inclusive).
    pub fn between<'a, 'v1, 'v2>(
        &'a self,
        field: &str,
        low: impl Into<QueryValue<'v1>>,
        high: impl Into<QueryValue<'v2>>,
    ) -> SnapshotQuery<'a> {
        let lo = low.into();
        let hi = high.into();
        let ids = eval_between_multi(self, field, &lo, &hi);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "FILTER",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexRange,
                detail: "BETWEEN".to_owned(),
            },
        )
    }

    /// Shorthand for case-sensitive glob matching (`*` / `?`).
    #[inline]
    pub fn like<'a>(&'a self, field: &str, pattern: &str) -> SnapshotQuery<'a> {
        self.find(field, Op::Like, pattern)
    }

    /// Shorthand for case-insensitive glob matching (`ILIKE`).
    #[inline]
    pub fn ilike<'a>(&'a self, field: &str, pattern: &str) -> SnapshotQuery<'a> {
        self.find(field, Op::ILike, pattern)
    }

    /// Shorthand for case-sensitive substring containment (`CONTAINS`).
    #[inline]
    pub fn contains<'a>(&'a self, field: &str, needle: &str) -> SnapshotQuery<'a> {
        self.find(field, Op::Contains, needle)
    }

    /// Starts a [`SnapshotQuery`] matching documents where `field` equals any value in `values` (`IN`).
    pub fn in_values<'a, 'v, I, V>(&'a self, field: &str, values: I) -> SnapshotQuery<'a>
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        let ids = eval_in_list_multi(self, field, &vals, false);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "IN",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexInList,
                detail: format!("IN ({} keys)", vals.len()),
            },
        )
    }

    /// Starts a [`SnapshotQuery`] matching present non-null documents where `field` is not in `values` (`NOT IN`).
    pub fn not_in<'a, 'v, I, V>(&'a self, field: &str, values: I) -> SnapshotQuery<'a>
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        let ids = eval_in_list_multi(self, field, &vals, true);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "NOT_IN",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexNotInList,
                detail: format!("NOT IN ({} keys)", vals.len()),
            },
        )
    }

    /// Starts a [`SnapshotQuery`] matching documents where `field` is present and non-null (`EXISTS`).
    pub fn exists<'a>(&'a self, field: &str) -> SnapshotQuery<'a> {
        let (ids, strat) = eval_presence_multi(self, field, PresenceMode::Exists);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "EXISTS",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: "EXISTS (present non-null)".to_owned(),
            },
        )
    }

    /// Starts a [`SnapshotQuery`] matching documents where `field` is explicitly JSON `null` (`IS_NULL`).
    pub fn is_null<'a>(&'a self, field: &str) -> SnapshotQuery<'a> {
        let (ids, strat) = eval_presence_multi(self, field, PresenceMode::IsNull);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "IS_NULL",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: "IS NULL".to_owned(),
            },
        )
    }

    /// Starts a [`SnapshotQuery`] matching documents that omit `field` entirely (`IS_MISSING`).
    pub fn is_missing<'a>(&'a self, field: &str) -> SnapshotQuery<'a> {
        let (ids, strat) = eval_presence_multi(self, field, PresenceMode::IsMissing);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "IS_MISSING",
                field: Some(field.to_owned()),
                strategy: strat,
                detail: "IS MISSING".to_owned(),
            },
        )
    }

    /// Starts a [`SnapshotQuery`] matching documents whose array field contains `value`.
    #[inline]
    pub fn array_contains<'a, 'v>(
        &'a self,
        field: &str,
        value: impl Into<QueryValue<'v>>,
    ) -> SnapshotQuery<'a> {
        self.find(field, Op::ArrayContains, value)
    }

    /// Starts a [`SnapshotQuery`] matching documents whose array field contains EVERY value in `values`.
    pub fn array_contains_all<'a, 'v, I, V>(&'a self, field: &str, values: I) -> SnapshotQuery<'a>
    where
        I: IntoIterator<Item = V>,
        V: Into<QueryValue<'v>>,
    {
        let vals: Vec<QueryValue<'v>> = values.into_iter().map(Into::into).collect();
        let ids = eval_array_contains_all_multi(self, field, &vals);
        SnapshotQuery::from_ids(
            self,
            ids,
            PlanStep {
                op: "ARRAY_ALL",
                field: Some(field.to_owned()),
                strategy: PlanStrategy::IndexArrayContainsAll,
                detail: format!("ARRAY_CONTAINS_ALL ({} keys)", vals.len()),
            },
        )
    }

    /// Starts a [`SnapshotQuery`] matching all visible documents in this snapshot.
    #[inline]
    pub fn all(&self) -> SnapshotQuery<'_> {
        SnapshotQuery {
            snap: self,
            state: QueryState {
                matches: MatchState::All,
                order: None,
                page: PageSpec::empty(),
                steps: None,
                composite_eq_prefix: None,
                composite_order_col: None,
            },
        }
    }

    /// Starts a [`SnapshotQuery`] over all visible documents ordered by `field`.
    #[inline]
    pub fn order_by(&self, field: &str, order: Order) -> SnapshotQuery<'_> {
        self.all().order_by(field, order)
    }
}

// ============================================================================
// Stack-SSO InlineQueryValue & Shared QueryState
// ============================================================================

/// Stack-allocated small-string-optimized scalar operand avoiding heap
/// allocation for all numeric/bool operands and UTF-8 strings `<= 24` bytes.
#[derive(Debug, Clone)]
pub(super) enum InlineQueryValue {
    Int(i64),
    Float(f64),
    Bool(bool),
    ShortStr { len: u8, buf: [u8; 24] },
    LongStr(String),
}

impl InlineQueryValue {
    #[inline]
    pub(super) fn from_query_value(val: QueryValue<'_>) -> Self {
        match val {
            QueryValue::Int(v) => Self::Int(v),
            QueryValue::Float(v) => Self::Float(v),
            QueryValue::Bool(v) => Self::Bool(v),
            QueryValue::Str(s) => {
                let bytes = s.as_bytes();
                if bytes.len() <= 24 {
                    let mut buf = [0u8; 24];
                    buf[..bytes.len()].copy_from_slice(bytes);
                    Self::ShortStr {
                        len: bytes.len() as u8,
                        buf,
                    }
                } else {
                    Self::LongStr(s.into_owned())
                }
            }
        }
    }

    #[inline]
    pub(super) fn as_query_value(&self) -> QueryValue<'_> {
        match self {
            Self::Int(v) => QueryValue::Int(*v),
            Self::Float(v) => QueryValue::Float(*v),
            Self::Bool(v) => QueryValue::Bool(*v),
            Self::ShortStr { len, buf } => {
                let s = std::str::from_utf8(&buf[..*len as usize])
                    .expect("InlineQueryValue::ShortStr always stores valid UTF-8");
                QueryValue::Str(std::borrow::Cow::Borrowed(s))
            }
            Self::LongStr(s) => QueryValue::Str(std::borrow::Cow::Borrowed(s.as_str())),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum MatchState {
    All,
    /// Zero-allocation lazy single-predicate filter for direct streaming fast paths.
    SinglePred {
        field_idx: usize,
        op: Op,
        value: InlineQueryValue,
    },
    /// Sorted, deduplicated global document IDs.
    Ids(Vec<u64>),
}

#[derive(Debug, Clone)]
pub(super) struct QueryState {
    pub(super) matches: MatchState,
    pub(super) order: Option<OrderSpec>,
    pub(super) page: PageSpec,
    /// Lazily materialized `EXPLAIN` step log (`None` avoids allocation on single-step queries).
    pub(super) steps: Option<Vec<PlanStep>>,
    /// Accumulated composite `EQ` prefix `(field, value)` pairs for multi-column pushdown.
    pub(super) composite_eq_prefix: Option<Vec<(String, InlineQueryValue)>>,
    /// Trailing composite column name whose sort order matches `CompositeRangeOrderPushdown`.
    pub(super) composite_order_col: Option<String>,
}

impl QueryState {
    pub(super) fn materialize_steps(&self, snap: &Snapshot) -> Vec<PlanStep> {
        if let Some(ref s) = self.steps {
            return s.clone();
        }
        match &self.matches {
            MatchState::All => vec![PlanStep {
                op: "SCAN",
                field: None,
                strategy: PlanStrategy::FullScan,
                detail: "all visible documents".to_owned(),
            }],
            MatchState::SinglePred {
                field_idx,
                op,
                value,
            } => {
                let field = snap.version.field_names[*field_idx].clone();
                if *op == Op::Eq
                    && !snap.version.composite_specs.is_empty()
                    && let Some(order_spec) = &self.order
                    && let Some(spec) =
                        find_composite_for_prefix(&snap.version, &[field.as_str(), &order_spec.field])
                {
                    return vec![PlanStep {
                        op: "COMPOSITE_PREFIX",
                        field: Some(spec.name.clone()),
                        strategy: PlanStrategy::CompositePrefixScan,
                        detail: format!("{field} = ?"),
                    }];
                }
                let qv = value.as_query_value();
                vec![PlanStep {
                    op: "FILTER",
                    field: Some(field),
                    strategy: classify_op_strategy(*op, &qv),
                    detail: format!("{op}"),
                }]
            }
            MatchState::Ids(_) => Vec::new(),
        }
    }

    fn ensure_steps_mut(&mut self, snap: &Snapshot) -> &mut Vec<PlanStep> {
        if self.steps.is_none() {
            self.steps = Some(self.materialize_steps(snap));
        }
        self.steps.as_mut().expect("steps initialized")
    }

    pub(super) fn materialize_ids(&mut self, snap: &Snapshot) {
        if let MatchState::SinglePred {
            field_idx,
            op,
            value,
        } = &self.matches
        {
            let field = snap.version.field_names[*field_idx].as_str();
            let qv = value.as_query_value();
            let (ids, _) = eval_predicate_multi(snap, field, *op, &qv);
            self.matches = MatchState::Ids(ids);
        }
    }

    pub(super) fn intersect_with(&mut self, snap: &Snapshot, rhs: Vec<u64>, step: PlanStep) {
        self.ensure_steps_mut(snap).push(step);
        self.materialize_ids(snap);
        if rhs.is_empty() {
            self.matches = MatchState::Ids(Vec::new());
            return;
        }
        match &self.matches {
            MatchState::All => self.matches = MatchState::Ids(rhs),
            MatchState::Ids(lhs) => {
                if lhs.is_empty() {
                    return;
                }
                self.matches = MatchState::Ids(intersect_sorted(lhs, &rhs));
            }
            MatchState::SinglePred { .. } => unreachable!(),
        }
    }

    pub(super) fn union_with(&mut self, snap: &Snapshot, rhs: Vec<u64>, step: PlanStep) {
        self.ensure_steps_mut(snap).push(step);
        self.materialize_ids(snap);
        if rhs.is_empty() {
            return;
        }
        match &self.matches {
            MatchState::All => {}
            MatchState::Ids(lhs) => {
                self.matches = MatchState::Ids(union_sorted(lhs, &rhs));
            }
            MatchState::SinglePred { .. } => unreachable!(),
        }
    }
}
