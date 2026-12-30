//! Lock-free-read composite multi-column index stored inside a [`super::MemTable`].
//!
//! Stores lexicographically ordered multi-column tuples `(col_0, col_1, ..., doc_id ASC)`
//! inside a paged-arena [`SkipList`], supporting $O(\log N)$ prefix equality scans,
//! fused `EQ prefix + range` scans (already sorted by the trailing range column),
//! and $O(N)$ sorted iteration for flushes to `JIDX0005` composite SSTables.

use std::cmp::Ordering as CmpOrdering;

use crate::error::Result;
use crate::extract::ExtractedValue;
use crate::format::{CompositeColumn, CompositeVal, FieldType, SstableWriter, prefix8};
use crate::num::{NumberKey, TotalNumber};
use crate::query::{Op, QueryValue};

use super::skiplist::{SkipList, StringKey};
use super::store::PagedAtomicBitmap;

/// Configuration for a named composite multi-column index on a [`super::MemTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompositeIndexSpec {
    /// Unique composite index name (e.g. `"region_latency"`).
    pub name: String,
    /// Ordered list of dot-separated JSON field paths forming the composite key.
    pub fields: Vec<String>,
}

/// A single typed scalar component inside a [`CompositeKey`].
///
/// Orders non-null values before [`Self::Null`] and [`Self::Null`] before
/// [`Self::Missing`] (`NULLS LAST`), matching deterministic cursor semantics.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CompositeKeyVal {
    /// Lossless numeric component (`Int` or `Float`, ordered by `NumberKey::cmp_total`).
    Number(TotalNumber),
    /// Boolean component (`false` < `true`).
    Bool(bool),
    /// UTF-8 string component with inline `prefix8`.
    Str(StringKey),
    /// Explicit JSON `null` (sorts after non-null values).
    Null,
    /// Field absent from document (sorts last, after `Null`).
    Missing,
}

impl CompositeKeyVal {
    #[inline]
    const fn rank(&self) -> u8 {
        match self {
            Self::Bool(_) => 0,
            Self::Number(_) => 1,
            Self::Str(_) => 2,
            Self::Null => 3,
            Self::Missing => 4,
        }
    }

    /// Converts an extracted field slot into a [`CompositeKeyVal`].
    ///
    /// Multi-valued arrays are not scalar composite keys and map to [`Self::Missing`].
    pub(crate) fn from_extracted(slot: Option<&ExtractedValue<'_>>) -> Self {
        match slot {
            None => Self::Missing,
            Some(ExtractedValue::Null) => Self::Null,
            Some(ExtractedValue::Bool(b)) => Self::Bool(*b),
            Some(ExtractedValue::Int(i)) => Self::Number(TotalNumber(NumberKey::Int(*i))),
            Some(ExtractedValue::Float(f)) => Self::Number(TotalNumber(NumberKey::Float(*f))),
            Some(ExtractedValue::Str(s)) => Self::Str(StringKey::new(s.as_ref())),
            Some(ExtractedValue::Array(_)) => Self::Missing,
        }
    }

    /// Compares this component against a borrowed [`QueryValue`] without allocating.
    #[inline]
    pub(crate) fn cmp_query_value(&self, q: &QueryValue<'_>) -> CmpOrdering {
        match (self, q) {
            (Self::Bool(a), QueryValue::Bool(b)) => a.cmp(b),
            (Self::Number(a), QueryValue::Int(b)) => a.cmp(&TotalNumber(NumberKey::Int(*b))),
            (Self::Number(a), QueryValue::Float(b)) => a.cmp(&TotalNumber(NumberKey::Float(*b))),
            (Self::Str(a), QueryValue::Str(b)) => {
                let s = b.as_ref();
                a.cmp_str(prefix8(s.as_bytes()), s)
            }
            (lhs, rhs) => {
                let rhs_rank = match rhs {
                    QueryValue::Bool(_) => 0,
                    QueryValue::Int(_) | QueryValue::Float(_) => 1,
                    QueryValue::Str(_) => 2,
                };
                lhs.rank().cmp(&rhs_rank)
            }
        }
    }

    /// Converts a scalar [`CompositeKeyVal`] to a borrowed [`CompositeVal`] for SSTable flush.
    #[inline]
    pub(crate) fn to_composite_val(&self) -> Option<CompositeVal<'_>> {
        match self {
            Self::Bool(b) => Some(CompositeVal::Bool(*b)),
            Self::Number(tn) => Some(CompositeVal::from_number(tn.0)),
            Self::Str(s) => Some(CompositeVal::Str(s.as_str())),
            Self::Null | Self::Missing => None,
        }
    }

    /// Returns `true` iff this component is a finite/non-NaN concrete value matching `q`'s type.
    #[inline]
    pub(crate) fn matches_type(&self, q: &QueryValue<'_>) -> bool {
        matches!(
            (self, q),
            (Self::Bool(_), QueryValue::Bool(_))
                | (Self::Number(_), QueryValue::Int(_) | QueryValue::Float(_))
                | (Self::Str(_), QueryValue::Str(_))
        )
    }
}

impl PartialOrd for CompositeKeyVal {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<CmpOrdering> {
        Some(self.cmp(other))
    }
}

impl Ord for CompositeKeyVal {
    #[inline]
    fn cmp(&self, other: &Self) -> CmpOrdering {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Number(a), Self::Number(b)) => a.cmp(b),
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            (Self::Null, Self::Null) | (Self::Missing, Self::Missing) => CmpOrdering::Equal,
            (a, b) => a.rank().cmp(&b.rank()),
        }
    }
}

/// Multi-column composite key tuple ordered lexicographically across columns.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct CompositeKey {
    /// Ordered column values matching [`CompositeIndexSpec::fields`].
    pub values: Box<[CompositeKeyVal]>,
}

impl CompositeKey {
    /// Compares the leading `prefix.len()` columns of this tuple against `prefix`.
    #[inline]
    pub(crate) fn cmp_prefix(&self, prefix: &[QueryValue<'_>]) -> CmpOrdering {
        for (col, q) in self.values.iter().zip(prefix.iter()) {
            let ord = col.cmp_query_value(q);
            if ord != CmpOrdering::Equal {
                return ord;
            }
        }
        CmpOrdering::Equal
    }

    /// Compares `eq_prefix` followed by `bound` on column `eq_prefix.len()`.
    #[inline]
    pub(crate) fn cmp_prefix_and_col(
        &self,
        eq_prefix: &[QueryValue<'_>],
        bound: &QueryValue<'_>,
    ) -> CmpOrdering {
        let p = self.cmp_prefix(eq_prefix);
        if p != CmpOrdering::Equal {
            return p;
        }
        match self.values.get(eq_prefix.len()) {
            Some(col) => col.cmp_query_value(bound),
            None => CmpOrdering::Less,
        }
    }
}

/// Live lock-free-readable composite multi-column SkipList inside a [`super::MemTable`].
#[derive(Debug)]
pub(crate) struct CompositeMemIndex {
    pub(crate) name: String,
    pub(crate) fields: Vec<String>,
    pub(crate) col_indices: Vec<usize>,
    pub(crate) list: SkipList<CompositeKey>,
}

impl CompositeMemIndex {
    pub(crate) fn new(name: String, fields: Vec<String>, col_indices: Vec<usize>) -> Self {
        Self {
            name,
            fields,
            col_indices,
            list: SkipList::new(),
        }
    }

    /// Lock-free prefix equality scan (`c0 == v0 AND ... AND c_{k-1} == v_{k-1}`).
    pub(crate) fn for_each_prefix_eq(
        &self,
        prefix: &[QueryValue<'_>],
        tombstones: &PagedAtomicBitmap,
        mut f: impl FnMut(u32),
    ) {
        if prefix.is_empty() || prefix.len() > self.fields.len() {
            return;
        }
        if prefix
            .iter()
            .any(|v| matches!(v, QueryValue::Float(fv) if fv.is_nan()))
        {
            return;
        }
        self.list.for_each_eq_by(
            |k| k.cmp_prefix(prefix),
            |_, id| {
                if !tombstones.is_set(id) {
                    f(id);
                }
            },
        );
    }

    /// Lock-free fused `EQ prefix + range` scan on column `eq_prefix.len()`.
    ///
    /// Emits matching live `local_id`s already ordered by the range column ascending!
    pub(crate) fn for_each_prefix_eq_and_range(
        &self,
        eq_prefix: &[QueryValue<'_>],
        op: Op,
        bound: &QueryValue<'_>,
        tombstones: &PagedAtomicBitmap,
        mut f: impl FnMut(u32),
    ) {
        let range_col = eq_prefix.len();
        if range_col >= self.fields.len() {
            return;
        }
        if eq_prefix
            .iter()
            .any(|v| matches!(v, QueryValue::Float(fv) if fv.is_nan()))
            || matches!(bound, QueryValue::Float(fv) if fv.is_nan())
        {
            return;
        }
        let pos_inf = TotalNumber(NumberKey::Float(f64::INFINITY));
        let emit = |k: &CompositeKey, id: u32| {
            if tombstones.is_set(id) {
                return;
            }
            let Some(val) = k.values.get(range_col) else {
                return;
            };
            if !val.matches_type(bound) {
                return;
            }
            if matches!(val, CompositeKeyVal::Number(n) if *n > pos_inf) {
                return;
            }
            f(id);
        };

        match op {
            Op::Eq => {
                self.list
                    .for_each_eq_by(|k| k.cmp_prefix_and_col(eq_prefix, bound), emit);
            }
            Op::Lt => {
                self.list.for_each_between_by(
                    |k| k.cmp_prefix(eq_prefix),
                    |k| match k.cmp_prefix_and_col(eq_prefix, bound) {
                        CmpOrdering::Less => CmpOrdering::Less,
                        _ => CmpOrdering::Greater,
                    },
                    emit,
                );
            }
            Op::Lte => {
                self.list.for_each_between_by(
                    |k| k.cmp_prefix(eq_prefix),
                    |k| k.cmp_prefix_and_col(eq_prefix, bound),
                    emit,
                );
            }
            Op::Gt => {
                self.list.for_each_between_by(
                    |k| match k.cmp_prefix_and_col(eq_prefix, bound) {
                        CmpOrdering::Greater => CmpOrdering::Greater,
                        _ => CmpOrdering::Less,
                    },
                    |k| k.cmp_prefix(eq_prefix),
                    emit,
                );
            }
            Op::Gte => {
                self.list.for_each_between_by(
                    |k| k.cmp_prefix_and_col(eq_prefix, bound),
                    |k| k.cmp_prefix(eq_prefix),
                    emit,
                );
            }
            _ => {}
        }
    }

    /// Flushes all live entries of this composite SkipList into `writer` in $O(N)$
    /// sorted order (zero re-sorting), remapping `old_id -> remap[old_id]`.
    pub(crate) fn flush_to_writer(
        &self,
        writer: &mut SstableWriter,
        remap: &[u32],
    ) -> Result<()> {
        let num_cols = self.fields.len();
        let mut live_rows: Vec<(&CompositeKey, u32)> = Vec::new();
        let mut inferred: Vec<Option<FieldType>> = vec![None; num_cols];

        for (key, old_id) in self.list.iter() {
            let Some(&new_id) = remap.get(old_id as usize) else {
                continue;
            };
            if new_id == u32::MAX {
                continue;
            }
            if key.values.len() != num_cols
                || key.values.iter().any(|v| v.to_composite_val().is_none())
            {
                continue;
            }
            for (ci, val) in key.values.iter().enumerate() {
                let ty = match val {
                    CompositeKeyVal::Bool(_) => FieldType::Bool,
                    CompositeKeyVal::Str(_) => FieldType::String,
                    CompositeKeyVal::Number(tn) => match tn.0 {
                        NumberKey::Int(_) => FieldType::Int,
                        NumberKey::Float(_) => FieldType::Float,
                    },
                    CompositeKeyVal::Null | CompositeKeyVal::Missing => continue,
                };
                inferred[ci] = match (inferred[ci], ty) {
                    (None, t) => Some(t),
                    (Some(FieldType::Int), FieldType::Float)
                    | (Some(FieldType::Float), FieldType::Int) => Some(FieldType::Float),
                    (Some(a), _) => Some(a),
                };
            }
            live_rows.push((key, new_id));
        }

        let field_types: Vec<FieldType> = inferred
            .into_iter()
            .map(|t| t.unwrap_or(FieldType::String))
            .collect();
        let field_refs: Vec<&str> = self.fields.iter().map(String::as_str).collect();
        let mut values: Vec<CompositeVal<'_>> = Vec::with_capacity(live_rows.len() * num_cols);
        let mut doc_ids: Vec<u32> = Vec::with_capacity(live_rows.len());

        for (key, new_id) in live_rows {
            for val in key.values.iter() {
                values.push(
                    val.to_composite_val()
                        .expect("non-null scalar composite value pre-filtered"),
                );
            }
            doc_ids.push(new_id);
        }

        writer.add_composite_index(&CompositeColumn {
            name: self.name.as_str(),
            fields: &field_refs,
            field_types: &field_types,
            values: &values,
            doc_ids: &doc_ids,
        })
    }

    /// Lock-free fused `EQ prefix + inclusive BETWEEN` scan on column `eq_prefix.len()`.
    pub(crate) fn for_each_prefix_eq_and_between(
        &self,
        eq_prefix: &[QueryValue<'_>],
        low: &QueryValue<'_>,
        high: &QueryValue<'_>,
        tombstones: &PagedAtomicBitmap,
        mut f: impl FnMut(u32),
    ) {
        let range_col = eq_prefix.len();
        if range_col >= self.fields.len() {
            return;
        }
        if eq_prefix
            .iter()
            .any(|v| matches!(v, QueryValue::Float(fv) if fv.is_nan()))
            || matches!(low, QueryValue::Float(fv) if fv.is_nan())
            || matches!(high, QueryValue::Float(fv) if fv.is_nan())
        {
            return;
        }
        self.list.for_each_between_by(
            |k| k.cmp_prefix_and_col(eq_prefix, low),
            |k| k.cmp_prefix_and_col(eq_prefix, high),
            |k, id| {
                if !tombstones.is_set(id)
                    && k.values
                        .get(range_col)
                        .is_some_and(|v| v.matches_type(low))
                {
                    f(id);
                }
            },
        );
    }
}
