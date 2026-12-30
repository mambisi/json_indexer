//! Fallback `ORDER BY` + pagination for unindexed JSON fields, preserving
//! deterministic `(key <dir>, doc_id ASC)` tie-breaking, lossless `i64 > 2^53`
//! numeric ordering, and `Value < EmptyArray < Null < Missing` placement.

use std::borrow::Cow;
use std::cmp::Ordering;

use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields};
use crate::format::SstableView;
use crate::num::{NumberKey, cmp_int_float, encode_f64};

use super::order::PageSpec;
use super::types::{Cursor, CursorKind, Order, QueryValue};

/// Exact lossless sort key for unindexed JSON fields (preserves exact `i64`
/// ordering above $2^{53}$ via [`cmp_int_float`]).
#[derive(Debug, Clone)]
enum DynamicSortKey<'a> {
    Bool(bool),
    Num(NumberKey),
    Str(Cow<'a, str>),
}

impl DynamicSortKey<'_> {
    #[inline]
    const fn rank(&self) -> u8 {
        match self {
            Self::Bool(_) => 0,
            Self::Num(_) => 1,
            Self::Str(_) => 2,
        }
    }

    fn cmp_key(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => a.cmp(b),
            (Self::Num(a), Self::Num(b)) => match (*a, *b) {
                (NumberKey::Int(x), NumberKey::Int(y)) => x.cmp(&y),
                (NumberKey::Int(x), NumberKey::Float(y)) => cmp_int_float(x, y),
                (NumberKey::Float(x), NumberKey::Int(y)) => cmp_int_float(y, x).reverse(),
                (NumberKey::Float(x), NumberKey::Float(y)) => encode_f64(x).cmp(&encode_f64(y)),
            },
            (Self::Str(a), Self::Str(b)) => a.cmp(b),
            _ => self.rank().cmp(&other.rank()),
        }
    }

    fn into_cursor(self, id: u32) -> Cursor {
        let qv = match self {
            Self::Bool(b) => QueryValue::Bool(b),
            Self::Num(NumberKey::Int(i)) => QueryValue::Int(i),
            Self::Num(NumberKey::Float(f)) => QueryValue::Float(f),
            Self::Str(s) => QueryValue::Str(Cow::Owned(s.into_owned())),
        };
        Cursor::value(qv, id as u64)
    }

    fn from_query_value(v: &QueryValue<'_>) -> Self {
        match v {
            QueryValue::Bool(b) => Self::Bool(*b),
            QueryValue::Int(i) => Self::Num(NumberKey::Int(*i)),
            QueryValue::Float(f) => Self::Num(NumberKey::Float(*f)),
            QueryValue::Str(s) => Self::Str(Cow::Owned(s.as_ref().to_owned())),
        }
    }
}

/// Fallback `ORDER BY` + pagination for unindexed JSON paths, preserving exact
/// `(key <order>, doc_id ASC)` tie-breaking, `Value < EmptyArray < Null < Missing`,
/// and lossless `i64 > 2^53` ordering.
pub(crate) fn sort_by_unindexed_field(
    view: &SstableView<'_>,
    candidates: &[u32],
    field: &str,
    order: Order,
    page: &PageSpec,
    mut on_emit: impl FnMut(u32, Option<Cursor>),
) {
    let limit = page.max_take();
    if limit == 0 || candidates.is_empty() {
        return;
    }

    let trie = PathTrie::new(&[field]);
    let mut scratch = vec![None];
    let mut with_key: Vec<(DynamicSortKey<'_>, u32)> = Vec::with_capacity(candidates.len());
    let mut empty_arrays: Vec<u32> = Vec::new();
    let mut nulls: Vec<u32> = Vec::new();
    let mut missing: Vec<u32> = Vec::new();

    for &id in candidates {
        let extracted = view.doc_bytes(id).and_then(|raw| {
            let _ = extract_fields(raw, &trie, &mut scratch);
            scratch[0].take()
        });
        match extracted {
            Some(ExtractedValue::Int(i)) => {
                with_key.push((DynamicSortKey::Num(NumberKey::Int(i)), id));
            }
            Some(ExtractedValue::Float(f)) => {
                with_key.push((DynamicSortKey::Num(NumberKey::Float(f)), id));
            }
            Some(ExtractedValue::Str(s)) => with_key.push((DynamicSortKey::Str(s), id)),
            Some(ExtractedValue::Bool(b)) => with_key.push((DynamicSortKey::Bool(b), id)),
            Some(ExtractedValue::Array(elems)) => {
                let mut best: Option<DynamicSortKey<'_>> = None;
                for elem in elems {
                    let dk = match elem {
                        ScalarValue::Int(i) => DynamicSortKey::Num(NumberKey::Int(i)),
                        ScalarValue::Float(f) => DynamicSortKey::Num(NumberKey::Float(f)),
                        ScalarValue::Str(s) => DynamicSortKey::Str(s),
                        ScalarValue::Bool(b) => DynamicSortKey::Bool(b),
                    };
                    let replace = match &best {
                        None => true,
                        Some(cur) => match order {
                            Order::Asc => dk.cmp_key(cur) == Ordering::Less,
                            Order::Desc => dk.cmp_key(cur) == Ordering::Greater,
                        },
                    };
                    if replace {
                        best = Some(dk);
                    }
                }
                match best {
                    Some(dk) => with_key.push((dk, id)),
                    None => empty_arrays.push(id),
                }
            }
            Some(ExtractedValue::Null) => nulls.push(id),
            None => missing.push(id),
        }
    }

    match order {
        Order::Asc => {
            with_key.sort_unstable_by(|a, b| a.0.cmp_key(&b.0).then_with(|| a.1.cmp(&b.1)));
        }
        Order::Desc => {
            with_key.sort_unstable_by(|a, b| b.0.cmp_key(&a.0).then_with(|| a.1.cmp(&b.1)));
        }
    }
    empty_arrays.sort_unstable();
    nulls.sort_unstable();
    missing.sort_unstable();

    let cursor_key = page
        .cursor
        .as_deref()
        .and_then(|c| c.key.as_ref().map(DynamicSortKey::from_query_value));
    let mut skipped = 0usize;
    let mut emitted = 0usize;

    let mut emit = |id: u32, cur: Cursor| -> bool {
        if skipped < page.offset {
            skipped += 1;
            return true;
        }
        on_emit(id, Some(cur));
        emitted += 1;
        emitted < limit
    };

    let c_kind = page.cursor.as_deref().map(|c| c.kind);
    if matches!(c_kind, None | Some(CursorKind::Value)) {
        for (dk, id) in with_key {
            if let (Some(cur), Some(ck)) = (page.cursor.as_deref(), cursor_key.as_ref()) {
                let ord = match order {
                    Order::Asc => dk.cmp_key(ck),
                    Order::Desc => ck.cmp_key(&dk),
                };
                if ord == Ordering::Less || (ord == Ordering::Equal && (id as u64) <= cur.doc_id) {
                    continue;
                }
            }
            let cur = dk.into_cursor(id);
            if !emit(id, cur) {
                return;
            }
        }
    }
    if matches!(c_kind, None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray)) {
        let after = page
            .cursor
            .as_deref()
            .filter(|c| c.kind == CursorKind::EmptyArray)
            .map(|c| c.doc_id);
        for id in empty_arrays {
            if after.is_some_and(|a| (id as u64) <= a) {
                continue;
            }
            if !emit(id, Cursor::empty_array(id as u64)) {
                return;
            }
        }
    }
    if matches!(
        c_kind,
        None | Some(CursorKind::Value) | Some(CursorKind::EmptyArray) | Some(CursorKind::Null)
    ) {
        let after = page
            .cursor
            .as_deref()
            .filter(|c| c.kind == CursorKind::Null)
            .map(|c| c.doc_id);
        for id in nulls {
            if after.is_some_and(|a| (id as u64) <= a) {
                continue;
            }
            if !emit(id, Cursor::null(id as u64)) {
                return;
            }
        }
    }
    let after = page
        .cursor
        .as_deref()
        .filter(|c| c.kind == CursorKind::Missing)
        .map(|c| c.doc_id);
    for id in missing {
        if after.is_some_and(|a| (id as u64) <= a) {
            continue;
        }
        if !emit(id, Cursor::missing(id as u64)) {
            return;
        }
    }
}
