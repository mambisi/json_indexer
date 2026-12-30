//! Secondary predicate evaluators for static [`crate::Index`] queries:
//! `NE`, `NOT`, `IN`, `NOT IN`, `ARRAY_CONTAINS_ALL`, `BETWEEN`, and 3-state
//! presence (`EXISTS`, `IS_NULL`, `IS_MISSING`).

use std::ops::Range;

use crate::extract::{ExtractedValue, PathTrie, extract_fields};
use crate::format::{DocIds, FieldId, FieldTable, IntTable, SstableView};
use crate::num::NumberKey;
use crate::set_ops::{difference_sorted, intersect_sorted};

use super::eval::{MatchSet, eval_predicate_by_id};
use super::types::{Op, PlanStrategy, QueryValue};

/// Evaluates `field != value` via $O(\log N)$ index complement (no full-scan
/// fallback), excluding explicit `null` and missing documents.
pub(crate) fn eval_ne_table<'a>(
    field_id: FieldId,
    table: FieldTable<'a>,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    if table.is_multivalue() {
        let present: Vec<u32> = table.iter_present_doc_ids().collect();
        let eq_ids: Vec<u32> = match (table, value) {
            (FieldTable::Int(t), &QueryValue::Int(v)) => t.eq(v).to_vec(),
            (FieldTable::Int(t), &QueryValue::Float(v)) if v.fract() == 0.0 => {
                t.eq(v as i64).to_vec()
            }
            (FieldTable::Float(t), &QueryValue::Float(v)) => {
                t.eq_number(NumberKey::Float(v)).to_vec()
            }
            (FieldTable::Float(t), &QueryValue::Int(v)) => t.eq_number(NumberKey::Int(v)).to_vec(),
            (FieldTable::Bool(t), &QueryValue::Bool(v)) => t.eq(v).to_vec(),
            (FieldTable::String(t), QueryValue::Str(v)) => t.eq(v.as_ref()).to_vec(),
            _ => Vec::new(),
        };
        let ids = difference_sorted(&present, &eq_ids);
        return (
            MatchSet::Vec {
                ids,
                ordered_by: None,
                sorted_by_doc_id: true,
            },
            PlanStrategy::IndexComplement,
        );
    }

    let (r1, r2) = match (table, value) {
        (FieldTable::Int(t), &QueryValue::Int(v)) => t.ne_ranges(v),
        (FieldTable::Int(t), &QueryValue::Float(v)) => {
            const MIN_I64_F64: f64 = -9_223_372_036_854_775_808.0;
            const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
            if v.is_finite() && v.fract() == 0.0 && (MIN_I64_F64..TWO_POW_63).contains(&v) {
                t.ne_ranges(v as i64)
            } else {
                (0..t.len(), t.len()..t.len())
            }
        }
        (FieldTable::Float(t), &QueryValue::Float(v)) => t.ne_number_ranges(NumberKey::Float(v)),
        (FieldTable::Float(t), &QueryValue::Int(v)) => t.ne_number_ranges(NumberKey::Int(v)),
        (FieldTable::Bool(t), &QueryValue::Bool(v)) => t.ne_ranges(v),
        (FieldTable::String(t), QueryValue::Str(v)) => t.ne_ranges(v.as_ref()),
        // Different scalar type than the column: every present non-null value is != value.
        _ => (0..table.len(), table.len()..table.len()),
    };

    let all_ids = table.doc_ids();
    let ms = if r1.is_empty() && r2.is_empty() {
        MatchSet::empty()
    } else if r2.is_empty() {
        MatchSet::Slice {
            field_id,
            ids: all_ids.slice(r1.clone()),
            sorted_by_doc_id: false,
            rank_range: matches!(table, FieldTable::Int(_) | FieldTable::Float(_)).then_some(r1),
        }
    } else if r1.is_empty() {
        MatchSet::Slice {
            field_id,
            ids: all_ids.slice(r2.clone()),
            sorted_by_doc_id: false,
            rank_range: matches!(table, FieldTable::Int(_) | FieldTable::Float(_)).then_some(r2),
        }
    } else {
        MatchSet::TwoSlices {
            field_id,
            first: all_ids.slice(r1),
            second: all_ids.slice(r2),
        }
    };
    (ms, PlanStrategy::IndexComplement)
}

/// Evaluates `NOT (field <op> value)` via index complement over present non-null
/// documents (algebraic inversion for range ops, complement over `present` for text/array ops).
pub(crate) fn eval_not_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
    op: Op,
    value: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };
    if !table.is_multivalue() {
        let inverted = match op {
            Op::Eq => Some(Op::Ne),
            Op::Ne => Some(Op::Eq),
            Op::Lt => Some(Op::Gte),
            Op::Lte => Some(Op::Gt),
            Op::Gt => Some(Op::Lte),
            Op::Gte => Some(Op::Lt),
            _ => None,
        };
        if let Some(inv) = inverted {
            let (ms, _) = eval_predicate_by_id(view, field_id, inv, value);
            return (ms, PlanStrategy::IndexComplement);
        }
    }

    let (matched, _) = eval_predicate_by_id(view, field_id, op, value);
    let matched_sorted = matched.into_sorted_doc_ids(view);
    let present: Vec<u32> = table.iter_present_doc_ids().collect();
    let ids = difference_sorted(&present, &matched_sorted);
    (
        MatchSet::Vec {
            ids,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        PlanStrategy::IndexComplement,
    )
}

/// Evaluates `field IN (values)` or `field NOT IN (values)` using sorted,
/// deduplicated monotonic narrowing binary search.
pub(crate) fn eval_in_list_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
    values: &[QueryValue<'_>],
    negate: bool,
) -> (MatchSet<'a>, PlanStrategy) {
    let strat = if negate {
        PlanStrategy::IndexNotInList
    } else {
        PlanStrategy::IndexInList
    };
    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };

    if values.is_empty() {
        if negate {
            let (ms, _) = eval_exists_by_id(view, field_id);
            return (ms, strat);
        }
        return (MatchSet::empty(), PlanStrategy::Empty);
    }

    let ranges = match table {
        FieldTable::Int(t) => {
            let mut keys: Vec<i64> = values
                .iter()
                .filter_map(|v| match *v {
                    QueryValue::Int(i) => Some(i),
                    QueryValue::Float(f)
                        if f.is_finite()
                            && f.fract() == 0.0
                            && (-9_223_372_036_854_775_808.0..9_223_372_036_854_775_808.0)
                                .contains(&f) =>
                    {
                        Some(f as i64)
                    }
                    _ => None,
                })
                .collect();
            keys.sort_unstable();
            keys.dedup();
            if negate && !table.is_multivalue() {
                t.not_in_ranges_sorted(&keys)
            } else {
                t.in_ranges_sorted(&keys)
            }
        }
        FieldTable::Float(t) => {
            let mut keys: Vec<NumberKey> = values
                .iter()
                .filter_map(|v| match *v {
                    QueryValue::Float(f) => Some(NumberKey::Float(f)),
                    QueryValue::Int(i) => Some(NumberKey::Int(i)),
                    _ => None,
                })
                .collect();
            keys.sort_unstable_by(|a, b| a.cmp_total(b));
            keys.dedup_by(|a, b| a.cmp_total(b) == std::cmp::Ordering::Equal);
            if negate && !table.is_multivalue() {
                t.not_in_number_ranges_sorted(&keys)
            } else {
                t.in_number_ranges_sorted(&keys)
            }
        }
        FieldTable::Bool(t) => {
            let mut keys: Vec<bool> = values
                .iter()
                .filter_map(|v| match *v {
                    QueryValue::Bool(b) => Some(b),
                    _ => None,
                })
                .collect();
            keys.sort_unstable();
            keys.dedup();
            if negate && !table.is_multivalue() {
                t.not_in_ranges_sorted(&keys)
            } else {
                t.in_ranges_sorted(&keys)
            }
        }
        FieldTable::String(t) => {
            let mut keys: Vec<&str> = values
                .iter()
                .filter_map(|v| match v {
                    QueryValue::Str(s) => Some(s.as_ref()),
                    _ => None,
                })
                .collect();
            keys.sort_unstable();
            keys.dedup();
            if negate && !table.is_multivalue() {
                t.not_in_ranges_sorted(&keys)
            } else {
                t.in_ranges_sorted(&keys)
            }
        }
    };

    let doc_ids = table.doc_ids();
    let total: usize = ranges.iter().map(Range::len).sum();
    let mut ids = Vec::with_capacity(total);
    for r in ranges {
        doc_ids.slice(r).copy_into(&mut ids);
    }

    if table.is_multivalue() {
        ids.sort_unstable();
        ids.dedup();
        if negate {
            let present: Vec<u32> = table.iter_present_doc_ids().collect();
            ids = difference_sorted(&present, &ids);
        }
        return (
            MatchSet::Vec {
                ids,
                ordered_by: None,
                sorted_by_doc_id: true,
            },
            strat,
        );
    }

    (
        MatchSet::Vec {
            ids,
            ordered_by: Some(field_id),
            sorted_by_doc_id: false,
        },
        strat,
    )
}

/// Evaluates `ARRAY_CONTAINS_ALL(field, values)` via smallest-first galloping
/// intersection over deduplicated posting lists.
pub(crate) fn eval_array_contains_all_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
    values: &[QueryValue<'_>],
) -> (MatchSet<'a>, PlanStrategy) {
    if values.is_empty() {
        return (MatchSet::empty(), PlanStrategy::Empty);
    }
    let Some(_) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };

    let mut lists: Vec<DocIds<'a>> = Vec::with_capacity(values.len());
    for val in values {
        let (ms, _) = eval_predicate_by_id(view, field_id, Op::ArrayContains, val);
        match ms {
            MatchSet::Slice { ids, .. } => {
                if ids.is_empty() {
                    return (MatchSet::empty(), PlanStrategy::IndexArrayContainsAll);
                }
                lists.push(ids);
            }
            _ => return (MatchSet::empty(), PlanStrategy::IndexArrayContainsAll),
        }
    }

    lists.sort_unstable_by_key(DocIds::len);
    let mut acc = lists[0].to_vec();
    for list in &lists[1..] {
        if acc.is_empty() {
            break;
        }
        let next = list.to_vec();
        acc = intersect_sorted(&acc, &next);
    }
    (
        MatchSet::Vec {
            ids: acc,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        PlanStrategy::IndexArrayContainsAll,
    )
}

/// Evaluates `EXISTS(field)` (present, non-null) using column presence bitmaps.
pub(crate) fn eval_exists_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
) -> (MatchSet<'a>, PlanStrategy) {
    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };
    if table.presence().is_all_present() {
        return (MatchSet::All, PlanStrategy::IndexPresenceBitmap);
    }
    if !table.is_multivalue() && table.present_doc_count() == table.len() {
        let rr = matches!(table, FieldTable::Int(_) | FieldTable::Float(_)).then_some(0..table.len());
        return (
            MatchSet::Slice {
                field_id,
                ids: table.doc_ids(),
                sorted_by_doc_id: false,
                rank_range: rr,
            },
            PlanStrategy::IndexPresenceBitmap,
        );
    }
    let ids: Vec<u32> = table.iter_present_doc_ids().collect();
    (
        MatchSet::Vec {
            ids,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        PlanStrategy::IndexPresenceBitmap,
    )
}

/// Evaluates `IS_NULL(field)` using the column's explicit `null_bitmap`.
pub(crate) fn eval_is_null_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
) -> (MatchSet<'a>, PlanStrategy) {
    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };
    if !table.has_nulls() {
        return (MatchSet::empty(), PlanStrategy::IndexPresenceBitmap);
    }
    let ids: Vec<u32> = table.iter_null_doc_ids().collect();
    (
        MatchSet::Vec {
            ids,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        PlanStrategy::IndexPresenceBitmap,
    )
}

/// Evaluates `IS_MISSING(field)` (key absent from document) using `PresenceView`.
pub(crate) fn eval_is_missing_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
) -> (MatchSet<'a>, PlanStrategy) {
    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };
    if table.presence().is_all_present() {
        return (MatchSet::empty(), PlanStrategy::IndexPresenceBitmap);
    }
    let ids: Vec<u32> = table.iter_missing_doc_ids().collect();
    (
        MatchSet::Vec {
            ids,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        PlanStrategy::IndexPresenceBitmap,
    )
}

/// Evaluates `EXISTS` / `IS_NULL` / `IS_MISSING` fallback for an unindexed field.
pub(crate) fn eval_presence_unindexed<'a>(
    view: &SstableView<'a>,
    field: &str,
    want: PresenceKind,
) -> (MatchSet<'a>, PlanStrategy) {
    let trie = PathTrie::new(&[field]);
    let mut scratch = vec![None];
    let mut ids = Vec::new();
    for id in 0..view.doc_count() {
        let Some(raw) = view.doc_bytes(id) else {
            continue;
        };
        let _ = extract_fields(raw, &trie, &mut scratch);
        let matched = match (want, scratch[0].take()) {
            (PresenceKind::Exists, Some(v)) => !matches!(v, ExtractedValue::Null),
            (PresenceKind::IsNull, Some(ExtractedValue::Null)) => true,
            (PresenceKind::IsMissing, None) => true,
            _ => false,
        };
        if matched {
            ids.push(id);
        }
    }
    (
        MatchSet::Vec {
            ids,
            ordered_by: None,
            sorted_by_doc_id: true,
        },
        PlanStrategy::FullScan,
    )
}

/// Three-state presence selector.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PresenceKind {
    Exists,
    IsNull,
    IsMissing,
}

/// Evaluates an inclusive range predicate (`low <= field <= high`) against `field_id`.
pub(crate) fn eval_between_by_id<'a>(
    view: &SstableView<'a>,
    field_id: FieldId,
    low: &QueryValue<'_>,
    high: &QueryValue<'_>,
) -> (MatchSet<'a>, PlanStrategy) {
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    const MIN_I64_F64: f64 = i64::MIN as f64;

    let Some(table) = view.field_table_by_id(field_id) else {
        return (MatchSet::empty(), PlanStrategy::Empty);
    };

    let ms = match table {
        FieldTable::Int(t) => {
            let range = match (low, high) {
                (&QueryValue::Int(lo), &QueryValue::Int(hi)) => t.between_range(lo, hi),
                (&QueryValue::Int(lo), &QueryValue::Float(hi)) => {
                    if hi.is_nan() || hi < MIN_I64_F64 {
                        0..0
                    } else if hi >= TWO_POW_63 {
                        t.gte_range(lo)
                    } else {
                        t.between_range(lo, hi.floor() as i64)
                    }
                }
                (&QueryValue::Float(lo), &QueryValue::Int(hi)) => {
                    if lo.is_nan() || lo >= TWO_POW_63 {
                        0..0
                    } else if lo < MIN_I64_F64 {
                        t.lte_range(hi)
                    } else {
                        let c = lo.ceil();
                        if c >= TWO_POW_63 {
                            0..0
                        } else {
                            t.between_range(c as i64, hi)
                        }
                    }
                }
                (&QueryValue::Float(lo), &QueryValue::Float(hi)) => {
                    if lo.is_nan() || hi.is_nan() || lo > hi || hi < MIN_I64_F64 || lo >= TWO_POW_63
                    {
                        0..0
                    } else {
                        let lo_i = if lo < MIN_I64_F64 {
                            i64::MIN
                        } else {
                            let c = lo.ceil();
                            if c >= TWO_POW_63 {
                                return (MatchSet::empty(), PlanStrategy::IndexRange);
                            }
                            c as i64
                        };
                        let hi_i = if hi >= TWO_POW_63 {
                            i64::MAX
                        } else {
                            hi.floor() as i64
                        };
                        t.between_range(lo_i, hi_i)
                    }
                }
                _ => return (MatchSet::empty(), PlanStrategy::Empty),
            };
            MatchSet::Slice {
                field_id,
                ids: t.doc_ids().slice(range.clone()),
                sorted_by_doc_id: false,
                rank_range: Some(range),
            }
        }
        FieldTable::Float(t) => {
            let lo = match *low {
                QueryValue::Float(f) => NumberKey::Float(f),
                QueryValue::Int(i) => NumberKey::Int(i),
                _ => return (MatchSet::empty(), PlanStrategy::Empty),
            };
            let hi = match *high {
                QueryValue::Float(f) => NumberKey::Float(f),
                QueryValue::Int(i) => NumberKey::Int(i),
                _ => return (MatchSet::empty(), PlanStrategy::Empty),
            };
            let range = t.between_number_range(lo, hi);
            MatchSet::Slice {
                field_id,
                ids: t.doc_ids().slice(range.clone()),
                sorted_by_doc_id: false,
                rank_range: Some(range),
            }
        }
        FieldTable::Bool(t) => {
            let ids = match (low, high) {
                (&QueryValue::Bool(lo), &QueryValue::Bool(hi)) => t.between(lo, hi),
                _ => return (MatchSet::empty(), PlanStrategy::Empty),
            };
            MatchSet::Slice {
                field_id,
                ids,
                sorted_by_doc_id: false,
                rank_range: None,
            }
        }
        FieldTable::String(t) => {
            let ids = match (low, high) {
                (QueryValue::Str(lo), QueryValue::Str(hi)) => t.between(lo.as_ref(), hi.as_ref()),
                _ => return (MatchSet::empty(), PlanStrategy::Empty),
            };
            MatchSet::Slice {
                field_id,
                ids,
                sorted_by_doc_id: false,
                rank_range: None,
            }
        }
    };

    if table.is_multivalue() {
        let ids = ms.into_sorted_doc_ids(view);
        return (
            MatchSet::Vec {
                ids,
                ordered_by: None,
                sorted_by_doc_id: true,
            },
            PlanStrategy::IndexRange,
        );
    }

    (ms, PlanStrategy::IndexRange)
}

pub(super) fn eval_int_vs_float<'a>(
    field_id: FieldId,
    t: IntTable<'a>,
    op: Op,
    v: f64,
) -> (MatchSet<'a>, PlanStrategy) {
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0;
    const MIN_I64_F64: f64 = i64::MIN as f64;

    if v.is_nan() {
        return (MatchSet::empty(), PlanStrategy::Empty);
    }
    let strat = if op == Op::Eq {
        PlanStrategy::IndexEq
    } else {
        PlanStrategy::IndexRange
    };
    if v >= TWO_POW_63 {
        let range = match op {
            Op::Lt | Op::Lte => 0..t.len(),
            _ => 0..0,
        };
        return (
            MatchSet::Slice {
                field_id,
                ids: t.doc_ids().slice(range.clone()),
                sorted_by_doc_id: false,
                rank_range: Some(range),
            },
            strat,
        );
    }
    if v < MIN_I64_F64 {
        let range = match op {
            Op::Gt | Op::Gte => 0..t.len(),
            _ => 0..0,
        };
        return (
            MatchSet::Slice {
                field_id,
                ids: t.doc_ids().slice(range.clone()),
                sorted_by_doc_id: false,
                rank_range: Some(range),
            },
            strat,
        );
    }

    let range = match op {
        Op::Eq => {
            if v.fract() == 0.0 {
                t.eq_range(v as i64)
            } else {
                0..0
            }
        }
        Op::Lt => {
            let c = v.ceil();
            if c >= TWO_POW_63 {
                0..t.len()
            } else {
                t.lt_range(c as i64)
            }
        }
        Op::Lte => t.lte_range(v.floor() as i64),
        Op::Gt => t.gt_range(v.floor() as i64),
        Op::Gte => {
            let c = v.ceil();
            if c >= TWO_POW_63 {
                0..0
            } else {
                t.gte_range(c as i64)
            }
        }
        _ => 0..0,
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

pub(super) enum GlobKind<'p> {
    Exact,
    Prefix(&'p str),
    General,
}

#[inline]
pub(super) fn classify_glob(pattern: &str) -> GlobKind<'_> {
    let bytes = pattern.as_bytes();
    let Some(first_wild) = bytes.iter().position(|&b| b == b'*' || b == b'?') else {
        return GlobKind::Exact;
    };
    if bytes[first_wild..].iter().all(|&b| b == b'*') {
        GlobKind::Prefix(&pattern[..first_wild])
    } else {
        GlobKind::General
    }
}
