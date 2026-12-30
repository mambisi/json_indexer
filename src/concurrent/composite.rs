//! Multi-segment composite multi-column index evaluation (`CompositePrefixScan`,
//! `CompositeEqRangeScan`, `CompositeRangeOrderPushdown`) across `JIDX0005`
//! [`crate::format::CompositeTable`]s and live [`crate::memtable::MemTable`]s.

use crate::format::{
    CompositeColumn, CompositeOwnedVal, CompositeRangeOp, CompositeVal, FieldType,
};
use crate::memtable::CompositeIndexSpec;
use crate::query::{Op, QueryValue};

use super::mvcc::{MemSegment, SstSegment, Version, is_doc_visible_at};
use super::snapshot::Snapshot;

/// Finds a registered composite index whose columns start with `fields_prefix`.
pub(super) fn find_composite_for_prefix<'a>(
    ver: &'a Version,
    fields_prefix: &[&str],
) -> Option<&'a CompositeIndexSpec> {
    if fields_prefix.is_empty() {
        return None;
    }
    ver.composite_specs.iter().find(|spec| {
        spec.fields.len() >= fields_prefix.len()
            && spec
                .fields
                .iter()
                .zip(fields_prefix.iter())
                .all(|(a, b)| a == b)
    })
}

/// Converts a borrowed [`QueryValue`] to a [`CompositeVal`].
#[inline]
pub(super) fn query_to_composite_val<'a>(v: &'a QueryValue<'a>) -> CompositeVal<'a> {
    match v {
        QueryValue::Int(i) => CompositeVal::Int(*i),
        QueryValue::Float(f) => CompositeVal::Float(*f),
        QueryValue::Str(s) => CompositeVal::Str(s.as_ref()),
        QueryValue::Bool(b) => CompositeVal::Bool(*b),
    }
}

/// Converts a range [`Op`] into a [`CompositeRangeOp`], if supported.
#[inline]
pub(super) fn op_to_composite_range_op(op: Op) -> Option<CompositeRangeOp> {
    match op {
        Op::Eq => Some(CompositeRangeOp::Eq),
        Op::Lt => Some(CompositeRangeOp::Lt),
        Op::Lte => Some(CompositeRangeOp::Lte),
        Op::Gt => Some(CompositeRangeOp::Gt),
        Op::Gte => Some(CompositeRangeOp::Gte),
        _ => None,
    }
}

/// Evaluates a composite prefix equality lookup (`col_0 == v0 && ...`) across
/// all SSTables and `MemTable`s, returning sorted deduplicated global IDs.
pub(super) fn eval_composite_prefix_eq(
    snap: &Snapshot,
    index_name: &str,
    prefix_vals: &[QueryValue<'_>],
) -> Vec<u64> {
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;
    let cvals: Vec<CompositeVal<'_>> = prefix_vals.iter().map(query_to_composite_val).collect();
    let mut out = Vec::new();

    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(ct) = view.composite_table(index_name) {
            let range = ct.prefix_eq_range(&cvals);
            for lid in ct.doc_ids_in_range(range).iter() {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    out.push(gid);
                }
            }
        }
    }

    let visit_mem = |seg: &MemSegment, dst: &mut Vec<u64>| {
        for lid in seg.table.composite_prefix_eq(index_name, prefix_vals) {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                dst.push(gid);
            }
        }
    };
    for seg in &ver.frozen {
        visit_mem(seg, &mut out);
    }
    ver.active.for_each_non_empty(|_, seg| {
        visit_mem(seg, &mut out);
    });

    out.sort_unstable();
    out.dedup();
    out
}

/// Evaluates a fused composite `EQ`-prefix + trailing range scan
/// (`col_0 == v0 && ... && col_k <op> range_val`) across all SSTables and
/// `MemTable`s, returning sorted deduplicated global IDs.
pub(super) fn eval_composite_eq_and_range(
    snap: &Snapshot,
    index_name: &str,
    eq_prefix: &[QueryValue<'_>],
    range_op: Op,
    range_val: &QueryValue<'_>,
) -> Vec<u64> {
    let Some(crop) = op_to_composite_range_op(range_op) else {
        return Vec::new();
    };
    let ver = &snap.version;
    let snap_seq = snap.snap_seq;
    let cprefix: Vec<CompositeVal<'_>> = eq_prefix.iter().map(query_to_composite_val).collect();
    let crval = query_to_composite_val(range_val);
    let mut out = Vec::new();

    for seg in &ver.sstables {
        let view = seg.index.view();
        if let Some(ct) = view.composite_table(index_name) {
            let range = ct.prefix_eq_and_range(&cprefix, crop, crval, None);
            for lid in ct.doc_ids_in_range(range).iter() {
                if let Some(gid) = seg.local_to_global(lid)
                    && is_doc_visible_at(ver, gid, snap_seq)
                {
                    out.push(gid);
                }
            }
        }
    }

    let visit_mem = |seg: &MemSegment, dst: &mut Vec<u64>| {
        for lid in seg.table.composite_prefix_eq_and_range(
            index_name,
            eq_prefix,
            range_op,
            range_val.as_borrowed(),
        ) {
            if let Some(gid) = seg.local_to_global(lid)
                && is_doc_visible_at(ver, gid, snap_seq)
            {
                dst.push(gid);
            }
        }
    };
    for seg in &ver.frozen {
        visit_mem(seg, &mut out);
    }
    ver.active.for_each_non_empty(|_, seg| {
        visit_mem(seg, &mut out);
    });

    out.sort_unstable();
    out.dedup();
    out
}

/// Owned sorted buffers for one compacted [`CompositeColumn`].
pub(super) struct MergedComposite {
    pub(super) name: String,
    pub(super) fields: Vec<String>,
    pub(super) field_types: Vec<FieldType>,
    pub(super) values: Vec<CompositeOwnedVal>,
    pub(super) doc_ids: Vec<u32>,
}

impl MergedComposite {
    pub(super) fn as_column<'a>(
        &'a self,
        field_refs: &'a [&'a str],
        val_refs: &'a [CompositeVal<'a>],
    ) -> CompositeColumn<'a> {
        CompositeColumn {
            name: self.name.as_str(),
            fields: field_refs,
            field_types: &self.field_types,
            values: val_refs,
            doc_ids: &self.doc_ids,
        }
    }
}

fn to_owned_composite_val(v: CompositeVal<'_>) -> CompositeOwnedVal {
    match v {
        CompositeVal::Int(i) => CompositeOwnedVal::Int(i),
        CompositeVal::Float(f) => CompositeOwnedVal::Float(f),
        CompositeVal::Str(s) => CompositeOwnedVal::Str(s.to_owned()),
        CompositeVal::Bool(b) => CompositeOwnedVal::Bool(b),
    }
}

/// Merges surviving rows of all configured composite multi-column tables across
/// `segments` during compaction without re-parsing JSON.
pub(super) fn merge_composite_tables(
    segments: &[SstSegment],
    remaps: &[Vec<u32>],
    composite_specs: &[CompositeIndexSpec],
) -> Vec<MergedComposite> {
    if composite_specs.is_empty() {
        return Vec::new();
    }
    let mut out = Vec::with_capacity(composite_specs.len());
    for spec in composite_specs {
        let k = spec.fields.len();
        let mut field_types: Vec<Option<FieldType>> = vec![None; k];
        let mut rows: Vec<(Vec<CompositeOwnedVal>, u32)> = Vec::new();

        for (seg_idx, seg) in segments.iter().enumerate() {
            let view = seg.index.view();
            let Some(ct) = view.composite_table(&spec.name) else {
                continue;
            };
            if ct.num_cols() != k {
                continue;
            }
            for (c, slot) in field_types.iter_mut().enumerate() {
                if let Some(ft) = ct.field_type(c) {
                    *slot = match (*slot, ft) {
                        (None, f) => Some(f),
                        (Some(FieldType::Int), FieldType::Float)
                        | (Some(FieldType::Float), FieldType::Int) => Some(FieldType::Float),
                        (Some(prev), _) => Some(prev),
                    };
                }
            }
            let remap = &remaps[seg_idx];
            for r in 0..ct.len() {
                let Some(old_id) = ct.doc_id_at(r) else {
                    continue;
                };
                let Some(&new_id) = remap.get(old_id as usize) else {
                    continue;
                };
                if new_id == u32::MAX {
                    continue;
                }
                let mut row_vals = Vec::with_capacity(k);
                let mut ok = true;
                for c in 0..k {
                    if let Some(v) = ct.val_at(r, c) {
                        row_vals.push(to_owned_composite_val(v));
                    } else {
                        ok = false;
                        break;
                    }
                }
                if ok {
                    rows.push((row_vals, new_id));
                }
            }
        }

        rows.sort_unstable();
        let resolved_types: Vec<FieldType> = field_types
            .into_iter()
            .map(|opt| opt.unwrap_or(FieldType::String))
            .collect();
        let mut values = Vec::with_capacity(rows.len() * k);
        let mut doc_ids = Vec::with_capacity(rows.len());
        for (row_vals, new_id) in rows {
            values.extend(row_vals);
            doc_ids.push(new_id);
        }

        out.push(MergedComposite {
            name: spec.name.clone(),
            fields: spec.fields.clone(),
            field_types: resolved_types,
            values,
            doc_ids,
        });
    }
    out
}
