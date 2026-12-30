//! Single-allocation adaptive MSB radix sort, parallel quicksort fallback, and
//! per-column type/presence assembly for bulk [`crate::Index`] construction.

use std::cmp::Ordering;
use std::sync::Mutex;

use crate::error::{Error, Result};
use crate::format::{
    ColumnFlags, CompactStrRef, FieldColumn, FieldType, bitmap_byte_len, set_bitmap_bit,
};
use crate::num::{NumberKey, decode_f64};

use super::pipeline::{ColumnDataAccum, FieldAccum, FieldSpec};

/// Minimum partition size before switching parallel quicksort to `sort_unstable_by`.
const PAR_SORT_THRESHOLD: usize = 8_192;

/// Minimum element count before using the 256-bucket MSB radix pass.
const RADIX_BUCKET_THRESHOLD: usize = 4_096;

/// Sorted column plus optional 3-state presence bitmaps and multi-value flag.
pub(super) struct SortedField {
    data: SortedColumnData,
    is_multivalue: bool,
    null_bitmap: Option<Vec<u8>>,
    present_bitmap: Option<Vec<u8>>,
}

pub(super) enum SortedColumnData {
    Int(Vec<(i64, u32)>),
    Float(Vec<(u64, u32)>),
    MixedNumber(Vec<(NumberKey, u32)>),
    Bool(Vec<(bool, u32)>),
    String(Vec<CompactStrRef>),
}


/// In-place parallel Hoare quicksort used as a skew fallback inside
/// [`par_radix_sort_chunks`].
pub(crate) fn par_sort_by<T, F>(slice: &mut [T], max_threads: usize, cmp: &F)
where
    T: Send,
    F: Fn(&T, &T) -> Ordering + Sync,
{
    if slice.len() < PAR_SORT_THRESHOLD || max_threads <= 1 {
        slice.sort_unstable_by(cmp);
        return;
    }

    let n = slice.len();
    let mid = n / 2;
    let last = n - 1;
    if cmp(&slice[mid], &slice[0]) == Ordering::Less {
        slice.swap(0, mid);
    }
    if cmp(&slice[last], &slice[0]) == Ordering::Less {
        slice.swap(0, last);
    }
    if cmp(&slice[last], &slice[mid]) == Ordering::Less {
        slice.swap(mid, last);
    }
    slice.swap(0, mid);

    let mut i = 1usize;
    let mut j = n - 1;
    loop {
        while i <= j && cmp(&slice[i], &slice[0]) == Ordering::Less {
            i += 1;
        }
        while j >= i && cmp(&slice[j], &slice[0]) == Ordering::Greater {
            j -= 1;
        }
        if i >= j {
            break;
        }
        slice.swap(i, j);
        i += 1;
        j -= 1;
    }
    slice.swap(0, j);

    let (left, rest) = slice.split_at_mut(j);
    let right = &mut rest[1..];

    let total_rem = (left.len() + right.len()).max(1) as u64;
    let left_threads = ((left.len() as u64 * max_threads as u64) / total_rem)
        .clamp(1, (max_threads - 1) as u64) as usize;
    let right_threads = max_threads - left_threads;

    std::thread::scope(|scope| {
        scope.spawn(|| par_sort_by(left, left_threads, cmp));
        par_sort_by(right, right_threads, cmp);
    });
}

/// Compares two [`CompactStrRef`] entries in exact lexicographical `(string, doc_id)`
/// order without touching `raw_json` or `escaped_arena` when either string is
/// `<= 8` bytes, and skipping the already-equal first 8 bytes for longer strings.
#[inline]
fn cmp_compact_str(
    a: &CompactStrRef,
    b: &CompactStrRef,
    raw_json: &[u8],
    escaped_bytes: &[u8],
) -> Ordering {
    match a.prefix.cmp(&b.prefix) {
        Ordering::Equal => {
            let al = a.len();
            let bl = b.len();
            let body_ord = if al <= 8 || bl <= 8 {
                al.cmp(&bl)
            } else {
                let ab = a.as_bytes(raw_json, escaped_bytes).unwrap_or(&[]);
                let bb = b.as_bytes(raw_json, escaped_bytes).unwrap_or(&[]);
                ab.get(8..).unwrap_or(&[]).cmp(bb.get(8..).unwrap_or(&[]))
            };
            body_ord.then_with(|| a.doc_id.cmp(&b.doc_id))
        }
        ord => ord,
    }
}

/// Parallel 256-bucket adaptive MSB radix sort with single-allocation contiguous
/// scatter, fused per-chunk rebasing, and dynamic LPT work-stealing.
fn par_radix_sort_chunks<T, Ctx, K, R, C>(
    chunks: Vec<(Vec<T>, Ctx)>,
    total: usize,
    zero: T,
    max_threads: usize,
    key_fn: K,
    rebase: R,
    cmp: &C,
) -> Vec<T>
where
    T: Copy + Send,
    K: Fn(&T) -> u64 + Sync,
    R: Fn(&mut T, &Ctx),
    C: Fn(&T, &T) -> Ordering + Sync,
{
    if max_threads <= 1 && chunks.len() == 1 {
        let (mut single, ctx) = chunks.into_iter().next().unwrap();
        for item in &mut single {
            rebase(item, &ctx);
        }
        single.sort_unstable_by(cmp);
        return single;
    }

    if total < RADIX_BUCKET_THRESHOLD {
        let mut merged = Vec::with_capacity(total);
        for (chunk, ctx) in chunks {
            for mut item in chunk {
                rebase(&mut item, &ctx);
                merged.push(item);
            }
        }
        merged.sort_unstable_by(cmp);
        return merged;
    }

    let mut min_k = u64::MAX;
    let mut max_k = 0u64;
    for (chunk, _) in &chunks {
        for item in chunk {
            let k = key_fn(item);
            if k < min_k {
                min_k = k;
            }
            if k > max_k {
                max_k = k;
            }
        }
    }

    let diff = min_k ^ max_k;
    if diff == 0 {
        let mut merged = Vec::with_capacity(total);
        for (chunk, ctx) in chunks {
            for mut item in chunk {
                rebase(&mut item, &ctx);
                merged.push(item);
            }
        }
        par_sort_by(&mut merged, max_threads, cmp);
        return merged;
    }

    let highest_bit = (63 - diff.leading_zeros()) as usize;
    let shift = highest_bit.saturating_sub(7);

    let mut counts = [0usize; 256];
    for (chunk, _) in &chunks {
        for item in chunk {
            let b = ((key_fn(item) >> shift) & 0xFF) as usize;
            counts[b] += 1;
        }
    }

    let mut offsets = [0usize; 256];
    let mut acc = 0usize;
    for b in 0..256 {
        offsets[b] = acc;
        acc += counts[b];
    }

    let mut out = vec![zero; total];
    for (chunk, ctx) in chunks {
        for mut item in chunk {
            let b = ((key_fn(&item) >> shift) & 0xFF) as usize;
            rebase(&mut item, &ctx);
            let dst = offsets[b];
            out[dst] = item;
            offsets[b] = dst + 1;
        }
    }

    let mut rem = out.as_mut_slice();
    let mut buckets: Vec<&mut [T]> = Vec::with_capacity(256);
    for &c in &counts {
        let (head, tail) = rem.split_at_mut(c);
        rem = tail;
        if head.len() > 1 {
            buckets.push(head);
        }
    }

    if max_threads <= 1 {
        for bucket in buckets {
            bucket.sort_unstable_by(cmp);
        }
    } else {
        let skew_limit = (total / 3).max(PAR_SORT_THRESHOLD);
        let mut work: Vec<&mut [T]> = Vec::with_capacity(buckets.len());
        for bucket in buckets {
            if bucket.len() >= skew_limit {
                par_sort_by(bucket, max_threads, cmp);
            } else {
                work.push(bucket);
            }
        }

        if !work.is_empty() {
            work.sort_unstable_by_key(|b| b.len());
            let workers = max_threads.min(work.len());
            let queue = Mutex::new(work);
            let drain_buckets = || loop {
                let bucket = queue.lock().unwrap().pop();
                let Some(bucket) = bucket else {
                    break;
                };
                bucket.sort_unstable_by(cmp);
            };
            if workers <= 1 {
                drain_buckets();
            } else {
                std::thread::scope(|scope| {
                    for _ in 1..workers {
                        scope.spawn(drain_buckets);
                    }
                    drain_buckets();
                });
            }
        }
    }

    out
}

/// Resolves cross-chunk types, merges & sorts one field, deduplicates multi-value
/// `(key, doc_id)` pairs, and builds compact optional `null_bitmap` / `present_bitmap`.
pub(super) fn merge_and_sort_field(
    spec: &FieldSpec,
    parts: Vec<(FieldAccum, u32, u32)>,
    doc_count: u32,
    raw_json: &[u8],
    escaped_arena: &str,
    sort_threads: usize,
    total_threads: usize,
) -> Result<SortedField> {
    let mut resolved = spec.explicit_type;
    let mut is_multivalue = false;
    let mut has_nulls = false;
    let mut has_empty_arrays = false;

    for (part, _, _) in &parts {
        is_multivalue |= part.is_multivalue;
        has_nulls |= !part.null_docs.is_empty();
        has_empty_arrays |= !part.empty_array_docs.is_empty();
        if let Some(ty) = part.resolved_type() {
            resolved = match (resolved, ty) {
                (None, t) => Some(t),
                (Some(a), b) if a == b => Some(a),
                (Some(FieldType::Int), FieldType::Float)
                | (Some(FieldType::Float), FieldType::Int)
                    if spec.explicit_type != Some(FieldType::Int) =>
                {
                    Some(FieldType::Float)
                }
                (Some(a), b) => {
                    return Err(Error::TypeMismatch {
                        field: spec.path.clone(),
                        doc_id: None,
                        expected: format!("{a:?}"),
                        found: format!("{b:?}"),
                    });
                }
            };
        }
    }

    let null_bitmap = if has_nulls {
        let mut bm = vec![0u8; bitmap_byte_len(doc_count as usize)];
        for (part, doc_base, _) in &parts {
            for &local_id in &part.null_docs {
                set_bitmap_bit(&mut bm, doc_base + local_id);
            }
        }
        Some(bm)
    } else {
        None
    };

    let mut empty_array_global: Vec<u32> = Vec::new();
    if has_empty_arrays {
        for (part, doc_base, _) in &parts {
            for &local_id in &part.empty_array_docs {
                empty_array_global.push(doc_base + local_id);
            }
        }
    }

    let final_type = resolved.unwrap_or(FieldType::String);

    let data = match final_type {
        FieldType::Int => {
            let mut total = 0usize;
            let mut chunks = Vec::with_capacity(parts.len());
            for (part, doc_base, _) in parts {
                if let ColumnDataAccum::Int(v) = part.data {
                    total += v.len();
                    chunks.push((v, doc_base));
                }
            }
            let int_threads = if total < 24_000 { 1 } else { sort_threads };
            let mut sorted = par_radix_sort_chunks(
                chunks,
                total,
                (0i64, 0u32),
                int_threads,
                |&(k, _)| (k as u64) ^ (1u64 << 63),
                |item, &doc_base| item.1 += doc_base,
                &Ord::cmp,
            );
            if is_multivalue {
                sorted.dedup();
            }
            SortedColumnData::Int(sorted)
        }
        FieldType::Float => {
            let has_mixed = parts.iter().any(|(part, _, _)| {
                matches!(
                    part.data,
                    ColumnDataAccum::Int(_) | ColumnDataAccum::MixedNumber(_)
                )
            });
            if has_mixed {
                let mut merged: Vec<(NumberKey, u32)> = Vec::new();
                for (part, doc_base, _) in parts {
                    match part.data {
                        ColumnDataAccum::MixedNumber(v) => {
                            merged.reserve(v.len());
                            for (k, id) in v {
                                merged.push((k, id + doc_base));
                            }
                        }
                        ColumnDataAccum::Float(v) => {
                            merged.reserve(v.len());
                            for (enc, id) in v {
                                merged.push((NumberKey::Float(decode_f64(enc)), id + doc_base));
                            }
                        }
                        ColumnDataAccum::Int(v) => {
                            merged.reserve(v.len());
                            for (i, id) in v {
                                merged.push((NumberKey::Int(i), id + doc_base));
                            }
                        }
                        _ => {}
                    }
                }
                let mixed_threads = if merged.len() < 24_000 { 1 } else { sort_threads };
                par_sort_by(&mut merged, mixed_threads, &|a, b| {
                    a.0.cmp_total(&b.0).then_with(|| a.1.cmp(&b.1))
                });
                if is_multivalue {
                    merged.dedup_by(|a, b| a.1 == b.1 && a.0.cmp_total(&b.0) == Ordering::Equal);
                }
                SortedColumnData::MixedNumber(merged)
            } else {
                let mut total = 0usize;
                let mut chunks = Vec::with_capacity(parts.len());
                for (part, doc_base, _) in parts {
                    if let ColumnDataAccum::Float(v) = part.data {
                        total += v.len();
                        chunks.push((v, doc_base));
                    }
                }
                let float_threads = if total < 24_000 { 1 } else { sort_threads };
                let mut sorted = par_radix_sort_chunks(
                    chunks,
                    total,
                    (0u64, 0u32),
                    float_threads,
                    |&(k, _)| k,
                    |item, &doc_base| item.1 += doc_base,
                    &Ord::cmp,
                );
                if is_multivalue {
                    sorted.dedup();
                }
                SortedColumnData::Float(sorted)
            }
        }
        FieldType::Bool => {
            let mut falses = Vec::new();
            let mut trues = Vec::new();
            for (part, doc_base, _) in parts {
                if let ColumnDataAccum::Bool(v) = part.data {
                    for (b, id) in v {
                        if b {
                            trues.push((true, id + doc_base));
                        } else {
                            falses.push((false, id + doc_base));
                        }
                    }
                }
            }
            if is_multivalue {
                falses.dedup();
                trues.dedup();
            }
            falses.extend(trues);
            SortedColumnData::Bool(falses)
        }
        FieldType::String => {
            let mut total = 0usize;
            let mut chunks = Vec::with_capacity(parts.len());
            for (part, doc_base, esc_base) in parts {
                if let ColumnDataAccum::String(v) = part.data {
                    total += v.len();
                    chunks.push((v, (doc_base, esc_base)));
                }
            }
            let string_threads = if total >= 65_536 {
                total_threads.div_ceil(2).max(sort_threads)
            } else if total < 32_768 {
                sort_threads.min(4)
            } else {
                sort_threads
            };
            let escaped_bytes = escaped_arena.as_bytes();
            let mut sorted = par_radix_sort_chunks(
                chunks,
                total,
                CompactStrRef::raw(0, 0, 0, 0),
                string_threads,
                |e| e.prefix,
                |e, &(doc_base, esc_base)| {
                    e.doc_id += doc_base;
                    if esc_base != 0 && e.is_escaped() {
                        e.offset += esc_base;
                    }
                },
                &|a, b| cmp_compact_str(a, b, raw_json, escaped_bytes),
            );
            if is_multivalue {
                sorted.dedup_by(|a, b| {
                    cmp_compact_str(a, b, raw_json, escaped_bytes) == Ordering::Equal
                });
            }
            SortedColumnData::String(sorted)
        }
    };

    // Only materialize an explicit `present_bitmap` when empty arrays `[]` exist
    // (otherwise `format::writer` automatically infers presence from the sorted
    // entries with 0 extra bitmap cost on dense scalar fields!).
    let present_bitmap = if has_empty_arrays {
        let mut bm = vec![0u8; bitmap_byte_len(doc_count as usize)];
        match &data {
            SortedColumnData::Int(v) => {
                for &(_, id) in v {
                    set_bitmap_bit(&mut bm, id);
                }
            }
            SortedColumnData::Float(v) => {
                for &(_, id) in v {
                    set_bitmap_bit(&mut bm, id);
                }
            }
            SortedColumnData::MixedNumber(v) => {
                for &(_, id) in v {
                    set_bitmap_bit(&mut bm, id);
                }
            }
            SortedColumnData::Bool(v) => {
                for &(_, id) in v {
                    set_bitmap_bit(&mut bm, id);
                }
            }
            SortedColumnData::String(v) => {
                for e in v {
                    set_bitmap_bit(&mut bm, e.doc_id);
                }
            }
        }
        for id in empty_array_global {
            set_bitmap_bit(&mut bm, id);
        }
        Some(bm)
    } else {
        None
    };

    Ok(SortedField {
        data,
        is_multivalue,
        null_bitmap,
        present_bitmap,
    })
}

#[inline]
pub(super) fn field_column_from_sorted<'a>(
    name: &'a str,
    col: &'a SortedField,
    raw_source: &'a [u8],
    escaped_arena: &'a [u8],
) -> FieldColumn<'a> {
    let base = match &col.data {
        SortedColumnData::Int(entries) => FieldColumn::int(name, entries),
        SortedColumnData::Float(entries) => FieldColumn::encoded_float(name, entries),
        SortedColumnData::MixedNumber(entries) => FieldColumn::mixed_number(name, entries),
        SortedColumnData::Bool(entries) => FieldColumn::bool(name, entries),
        SortedColumnData::String(entries) => {
            FieldColumn::compact_string(name, raw_source, escaped_arena, entries)
        }
    };
    base.with_flags(ColumnFlags {
        is_multivalue: col.is_multivalue,
        null_bitmap: col.null_bitmap.as_deref(),
        present_bitmap: col.present_bitmap.as_deref(),
    })
}

