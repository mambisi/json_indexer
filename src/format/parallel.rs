//! Parallel single-allocation unified and split-table `JIDX0005` serializers
//! supporting single-field columns, composite multi-column tables, and embedded
//! full-text inverted index blobs.

use std::ops::Range;

use crate::error::{Error, Result};

use super::columns::{write_field_column_into_slice, write_field_column_trusted_serial};
use super::columns_parallel::enqueue_trusted_field_tasks;
use super::composite::CompositeColumn;
use super::encoding::{align8_checked, align8_u64_checked, checksum64, encode_footer_prefix};
use super::ext_dir::write_ext_dir_slice;
use super::layout::{
    copy_docs_range, plan_all_layouts, write_doc_offsets_slice, write_doc_spans_slice,
    write_field_dir_slice,
};
use super::{
    DocInput, DocSpansMode, FIELD_DIR_ENTRY_FIXED_SIZE, FOOTER_SIZE, FieldColumn, FieldRecord,
    HeaderInfo, PARALLEL_COLUMN_CHUNK_THRESHOLD, PARALLEL_WRITE_THRESHOLD,
};

// ============================================================================
// Parallel Unified Serializers
// ============================================================================

/// Serializes documents and pre-sorted field columns into a single 8-byte
/// aligned `JIDX0005` SSTable `Vec<u8>` using one upfront allocation.
pub fn write_sstable_parallel(docs: DocInput<'_>, fields: &[FieldColumn<'_>]) -> Result<Vec<u8>> {
    write_sstable_parallel_v5(docs, fields, &[], &[])
}

/// Same as [`write_sstable_parallel`], with an explicit worker-thread cap.
pub fn write_sstable_parallel_with_threads(
    docs: DocInput<'_>,
    fields: &[FieldColumn<'_>],
    threads: usize,
) -> Result<Vec<u8>> {
    write_sstable_parallel_v5_with_threads(docs, fields, &[], &[], threads)
}

/// Serializes documents, single-field columns, composite multi-column indexes,
/// and embedded full-text blobs into a single 8-byte aligned `JIDX0005` SSTable.
pub fn write_sstable_parallel_v5(
    docs: DocInput<'_>,
    fields: &[FieldColumn<'_>],
    composites: &[CompositeColumn<'_>],
    fulltext_blobs: &[(&str, &[u8])],
) -> Result<Vec<u8>> {
    let threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    write_sstable_parallel_v5_with_threads(docs, fields, composites, fulltext_blobs, threads)
}

/// Same as [`write_sstable_parallel_v5`], with an explicit worker-thread cap.
pub fn write_sstable_parallel_v5_with_threads(
    docs: DocInput<'_>,
    fields: &[FieldColumn<'_>],
    composites: &[CompositeColumn<'_>],
    fulltext_blobs: &[(&str, &[u8])],
    threads: usize,
) -> Result<Vec<u8>> {
    let doc_count_usize = docs.len();
    let doc_count = u32::try_from(doc_count_usize)
        .map_err(|_| Error::CapacityExceeded("document count exceeds u32::MAX".to_string()))?;

    let mut doc_offsets = Vec::with_capacity(doc_count_usize + 1);
    doc_offsets.push(0u64);
    let mut raw_docs_len_u64 = 0u64;
    for i in 0..doc_count_usize {
        let len = docs.doc_len(i)?;
        raw_docs_len_u64 = raw_docs_len_u64
            .checked_add(len as u64)
            .ok_or_else(|| Error::CapacityExceeded("raw_docs length overflow".to_string()))?;
        doc_offsets.push(raw_docs_len_u64);
    }
    let raw_docs_len = usize::try_from(raw_docs_len_u64)
        .map_err(|_| Error::CapacityExceeded("raw_docs length exceeds usize".to_string()))?;

    let use_u32_offsets = raw_docs_len_u64 <= u32::MAX as u64;
    let tables_off = align8_checked(raw_docs_len)
        .ok_or_else(|| Error::CapacityExceeded("tables_off alignment overflow".to_string()))?;
    let doc_offsets_raw_len = doc_offsets
        .len()
        .checked_mul(if use_u32_offsets { 4 } else { 8 })
        .ok_or_else(|| Error::CapacityExceeded("doc_offsets overflow".to_string()))?;
    let doc_offsets_padded_len = align8_checked(doc_offsets_raw_len)
        .ok_or_else(|| Error::CapacityExceeded("doc_offsets align overflow".to_string()))?;

    let (planned, planned_ext, field_dir_off, field_dir_len, ext_dir_off, tables_len) =
        plan_all_layouts(
            fields,
            composites,
            fulltext_blobs,
            doc_count_usize,
            doc_offsets_padded_len,
            false,
            false,
        )?;

    let total_len = tables_off
        .checked_add(tables_len)
        .and_then(|v| v.checked_add(FOOTER_SIZE))
        .ok_or_else(|| Error::CapacityExceeded("total SSTable length overflow".to_string()))?;

    let mut buf = vec![0u8; total_len];
    let field_count = u32::try_from(planned.len())
        .map_err(|_| Error::CapacityExceeded("field count exceeds u32::MAX".to_string()))?;
    let mode = if use_u32_offsets {
        DocSpansMode::ContiguousU32
    } else {
        DocSpansMode::ContiguousU64
    };

    let (raw_docs_padded, rest) = buf.split_at_mut(tables_off);
    let raw_docs_dst = &mut raw_docs_padded[..raw_docs_len];
    let (tables_slice, footer_dst) = rest.split_at_mut(tables_len);
    let (doc_offsets_padded, mut rest) = tables_slice.split_at_mut(doc_offsets_padded_len);
    let doc_offsets_dst = &mut doc_offsets_padded[..doc_offsets_raw_len];

    let mut table_dsts: Vec<&mut [u8]> = Vec::with_capacity(planned.len());
    for p in &planned {
        let (tbl_dst, next_rest) = rest.split_at_mut(p.table_len);
        table_dsts.push(tbl_dst);
        rest = next_rest;
    }
    let mut comp_dsts: Vec<&mut [u8]> = Vec::with_capacity(planned_ext.composites.len());
    for c in &planned_ext.composites {
        let (c_dst, next_rest) = rest.split_at_mut(c.layout.total_len);
        comp_dsts.push(c_dst);
        rest = next_rest;
    }
    let mut ft_dsts: Vec<&mut [u8]> = Vec::with_capacity(planned_ext.fulltexts.len());
    for f in &planned_ext.fulltexts {
        let (f_dst, next_rest) = rest.split_at_mut(f.padded_len);
        ft_dsts.push(f_dst);
        rest = next_rest;
    }
    let (field_dir_dst, ext_dir_dst) = rest.split_at_mut(field_dir_len);

    let avail = threads.max(1);
    if total_len < PARALLEL_WRITE_THRESHOLD || avail <= 1 {
        copy_docs_range(docs, 0..doc_count_usize, raw_docs_dst)?;
        write_doc_offsets_slice(&doc_offsets, use_u32_offsets, doc_offsets_dst);
        write_field_dir_slice(&planned, field_dir_dst);
        write_ext_dir_slice(&planned_ext, ext_dir_off, ext_dir_dst);
        for ((col, plan), dst) in fields.iter().zip(&planned).zip(table_dsts) {
            write_field_column_into_slice(
                col,
                plan.encoding,
                plan.core_len,
                plan.blob_len,
                doc_count_usize,
                dst,
            )?;
        }
        for ((comp, pc), dst) in composites
            .iter()
            .zip(&planned_ext.composites)
            .zip(comp_dsts)
        {
            comp.write_into(&pc.layout, dst)?;
        }
        for ((_, blob), dst) in fulltext_blobs.iter().zip(ft_dsts) {
            dst[..blob.len()].copy_from_slice(blob);
        }
    } else {
        let raw_chunks = avail
            .saturating_sub(fields.len())
            .max(avail / 2)
            .max(1)
            .min(doc_count_usize.max(1));

        let mut doc_tasks: Vec<(Range<usize>, &mut [u8])> = Vec::with_capacity(raw_chunks);
        let mut doc_start = 0usize;
        let mut base_off = 0usize;
        let mut rem_raw = raw_docs_dst;
        for c in 0..raw_chunks {
            if doc_start >= doc_count_usize {
                break;
            }
            let doc_end = if c + 1 == raw_chunks {
                doc_count_usize
            } else {
                let target = ((c + 1) as u64) * (raw_docs_len as u64) / (raw_chunks as u64);
                let rel = doc_offsets[doc_start..=doc_count_usize]
                    .partition_point(|&off| off < target);
                (doc_start + rel).clamp(doc_start + 1, doc_count_usize)
            };
            let end_off = doc_offsets[doc_end] as usize;
            let (chunk_dst, next_rem) = rem_raw.split_at_mut(end_off - base_off);
            rem_raw = next_rem;
            doc_tasks.push((doc_start..doc_end, chunk_dst));
            doc_start = doc_end;
            base_off = end_off;
        }

        let mut first_err: Option<Error> = None;
        std::thread::scope(|scope| {
            let mut copy_handles = Vec::with_capacity(doc_tasks.len());
            for (range, dst) in doc_tasks {
                copy_handles.push(scope.spawn(move || copy_docs_range(docs, range, dst)));
            }
            let mut field_handles = Vec::with_capacity(fields.len() + composites.len());
            for ((col, plan), dst) in fields.iter().zip(&planned).zip(table_dsts) {
                let encoding = plan.encoding;
                let core_len = plan.core_len;
                let blob_len = plan.blob_len;
                field_handles.push(scope.spawn(move || {
                    write_field_column_into_slice(
                        col,
                        encoding,
                        core_len,
                        blob_len,
                        doc_count_usize,
                        dst,
                    )
                }));
            }
            for ((comp, pc), dst) in composites
                .iter()
                .zip(&planned_ext.composites)
                .zip(comp_dsts)
            {
                let layout = &pc.layout;
                field_handles.push(scope.spawn(move || comp.write_into(layout, dst)));
            }
            write_doc_offsets_slice(&doc_offsets, use_u32_offsets, doc_offsets_dst);
            write_field_dir_slice(&planned, field_dir_dst);
            write_ext_dir_slice(&planned_ext, ext_dir_off, ext_dir_dst);
            for ((_, blob), dst) in fulltext_blobs.iter().zip(ft_dsts) {
                dst[..blob.len()].copy_from_slice(blob);
            }

            for h in copy_handles {
                if let Ok(Err(e)) = h.join()
                    && first_err.is_none()
                {
                    first_err = Some(e);
                }
            }
            for h in field_handles {
                match h.join() {
                    Ok(Ok(())) => {}
                    Ok(Err(e)) => {
                        if first_err.is_none() {
                            first_err = Some(e);
                        }
                    }
                    Err(_) => {
                        if first_err.is_none() {
                            first_err = Some(Error::InvalidFormat(
                                "SSTable field writer thread panicked".to_string(),
                            ));
                        }
                    }
                }
            }
        });
        if let Some(err) = first_err {
            return Err(err);
        }
    }

    let footer_prefix = encode_footer_prefix(
        doc_count,
        field_count,
        mode,
        planned_ext.has_extensions,
        raw_docs_len as u64,
        tables_off as u64,
        tables_len as u64,
        field_dir_off as u64,
    );
    footer_dst[0..56].copy_from_slice(&footer_prefix);
    let checksum = checksum64(&buf[..total_len - 8]);
    buf[total_len - 8..total_len].copy_from_slice(&checksum.to_le_bytes());
    Ok(buf)
}

// ============================================================================
// Parallel Split-Table Serializers
// ============================================================================

/// Serializes **only** the compact index tables, document spans, field directory,
/// and 64-byte footer without copying `raw_docs` (validating spans and sort order).
pub fn write_tables_only_parallel(
    raw_len: usize,
    spans: &[(usize, usize)],
    fields: &[FieldColumn<'_>],
    threads: usize,
) -> Result<Vec<u8>> {
    write_tables_only_impl(raw_len, spans, fields, &[], &[], threads, false)
        .map(|(buf, _, _)| buf)
}

/// Fast-path variant of [`write_tables_only_parallel`] for callers that have
/// already validated `spans` and sorted every column in ascending `(key, doc_id)` order.
pub fn write_tables_only_parallel_trusted(
    raw_len: usize,
    spans: &[(usize, usize)],
    fields: &[FieldColumn<'_>],
    threads: usize,
) -> Result<Vec<u8>> {
    write_tables_only_impl(raw_len, spans, fields, &[], &[], threads, true)
        .map(|(buf, _, _)| buf)
}

/// Identical to `write_tables_only_parallel_trusted`, also returning the
/// pre-built `(HeaderInfo, Vec<FieldRecord>)` metadata directly so `IndexBuilder`
/// skips redundant $O(N)$ re-scanning of freshly built tables.
pub fn write_tables_only_parallel_trusted_with_meta(
    raw_len: usize,
    spans: &[(usize, usize)],
    fields: &[FieldColumn<'_>],
    threads: usize,
) -> Result<(Vec<u8>, HeaderInfo, Vec<FieldRecord>)> {
    write_tables_only_impl(raw_len, spans, fields, &[], &[], threads, true)
}

/// `JIDX0005` split-table serializer supporting composite multi-column tables
/// and embedded full-text inverted index blobs (validating spans and sort order).
pub fn write_tables_only_parallel_v5(
    raw_len: usize,
    spans: &[(usize, usize)],
    fields: &[FieldColumn<'_>],
    composites: &[CompositeColumn<'_>],
    fulltext_blobs: &[(&str, &[u8])],
    threads: usize,
) -> Result<Vec<u8>> {
    write_tables_only_impl(raw_len, spans, fields, composites, fulltext_blobs, threads, false)
        .map(|(buf, _, _)| buf)
}

/// `JIDX0005` trusted split-table serializer returning `(tables, HeaderInfo, Vec<FieldRecord>)`
/// with optional composite multi-column tables and embedded full-text blobs.
pub fn write_tables_only_parallel_v5_trusted_with_meta(
    raw_len: usize,
    spans: &[(usize, usize)],
    fields: &[FieldColumn<'_>],
    composites: &[CompositeColumn<'_>],
    fulltext_blobs: &[(&str, &[u8])],
    threads: usize,
) -> Result<(Vec<u8>, HeaderInfo, Vec<FieldRecord>)> {
    write_tables_only_impl(raw_len, spans, fields, composites, fulltext_blobs, threads, true)
}

fn write_tables_only_impl(
    raw_len: usize,
    spans: &[(usize, usize)],
    fields: &[FieldColumn<'_>],
    composites: &[CompositeColumn<'_>],
    fulltext_blobs: &[(&str, &[u8])],
    threads: usize,
    trusted: bool,
) -> Result<(Vec<u8>, HeaderInfo, Vec<FieldRecord>)> {
    let doc_count_usize = spans.len();
    let doc_count = u32::try_from(doc_count_usize)
        .map_err(|_| Error::CapacityExceeded("document count exceeds u32::MAX".to_string()))?;

    if !trusted {
        for &(s, e) in spans {
            if s > e || e > raw_len {
                return Err(Error::InvalidFormat(format!(
                    "document span ({s}, {e}) out of bounds for raw_len {raw_len}"
                )));
            }
        }
    }

    let use_u32_spans = raw_len <= u32::MAX as usize;
    let span_stride = if use_u32_spans { 8usize } else { 16usize };
    let doc_spans_byte_len = doc_count_usize
        .checked_mul(span_stride)
        .ok_or_else(|| Error::CapacityExceeded("doc_spans overflow".to_string()))?;

    let (planned, planned_ext, field_dir_off, field_dir_len, ext_dir_off, tables_len) =
        plan_all_layouts(
            fields,
            composites,
            fulltext_blobs,
            doc_count_usize,
            doc_spans_byte_len,
            use_u32_spans,
            trusted,
        )?;

    let tables_off = align8_u64_checked(raw_len as u64)
        .ok_or_else(|| Error::CapacityExceeded("tables_off alignment overflow".to_string()))?;
    let total_len = tables_len
        .checked_add(FOOTER_SIZE)
        .ok_or_else(|| Error::CapacityExceeded("tables buffer length overflow".to_string()))?;

    let mut buf = vec![0u8; total_len];
    let field_count = u32::try_from(planned.len())
        .map_err(|_| Error::CapacityExceeded("field count exceeds u32::MAX".to_string()))?;
    let mode = if use_u32_spans {
        DocSpansMode::SpansU32
    } else {
        DocSpansMode::SpansU64
    };

    let (tables_body, footer_dst) = buf.split_at_mut(tables_len);
    let footer_prefix = encode_footer_prefix(
        doc_count,
        field_count,
        mode,
        planned_ext.has_extensions,
        raw_len as u64,
        tables_off,
        tables_len as u64,
        field_dir_off as u64,
    );
    footer_dst[0..56].copy_from_slice(&footer_prefix);

    let (doc_spans_dst, mut rest) = tables_body.split_at_mut(doc_spans_byte_len);
    let mut table_dsts: Vec<&mut [u8]> = Vec::with_capacity(planned.len());
    for p in &planned {
        let (tbl_dst, next_rest) = rest.split_at_mut(p.table_len);
        table_dsts.push(tbl_dst);
        rest = next_rest;
    }
    let mut comp_dsts: Vec<&mut [u8]> = Vec::with_capacity(planned_ext.composites.len());
    for c in &planned_ext.composites {
        let (c_dst, next_rest) = rest.split_at_mut(c.layout.total_len);
        comp_dsts.push(c_dst);
        rest = next_rest;
    }
    let mut ft_dsts: Vec<&mut [u8]> = Vec::with_capacity(planned_ext.fulltexts.len());
    for f in &planned_ext.fulltexts {
        let (f_dst, next_rest) = rest.split_at_mut(f.padded_len);
        ft_dsts.push(f_dst);
        rest = next_rest;
    }
    let (field_dir_dst, ext_dir_dst) = rest.split_at_mut(field_dir_len);

    let header = HeaderInfo {
        doc_count,
        field_count,
        raw_docs_len: raw_len,
        tables_off: usize::try_from(tables_off)
            .map_err(|_| Error::CapacityExceeded("tables_off overflows usize".to_string()))?,
        tables_len,
        field_dir_off,
        doc_spans_mode: mode,
        has_extensions: planned_ext.has_extensions,
        checksum: 0,
    };
    let mut records = Vec::with_capacity(planned.len());
    let mut fd_cursor = field_dir_off;
    for p in &planned {
        let name_off = fd_cursor + FIELD_DIR_ENTRY_FIXED_SIZE;
        let name_len = p.name.len();
        records.push(FieldRecord {
            name_off,
            name_len,
            field_type: p.field_type,
            encoding: p.encoding,
            table_off: p.table_off,
            table_len: p.table_len,
            entry_count: p.entry_count,
        });
        fd_cursor = align8_checked(name_off + name_len)
            .ok_or_else(|| Error::CapacityExceeded("field_dir cursor overflow".to_string()))?;
    }

    let avail = threads.max(1);
    if total_len < PARALLEL_WRITE_THRESHOLD || avail <= 1 {
        write_doc_spans_slice(spans, use_u32_spans, doc_spans_dst);
        write_field_dir_slice(&planned, field_dir_dst);
        write_ext_dir_slice(&planned_ext, ext_dir_off, ext_dir_dst);
        for ((col, plan), dst) in fields.iter().zip(&planned).zip(table_dsts) {
            if trusted {
                write_field_column_trusted_serial(
                    col,
                    plan.encoding,
                    plan.core_len,
                    plan.blob_len,
                    doc_count_usize,
                    dst,
                )?;
            } else {
                write_field_column_into_slice(
                    col,
                    plan.encoding,
                    plan.core_len,
                    plan.blob_len,
                    doc_count_usize,
                    dst,
                )?;
            }
        }
        for ((comp, pc), dst) in composites
            .iter()
            .zip(&planned_ext.composites)
            .zip(comp_dsts)
        {
            comp.write_into(&pc.layout, dst)?;
        }
        for ((_, blob), dst) in fulltext_blobs.iter().zip(ft_dsts) {
            dst[..blob.len()].copy_from_slice(blob);
        }
        return Ok((buf, header, records));
    }

    write_field_dir_slice(&planned, field_dir_dst);
    write_ext_dir_slice(&planned_ext, ext_dir_off, ext_dir_dst);
    for ((_, blob), dst) in fulltext_blobs.iter().zip(ft_dsts) {
        dst[..blob.len()].copy_from_slice(blob);
    }

    type WriteTask<'t> = Box<dyn FnOnce() -> Result<()> + Send + 't>;
    let mut tasks: Vec<WriteTask<'_>> =
        Vec::with_capacity(fields.len() * 4 + composites.len() + 8);

    if spans.len() >= PARALLEL_COLUMN_CHUNK_THRESHOLD {
        let chunks = (spans.len() / PARALLEL_COLUMN_CHUNK_THRESHOLD).clamp(2, avail * 2);
        let chunk_elems = spans.len().div_ceil(chunks);
        let mut rem_spans = spans;
        let mut rem_dst = doc_spans_dst;
        while !rem_spans.is_empty() {
            let take = rem_spans.len().min(chunk_elems);
            let (s_part, s_next) = rem_spans.split_at(take);
            let (d_part, d_next) = rem_dst.split_at_mut(take * span_stride);
            rem_spans = s_next;
            rem_dst = d_next;
            tasks.push(Box::new(move || {
                write_doc_spans_slice(s_part, use_u32_spans, d_part);
                Ok(())
            }));
        }
    } else {
        tasks.push(Box::new(move || {
            write_doc_spans_slice(spans, use_u32_spans, doc_spans_dst);
            Ok(())
        }));
    }

    for ((col, plan), dst) in fields.iter().zip(&planned).zip(table_dsts) {
        let encoding = plan.encoding;
        let core_len = plan.core_len;
        let blob_len = plan.blob_len;
        if trusted {
            enqueue_trusted_field_tasks(
                col,
                encoding,
                core_len,
                blob_len,
                doc_count_usize,
                dst,
                avail,
                &mut tasks,
            );
        } else {
            tasks.push(Box::new(move || {
                write_field_column_into_slice(
                    col,
                    encoding,
                    core_len,
                    blob_len,
                    doc_count_usize,
                    dst,
                )
            }));
        }
    }
    for ((comp, pc), dst) in composites
        .iter()
        .zip(&planned_ext.composites)
        .zip(comp_dsts)
    {
        let layout = &pc.layout;
        tasks.push(Box::new(move || comp.write_into(layout, dst)));
    }

    let worker_count = avail.min(tasks.len()).max(1);
    let queue = std::sync::Mutex::new(tasks);
    let first_err: std::sync::Mutex<Option<Error>> = std::sync::Mutex::new(None);

    std::thread::scope(|scope| {
        for _ in 0..worker_count {
            let q = &queue;
            let err_slot = &first_err;
            scope.spawn(move || {
                loop {
                    let task = {
                        let mut guard = q.lock().unwrap_or_else(|e| e.into_inner());
                        guard.pop()
                    };
                    let Some(task) = task else {
                        break;
                    };
                    if let Err(e) = task() {
                        let mut eg = err_slot.lock().unwrap_or_else(|e| e.into_inner());
                        if eg.is_none() {
                            *eg = Some(e);
                        }
                    }
                }
            });
        }
    });
    drop(queue);

    if let Some(err) = first_err.into_inner().unwrap_or_else(|e| e.into_inner()) {
        return Err(err);
    }
    Ok((buf, header, records))
}
