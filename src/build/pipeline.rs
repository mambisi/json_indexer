//! Parallel bulk-build pipeline and adaptive MSB radix sort for [`crate::Index`].
//!
//! Runs a fused, `#![forbid(unsafe_code)]`, pure-`std` ingest pipeline:
//! 1. Allocation-free SWAR chunk discovery ([`crate::scanner::find_parallel_chunk_starts`])
//! 2. Dynamic `AtomicUsize` work-stealing strict RFC 8259 extraction
//!    ([`crate::extract::scan_and_extract_range_str`]) with 3-state presence
//!    tracking and multi-valued JSON array support
//! 3. Single-allocation contiguous adaptive MSB radix sort with dynamic LPT
//!    work-stealing and zero-dereference short-string tie-breaking
//! 4. Parallel `JIDX0004` SSTable serialization via
//!    [`crate::format::write_tables_only_parallel_trusted_with_meta`]

use std::borrow::Cow;
use std::sync::atomic::{AtomicUsize, Ordering as AtomicOrdering};
use std::time::{Duration, Instant};

use crate::ds::FlatSet;
use crate::error::{Error, Result};
use crate::extract::{
    ExtractedValue, PathTrie, ScalarValue, extract_fields, scan_and_extract_range_str,
    scan_and_extract_stream_str, validate_field_path,
};
use crate::format::{
    CompactStrRef, CompositeColumn, CompositeVal, DocInput, FieldColumn, FieldRecord, FieldType,
    HeaderInfo, write_sstable_parallel_v5_with_threads, write_sstable_parallel_with_threads,
    write_tables_only_parallel_trusted_with_meta, write_tables_only_parallel_v5_trusted_with_meta,
};
use crate::num::{NumberKey, encode_f64};
use crate::scanner;

use super::extensions::{CompositeSpec, build_extensions_from_docs};
use super::sort::{SortedField, field_column_from_sorted, merge_and_sort_field};

/// Per-stage wall-clock timing breakdown returned by profiled index builders.
#[derive(Debug, Clone, Copy, Default)]
pub struct BuildTimings {
    /// Stage 1: parallel SWAR chunk discovery (`0` on single-threaded streaming path).
    pub scan: Duration,
    /// Stage 2: strict RFC 8259 selective field extraction via `PathTrie`.
    pub extract: Duration,
    /// Stage 3: parallel type resolution, column merging, and adaptive MSB radix sort.
    pub sort: Duration,
    /// Stage 4: parallel `JIDX0004` flat SSTable serialization.
    pub write: Duration,
    /// Stage 5: metadata construction / validation.
    pub validate: Duration,
}

/// Configuration for a single indexed field path registered on [`crate::IndexBuilder`].
#[derive(Debug, Clone)]
pub(crate) struct FieldSpec {
    pub(crate) path: String,
    pub(crate) explicit_type: Option<FieldType>,
}

/// Output of [`build_split_string`] / [`build_unified_from_json`] ready to wrap
/// into an [`crate::Index`].
pub(crate) struct BuiltIndexParts {
    pub(crate) raw_docs: String,
    pub(crate) tables: Vec<u8>,
    pub(crate) header: HeaderInfo,
    pub(crate) fields: Vec<FieldRecord>,
    pub(crate) timings: BuildTimings,
}

/// Minimum document count before fanning out owned-document extraction across threads.
const EXTRACT_PARALLEL_THRESHOLD: usize = 512;

/// Validates that no field path is empty, malformed (`.a`, `a.`, `a..b`), or registered twice.
pub(crate) fn validate_field_specs(specs: &[FieldSpec]) -> Result<()> {
    let mut seen = FlatSet::with_capacity(specs.len());
    for spec in specs {
        validate_field_path(&spec.path)?;
        if !seen.insert(spec.path.as_str()) {
            return Err(Error::InvalidSchema(format!(
                "duplicate indexed field '{}'",
                spec.path
            )));
        }
    }
    Ok(())
}

/// Fast inline 8-byte big-endian zero-padded prefix matching [`crate::format::prefix8`].
#[inline(always)]
fn fast_prefix8(s: &[u8]) -> u64 {
    if let Some(head) = s.first_chunk::<8>() {
        u64::from_be_bytes(*head)
    } else {
        let mut buf = [0u8; 8];
        buf[..s.len()].copy_from_slice(s);
        u64::from_be_bytes(buf)
    }
}

/// Builds a compact 24-byte [`CompactStrRef`] borrowing directly from `raw_source`
/// when `s` is an unescaped `Cow::Borrowed` slice inside `raw_source`, or
/// appending into `escaped_arena` otherwise.
#[inline(always)]
fn make_compact_str_ref(
    raw_source: &[u8],
    escaped_arena: &mut String,
    doc_id: u32,
    s: Cow<'_, str>,
) -> Result<CompactStrRef> {
    if !raw_source.is_empty()
        && let Cow::Borrowed(b) = s
    {
        let raw_base = raw_source.as_ptr() as usize;
        let raw_len = raw_source.len();
        let off = (b.as_ptr() as usize).wrapping_sub(raw_base);
        let len = b.len();
        if off <= raw_len
            && len <= raw_len - off
            && off <= u32::MAX as usize
            && len < CompactStrRef::ESCAPED_FLAG as usize
        {
            let p8 = if len == 0 {
                0u64
            } else if let Some(head) = raw_source.get(off..off + 8) {
                let word = u64::from_be_bytes([
                    head[0], head[1], head[2], head[3], head[4], head[5], head[6], head[7],
                ]);
                if len >= 8 {
                    word
                } else {
                    word & (!0u64 << ((8 - len) * 8))
                }
            } else {
                fast_prefix8(b.as_bytes())
            };
            return Ok(CompactStrRef::raw(p8, off as u32, len as u32, doc_id));
        }
    }
    let p8 = fast_prefix8(s.as_bytes());
    let off = u32::try_from(escaped_arena.len())
        .map_err(|_| Error::CapacityExceeded("escaped string arena exceeds u32::MAX bytes".into()))?;
    let len = u32::try_from(s.len())
        .map_err(|_| Error::CapacityExceeded("string field value exceeds u32::MAX bytes".into()))?;
    if len >= CompactStrRef::ESCAPED_FLAG {
        return Err(Error::CapacityExceeded(
            "string field value exceeds 2 GiB limit".into(),
        ));
    }
    escaped_arena.push_str(s.as_ref());
    Ok(CompactStrRef::escaped(p8, off, len, doc_id))
}

#[inline]
fn type_mismatch(field: &str, doc_id: u32, expected: &str, found: &str) -> Error {
    Error::TypeMismatch {
        field: field.to_string(),
        doc_id: Some(doc_id as u64),
        expected: expected.to_string(),
        found: found.to_string(),
    }
}

/// Typed value buffer inside a per-chunk [`FieldAccum`].
pub(super) enum ColumnDataAccum {
    Untyped,
    Int(Vec<(i64, u32)>),
    Float(Vec<(u64, u32)>),
    MixedNumber(Vec<(NumberKey, u32)>),
    Bool(Vec<(bool, u32)>),
    String(Vec<CompactStrRef>),
}

/// Per-field accumulator collected inside each worker thread during extraction,
/// tracking values plus explicit 3-state presence (`null_docs`, `empty_array_docs`)
/// and multi-value status (`is_multivalue`).
pub(super) struct FieldAccum {
    pub(super) data: ColumnDataAccum,
    pub(super) is_multivalue: bool,
    pub(super) null_docs: Vec<u32>,
    pub(super) empty_array_docs: Vec<u32>,
}

impl FieldAccum {
    fn from_spec(spec: &FieldSpec, capacity: usize) -> Self {
        let data = match spec.explicit_type {
            None => ColumnDataAccum::Untyped,
            Some(FieldType::Int) => ColumnDataAccum::Int(Vec::with_capacity(capacity)),
            Some(FieldType::Float) => ColumnDataAccum::Float(Vec::with_capacity(capacity)),
            Some(FieldType::Bool) => ColumnDataAccum::Bool(Vec::with_capacity(capacity)),
            Some(FieldType::String) => ColumnDataAccum::String(Vec::with_capacity(capacity)),
        };
        Self {
            data,
            is_multivalue: false,
            null_docs: Vec::new(),
            empty_array_docs: Vec::new(),
        }
    }

    #[inline(always)]
    fn push_int(&mut self, spec: &FieldSpec, doc_id: u32, i: i64, cap: usize) -> Result<()> {
        match &mut self.data {
            ColumnDataAccum::Untyped => {
                let mut v = Vec::with_capacity(cap);
                v.push((i, doc_id));
                self.data = ColumnDataAccum::Int(v);
                Ok(())
            }
            ColumnDataAccum::Int(v) => {
                v.push((i, doc_id));
                Ok(())
            }
            ColumnDataAccum::Float(float_vec) => {
                // Promote losslessly to MixedNumber so i64 values > 2^53 never round.
                let mut mixed = Vec::with_capacity(float_vec.len() + 1);
                for &(enc, id) in float_vec.iter() {
                    mixed.push((NumberKey::Float(crate::num::decode_f64(enc)), id));
                }
                mixed.push((NumberKey::Int(i), doc_id));
                self.data = ColumnDataAccum::MixedNumber(mixed);
                Ok(())
            }
            ColumnDataAccum::MixedNumber(v) => {
                v.push((NumberKey::Int(i), doc_id));
                Ok(())
            }
            ColumnDataAccum::Bool(_) => Err(type_mismatch(&spec.path, doc_id, "Bool", "Int")),
            ColumnDataAccum::String(_) => Err(type_mismatch(&spec.path, doc_id, "String", "Int")),
        }
    }

    #[inline(always)]
    fn push_float(&mut self, spec: &FieldSpec, doc_id: u32, f: f64, cap: usize) -> Result<()> {
        match &mut self.data {
            ColumnDataAccum::Untyped => {
                let mut v = Vec::with_capacity(cap);
                v.push((encode_f64(f), doc_id));
                self.data = ColumnDataAccum::Float(v);
                Ok(())
            }
            ColumnDataAccum::Float(v) => {
                v.push((encode_f64(f), doc_id));
                Ok(())
            }
            ColumnDataAccum::Int(int_vec) => {
                if spec.explicit_type == Some(FieldType::Int) {
                    return Err(type_mismatch(&spec.path, doc_id, "Int", "Float"));
                }
                // Promote losslessly to MixedNumber so i64 values > 2^53 never round.
                let mut mixed = Vec::with_capacity(int_vec.len() + 1);
                for &(i, id) in int_vec.iter() {
                    mixed.push((NumberKey::Int(i), id));
                }
                mixed.push((NumberKey::Float(f), doc_id));
                self.data = ColumnDataAccum::MixedNumber(mixed);
                Ok(())
            }
            ColumnDataAccum::MixedNumber(v) => {
                v.push((NumberKey::Float(f), doc_id));
                Ok(())
            }
            ColumnDataAccum::Bool(_) => Err(type_mismatch(&spec.path, doc_id, "Bool", "Float")),
            ColumnDataAccum::String(_) => Err(type_mismatch(&spec.path, doc_id, "String", "Float")),
        }
    }

    #[inline(always)]
    fn push_bool(&mut self, spec: &FieldSpec, doc_id: u32, b: bool, cap: usize) -> Result<()> {
        match &mut self.data {
            ColumnDataAccum::Untyped => {
                let mut v = Vec::with_capacity(cap);
                v.push((b, doc_id));
                self.data = ColumnDataAccum::Bool(v);
                Ok(())
            }
            ColumnDataAccum::Bool(v) => {
                v.push((b, doc_id));
                Ok(())
            }
            ColumnDataAccum::Int(_) => Err(type_mismatch(&spec.path, doc_id, "Int", "Bool")),
            ColumnDataAccum::Float(_) | ColumnDataAccum::MixedNumber(_) => {
                Err(type_mismatch(&spec.path, doc_id, "Float", "Bool"))
            }
            ColumnDataAccum::String(_) => Err(type_mismatch(&spec.path, doc_id, "String", "Bool")),
        }
    }

    #[inline(always)]
    fn push_str(
        &mut self,
        spec: &FieldSpec,
        doc_id: u32,
        s: Cow<'_, str>,
        cap: usize,
        raw_source: &[u8],
        escaped_arena: &mut String,
    ) -> Result<()> {
        let entry = make_compact_str_ref(raw_source, escaped_arena, doc_id, s)?;
        match &mut self.data {
            ColumnDataAccum::Untyped => {
                let mut v = Vec::with_capacity(cap);
                v.push(entry);
                self.data = ColumnDataAccum::String(v);
                Ok(())
            }
            ColumnDataAccum::String(v) => {
                v.push(entry);
                Ok(())
            }
            ColumnDataAccum::Int(_) => Err(type_mismatch(&spec.path, doc_id, "Int", "String")),
            ColumnDataAccum::Float(_) | ColumnDataAccum::MixedNumber(_) => {
                Err(type_mismatch(&spec.path, doc_id, "Float", "String"))
            }
            ColumnDataAccum::Bool(_) => Err(type_mismatch(&spec.path, doc_id, "Bool", "String")),
        }
    }

    #[inline(always)]
    fn push(
        &mut self,
        spec: &FieldSpec,
        doc_id: u32,
        value: ExtractedValue<'_>,
        cap: usize,
        raw_source: &[u8],
        escaped_arena: &mut String,
    ) -> Result<()> {
        match value {
            ExtractedValue::Null => {
                self.null_docs.push(doc_id);
                Ok(())
            }
            ExtractedValue::Int(i) => self.push_int(spec, doc_id, i, cap),
            ExtractedValue::Float(f) => self.push_float(spec, doc_id, f, cap),
            ExtractedValue::Bool(b) => self.push_bool(spec, doc_id, b, cap),
            ExtractedValue::Str(s) => self.push_str(spec, doc_id, s, cap, raw_source, escaped_arena),
            ExtractedValue::Array(elems) => {
                self.is_multivalue = true;
                if elems.is_empty() {
                    self.empty_array_docs.push(doc_id);
                    return Ok(());
                }
                for elem in elems {
                    match elem {
                        ScalarValue::Int(i) => self.push_int(spec, doc_id, i, cap)?,
                        ScalarValue::Float(f) => self.push_float(spec, doc_id, f, cap)?,
                        ScalarValue::Bool(b) => self.push_bool(spec, doc_id, b, cap)?,
                        ScalarValue::Str(s) => {
                            self.push_str(spec, doc_id, s, cap, raw_source, escaped_arena)?
                        }
                    }
                }
                Ok(())
            }
        }
    }

    pub(super) fn resolved_type(&self) -> Option<FieldType> {
        match self.data {
            ColumnDataAccum::Untyped => None,
            ColumnDataAccum::Int(_) => Some(FieldType::Int),
            ColumnDataAccum::Float(_) | ColumnDataAccum::MixedNumber(_) => Some(FieldType::Float),
            ColumnDataAccum::Bool(_) => Some(FieldType::Bool),
            ColumnDataAccum::String(_) => Some(FieldType::String),
        }
    }
}

/// Output of one parallel fused streaming extraction worker.
struct ExtractedChunk {
    spans: Vec<(usize, usize)>,
    cols: Vec<FieldAccum>,
    escaped_arena: String,
}

fn extract_range_chunk(
    specs: &[FieldSpec],
    trie: &PathTrie,
    data: &str,
    range_start: usize,
    stop_at: usize,
    is_array: bool,
) -> Result<ExtractedChunk> {
    let bytes = data.as_bytes();
    let est_docs = ((stop_at.saturating_sub(range_start)) / 440).max(16);
    let mut spans = Vec::with_capacity(est_docs);
    let mut cols: Vec<FieldAccum> = specs
        .iter()
        .map(|s| FieldAccum::from_spec(s, est_docs))
        .collect();
    let mut escaped_arena = String::new();

    scan_and_extract_range_str(
        data,
        range_start,
        stop_at,
        is_array,
        trie,
        |start, end, scratch| {
            let local_id = u32::try_from(spans.len())
                .map_err(|_| Error::CapacityExceeded("document count exceeds u32::MAX".into()))?;
            spans.push((start, end));
            for ((slot, col), spec) in scratch
                .iter_mut()
                .zip(cols.iter_mut())
                .zip(specs.iter())
            {
                if let Some(val) = slot.take() {
                    col.push(spec, local_id, val, est_docs, bytes, &mut escaped_arena)?;
                }
            }
            Ok(())
        },
    )?;

    Ok(ExtractedChunk {
        spans,
        cols,
        escaped_arena,
    })
}

fn extract_owned_docs_chunk(
    specs: &[FieldSpec],
    trie: &PathTrie,
    docs: &[Vec<u8>],
    range_start: usize,
    range_end: usize,
) -> Result<(Vec<FieldAccum>, String)> {
    let field_count = specs.len();
    let cap = range_end - range_start;
    let mut cols: Vec<FieldAccum> = specs
        .iter()
        .map(|s| FieldAccum::from_spec(s, cap))
        .collect();
    let mut escaped_arena = String::new();
    let mut scratch: Vec<Option<ExtractedValue<'_>>> = vec![None; field_count];

    for (idx, raw_doc) in docs[range_start..range_end].iter().enumerate() {
        let doc_id = (range_start + idx) as u32;
        extract_fields(raw_doc.as_slice(), trie, &mut scratch)?;
        for ((slot, col), spec) in scratch
            .iter_mut()
            .zip(cols.iter_mut())
            .zip(specs.iter())
        {
            if let Some(val) = slot.take() {
                col.push(spec, doc_id, val, cap, &[], &mut escaped_arena)?;
            }
        }
    }
    Ok((cols, escaped_arena))
}

struct ExtractedJsonPayload {
    spans: Vec<(usize, usize)>,
    escaped_arena: String,
    by_field: Vec<Vec<(FieldAccum, u32, u32)>>,
    scan: Duration,
    extract: Duration,
}

fn extract_json_parallel(
    specs: &[FieldSpec],
    data: &str,
    num_threads: usize,
) -> Result<ExtractedJsonPayload> {
    let bytes = data.as_bytes();
    let field_names: Vec<&str> = specs.iter().map(|s| s.path.as_str()).collect();
    let trie = PathTrie::new(&field_names);

    if num_threads <= 1 {
        let t_extract = Instant::now();
        let est_docs = (bytes.len() / 440).max(16);
        let mut spans = Vec::with_capacity(est_docs);
        let mut cols: Vec<FieldAccum> = specs
            .iter()
            .map(|s| FieldAccum::from_spec(s, est_docs))
            .collect();
        let mut escaped_arena = String::new();

        scan_and_extract_stream_str(data, &trie, |start, end, scratch| {
            let doc_id = u32::try_from(spans.len())
                .map_err(|_| Error::CapacityExceeded("document count exceeds u32::MAX".into()))?;
            spans.push((start, end));
            for ((slot, col), spec) in scratch
                .iter_mut()
                .zip(cols.iter_mut())
                .zip(specs.iter())
            {
                if let Some(val) = slot.take() {
                    col.push(spec, doc_id, val, est_docs, bytes, &mut escaped_arena)?;
                }
            }
            Ok(())
        })?;
        let extract = t_extract.elapsed();
        if escaped_arena.capacity() > escaped_arena.len() + 64 * 1024 {
            escaped_arena.shrink_to_fit();
        }
        let by_field = cols.into_iter().map(|c| vec![(c, 0u32, 0u32)]).collect();
        return Ok(ExtractedJsonPayload {
            spans,
            escaped_arena,
            by_field,
            scan: Duration::ZERO,
            extract,
        });
    }

    let t_scan = Instant::now();
    let (is_array, chunk_starts) = scanner::find_parallel_chunk_starts(bytes, num_threads)?;
    let scan = t_scan.elapsed();

    if chunk_starts.is_empty() {
        let by_field = specs.iter().map(|_| Vec::new()).collect();
        return Ok(ExtractedJsonPayload {
            spans: Vec::new(),
            escaped_arena: String::new(),
            by_field,
            scan,
            extract: Duration::ZERO,
        });
    }

    let t_extract = Instant::now();
    let extracted_chunks: Vec<ExtractedChunk> = if chunk_starts.len() == 1 {
        vec![extract_range_chunk(
            specs,
            &trie,
            data,
            chunk_starts[0],
            bytes.len(),
            is_array,
        )?]
    } else {
        let workers = num_threads.min(chunk_starts.len());
        let next_idx = AtomicUsize::new(0);
        let starts_slice = chunk_starts.as_slice();
        let trie_ref = &trie;
        let run_worker = || -> Result<Vec<(usize, ExtractedChunk)>> {
            let mut local = Vec::with_capacity(8);
            loop {
                let idx = next_idx.fetch_add(1, AtomicOrdering::Relaxed);
                if idx >= starts_slice.len() {
                    break;
                }
                let start = starts_slice[idx];
                let stop_at = starts_slice.get(idx + 1).copied().unwrap_or(bytes.len());
                let chunk = extract_range_chunk(specs, trie_ref, data, start, stop_at, is_array)?;
                local.push((idx, chunk));
            }
            Ok(local)
        };
        let worker_results: Vec<Result<Vec<(usize, ExtractedChunk)>>> =
            std::thread::scope(|scope| {
                let handles: Vec<_> = (1..workers).map(|_| scope.spawn(run_worker)).collect();
                let main_res = run_worker();
                let mut out = Vec::with_capacity(workers);
                out.push(main_res);
                for h in handles {
                    out.push(h.join().unwrap());
                }
                out
            });

        let mut ordered: Vec<Option<ExtractedChunk>> =
            (0..chunk_starts.len()).map(|_| None).collect();
        for res in worker_results {
            for (idx, chunk) in res? {
                ordered[idx] = Some(chunk);
            }
        }
        ordered.into_iter().map(Option::unwrap).collect()
    };
    let extract = t_extract.elapsed();

    if extracted_chunks.len() == 1 {
        let mut chunk = extracted_chunks.into_iter().next().unwrap();
        if chunk.escaped_arena.capacity() > chunk.escaped_arena.len() + 64 * 1024 {
            chunk.escaped_arena.shrink_to_fit();
        }
        let by_field = chunk.cols.into_iter().map(|c| vec![(c, 0u32, 0u32)]).collect();
        return Ok(ExtractedJsonPayload {
            spans: chunk.spans,
            escaped_arena: chunk.escaped_arena,
            by_field,
            scan,
            extract,
        });
    }

    let total_docs: usize = extracted_chunks.iter().map(|c| c.spans.len()).sum();
    if total_docs > u32::MAX as usize {
        return Err(Error::CapacityExceeded(
            "document count exceeds u32::MAX".into(),
        ));
    }
    let total_escaped: usize = extracted_chunks.iter().map(|c| c.escaped_arena.len()).sum();

    let mut spans = Vec::with_capacity(total_docs);
    let mut escaped_arena = String::with_capacity(total_escaped);
    let mut by_field: Vec<Vec<(FieldAccum, u32, u32)>> = (0..specs.len())
        .map(|_| Vec::with_capacity(extracted_chunks.len()))
        .collect();

    for chunk in extracted_chunks {
        let doc_base = spans.len() as u32;
        let esc_base = u32::try_from(escaped_arena.len()).map_err(|_| {
            Error::CapacityExceeded("escaped string arena exceeds u32::MAX bytes".into())
        })?;
        spans.extend_from_slice(&chunk.spans);
        drop(chunk.spans);
        escaped_arena.push_str(&chunk.escaped_arena);
        drop(chunk.escaped_arena);
        for (fi, col) in chunk.cols.into_iter().enumerate() {
            by_field[fi].push((col, doc_base, esc_base));
        }
    }

    Ok(ExtractedJsonPayload {
        spans,
        escaped_arena,
        by_field,
        scan,
        extract,
    })
}

fn sort_all_fields(
    specs: &[FieldSpec],
    by_field: Vec<Vec<(FieldAccum, u32, u32)>>,
    doc_count: u32,
    raw_json: &[u8],
    escaped_arena: &str,
    num_threads: usize,
) -> Result<(Vec<SortedField>, Duration)> {
    let t_sort = Instant::now();
    let sorted_fields: Vec<SortedField> = if specs.len() <= 1 || num_threads <= 1 {
        let mut out = Vec::with_capacity(specs.len());
        for (spec, parts) in specs.iter().zip(by_field) {
            out.push(merge_and_sort_field(
                spec,
                parts,
                doc_count,
                raw_json,
                escaped_arena,
                num_threads,
                num_threads,
            )?);
        }
        out
    } else {
        let threads_per_field = if raw_json.len() < 16 * 1024 * 1024 {
            (num_threads / specs.len()).max(1)
        } else {
            num_threads.div_ceil(specs.len()).max(1)
        };
        let results: Vec<Result<SortedField>> = std::thread::scope(|scope| {
            let handles: Vec<_> = specs
                .iter()
                .zip(by_field)
                .map(|(spec, parts)| {
                    scope.spawn(move || {
                        merge_and_sort_field(
                            spec,
                            parts,
                            doc_count,
                            raw_json,
                            escaped_arena,
                            threads_per_field,
                            num_threads,
                        )
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });

        let mut out = Vec::with_capacity(results.len());
        for res in results {
            out.push(res?);
        }
        out
    };
    Ok((sorted_fields, t_sort.elapsed()))
}

/// Zero-copy split-storage builder taking ownership of a pre-validated UTF-8 `String`.
pub(crate) fn build_split_string(
    specs: &[FieldSpec],
    composites: &[CompositeSpec],
    fulltext_fields: &[String],
    raw_docs: String,
    num_threads: usize,
) -> Result<BuiltIndexParts> {
    let num_threads = num_threads.max(1);
    let (tables, header, fields, scan, extract, sort, write) = {
        let bytes = raw_docs.as_bytes();
        let payload = extract_json_parallel(specs, &raw_docs, num_threads)?;
        let doc_count = payload.spans.len() as u32;
        let (sorted_fields, sort) = sort_all_fields(
            specs,
            payload.by_field,
            doc_count,
            bytes,
            &payload.escaped_arena,
            num_threads,
        )?;

        let (built_composites, built_ft) = build_extensions_from_docs(
            doc_count,
            |id| {
                let (s, e) = payload.spans[id as usize];
                &bytes[s..e]
            },
            composites,
            fulltext_fields,
        )?;

        let t_write = Instant::now();
        let field_cols: Vec<FieldColumn<'_>> = specs
            .iter()
            .zip(sorted_fields.iter())
            .map(|(spec, col)| {
                field_column_from_sorted(&spec.path, col, bytes, payload.escaped_arena.as_bytes())
            })
            .collect();
        let (tables, header, fields) =
            if built_composites.is_empty() && built_ft.is_empty() {
                write_tables_only_parallel_trusted_with_meta(
                    bytes.len(),
                    &payload.spans,
                    &field_cols,
                    num_threads,
                )?
            } else {
                let comp_field_refs: Vec<Vec<&str>> = built_composites
                    .iter()
                    .map(|c| c.fields.iter().map(String::as_str).collect())
                    .collect();
                let comp_val_refs: Vec<Vec<CompositeVal<'_>>> = built_composites
                    .iter()
                    .map(|c| c.values.iter().map(|v| v.as_ref()).collect())
                    .collect();
                let comp_cols: Vec<CompositeColumn<'_>> = built_composites
                    .iter()
                    .enumerate()
                    .map(|(i, c)| c.as_column(&comp_field_refs[i], &comp_val_refs[i]))
                    .collect();
                let ft_refs: Vec<(&str, &[u8])> = built_ft
                    .iter()
                    .map(|(name, blob)| (name.as_str(), blob.as_slice()))
                    .collect();
                write_tables_only_parallel_v5_trusted_with_meta(
                    bytes.len(),
                    &payload.spans,
                    &field_cols,
                    &comp_cols,
                    &ft_refs,
                    num_threads,
                )?
            };
        drop(field_cols);
        drop(sorted_fields);
        drop(payload.spans);
        drop(payload.escaped_arena);
        let write = t_write.elapsed();

        (tables, header, fields, payload.scan, payload.extract, sort, write)
    };

    Ok(BuiltIndexParts {
        raw_docs,
        tables,
        header,
        fields,
        timings: BuildTimings {
            scan,
            extract,
            sort,
            write,
            validate: Duration::ZERO,
        },
    })
}

/// Builds a unified `JIDX0005` SSTable from incrementally inserted `Vec<Vec<u8>>` documents.
pub(crate) fn build_unified_from_owned_docs(
    specs: &[FieldSpec],
    composites: &[CompositeSpec],
    fulltext_fields: &[String],
    docs: &[Vec<u8>],
    num_threads: usize,
) -> Result<(Vec<u8>, BuildTimings)> {
    let doc_count = docs.len();
    if doc_count > u32::MAX as usize {
        return Err(Error::CapacityExceeded(
            "document count exceeds u32::MAX".into(),
        ));
    }
    let num_threads = num_threads.max(1);

    let t_extract = Instant::now();
    let field_names: Vec<&str> = specs.iter().map(|s| s.path.as_str()).collect();
    let trie = PathTrie::new(&field_names);

    let per_chunk: Vec<(Vec<FieldAccum>, String)> = if doc_count < EXTRACT_PARALLEL_THRESHOLD
        || num_threads <= 1
    {
        vec![extract_owned_docs_chunk(specs, &trie, docs, 0, doc_count)?]
    } else {
        let chunk_size = doc_count.div_ceil(num_threads).max(1);
        let mut ranges = Vec::with_capacity(num_threads);
        let mut off = 0;
        while off < doc_count {
            let end = (off + chunk_size).min(doc_count);
            ranges.push((off, end));
            off = end;
        }
        let results: Vec<Result<(Vec<FieldAccum>, String)>> = std::thread::scope(|scope| {
            let handles: Vec<_> = ranges
                .into_iter()
                .map(|(s, e)| {
                    let trie_ref = &trie;
                    scope.spawn(move || extract_owned_docs_chunk(specs, trie_ref, docs, s, e))
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let mut ok = Vec::with_capacity(results.len());
        for res in results {
            ok.push(res?);
        }
        ok
    };

    let total_escaped: usize = per_chunk.iter().map(|(_, esc)| esc.len()).sum();
    let mut escaped_arena = String::with_capacity(total_escaped);
    let mut by_field: Vec<Vec<(FieldAccum, u32, u32)>> = (0..specs.len())
        .map(|_| Vec::with_capacity(per_chunk.len()))
        .collect();
    for (cols, chunk_esc) in per_chunk {
        let esc_base = u32::try_from(escaped_arena.len()).map_err(|_| {
            Error::CapacityExceeded("escaped string arena exceeds u32::MAX bytes".into())
        })?;
        escaped_arena.push_str(&chunk_esc);
        for (fi, col) in cols.into_iter().enumerate() {
            by_field[fi].push((col, 0, esc_base));
        }
    }
    let extract = t_extract.elapsed();

    let (sorted_fields, sort) = sort_all_fields(
        specs,
        by_field,
        doc_count as u32,
        &[],
        &escaped_arena,
        num_threads,
    )?;

    let (built_composites, built_ft) = build_extensions_from_docs(
        doc_count as u32,
        |id| docs[id as usize].as_slice(),
        composites,
        fulltext_fields,
    )?;

    let t_write = Instant::now();
    let field_cols: Vec<FieldColumn<'_>> = specs
        .iter()
        .zip(sorted_fields.iter())
        .map(|(spec, col)| {
            field_column_from_sorted(&spec.path, col, &[], escaped_arena.as_bytes())
        })
        .collect();
    let raw_slices: Vec<&[u8]> = docs.iter().map(Vec::as_slice).collect();
    let finished = if built_composites.is_empty() && built_ft.is_empty() {
        write_sstable_parallel_with_threads(
            DocInput::Slices(&raw_slices),
            &field_cols,
            num_threads,
        )?
    } else {
        let comp_field_refs: Vec<Vec<&str>> = built_composites
            .iter()
            .map(|c| c.fields.iter().map(String::as_str).collect())
            .collect();
        let comp_val_refs: Vec<Vec<CompositeVal<'_>>> = built_composites
            .iter()
            .map(|c| c.values.iter().map(|v| v.as_ref()).collect())
            .collect();
        let comp_cols: Vec<CompositeColumn<'_>> = built_composites
            .iter()
            .enumerate()
            .map(|(i, c)| c.as_column(&comp_field_refs[i], &comp_val_refs[i]))
            .collect();
        let ft_refs: Vec<(&str, &[u8])> = built_ft
            .iter()
            .map(|(name, blob)| (name.as_str(), blob.as_slice()))
            .collect();
        write_sstable_parallel_v5_with_threads(
            DocInput::Slices(&raw_slices),
            &field_cols,
            &comp_cols,
            &ft_refs,
            num_threads,
        )?
    };
    let write = t_write.elapsed();

    Ok((
        finished,
        BuildTimings {
            scan: Duration::ZERO,
            extract,
            sort,
            write,
            validate: Duration::ZERO,
        },
    ))
}
