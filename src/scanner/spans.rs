//! Exact `(start, end)` top-level document span scanning using speculative
//! single-pass parallel SWAR bitmasks.

use crate::error::{Error, Result};

use super::swar::{
    PARALLEL_THRESHOLD, classify_block_64, classify_tail, compute_escaped_mask, leading_escape_at,
    prefix_xor,
};

/// Compact `{` or `}` delimiter event recorded during single-pass speculative scanning.
#[derive(Debug, Clone, Copy)]
struct BraceEvent {
    /// Byte offset (`pos` for `{`, `pos + 1` for `}`).
    pos: usize,
    /// Relative nesting depth at which this brace opens or closes.
    rel_depth: i32,
    /// `true` for opening `{`, `false` for closing `}`.
    is_open: bool,
}

/// Result of a single speculative scan over one chunk under both possible starting
/// string states (`start_in_string == false` and `start_in_string == true`).
struct SpeculativeChunk {
    quote_parity: bool,
    delta_outside: i32,
    min_depth_outside: i32,
    events_outside: Vec<BraceEvent>,
    delta_inside: i32,
    min_depth_inside: i32,
    events_inside: Vec<BraceEvent>,
}

/// Updates relative depth, minimum depth, and `{`/`}` events for all structural
/// bits in `struct_bits` within one block starting at `base`.
#[inline(always)]
fn process_struct_bits(
    data: &[u8],
    base: usize,
    opens: u64,
    mut struct_bits: u64,
    depth: &mut i32,
    min_depth: &mut i32,
    events: &mut Vec<BraceEvent>,
) {
    while struct_bits != 0 {
        let tz = struct_bits.trailing_zeros() as usize;
        let bit = 1u64 << tz;
        struct_bits &= struct_bits - 1;
        let pos = base + tz;
        if (opens & bit) != 0 {
            if data[pos] == b'{' {
                events.push(BraceEvent {
                    pos,
                    rel_depth: *depth,
                    is_open: true,
                });
            }
            *depth += 1;
        } else {
            *depth -= 1;
            if *depth < *min_depth {
                *min_depth = *depth;
            }
            if data[pos] == b'}' {
                events.push(BraceEvent {
                    pos: pos + 1,
                    rel_depth: *depth,
                    is_open: false,
                });
            }
        }
    }
}

/// Single-pass parallel worker: scans `data[start..end]` ONCE and records depth
/// deltas and brace events under both starting string assumptions.
///
/// When `track_inside` is `false` (chunk 0, which always starts outside strings),
/// the `inside` tracking is skipped completely.
fn scan_chunk_speculative(
    data: &[u8],
    start: usize,
    end: usize,
    track_inside: bool,
) -> SpeculativeChunk {
    let mut prev_escaped = leading_escape_at(data, start);
    let mut in_str_0 = false;

    let mut depth_0: i32 = 0;
    let mut min_depth_0: i32 = 0;
    let mut events_0 = Vec::with_capacity((end - start) / 200);

    let mut depth_1: i32 = 0;
    let mut min_depth_1: i32 = 0;
    let mut events_1 = Vec::new();

    let chunk = &data[start..end];
    let mut base = start;
    let (blocks, rem) = chunk.as_chunks::<64>();
    for block in blocks {
        let m = classify_block_64(block);
        let (escaped, next_esc) = compute_escaped_mask(m.backslashes, prev_escaped);
        prev_escaped = next_esc;

        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_str_0 {
            str_mask = !str_mask;
        }
        in_str_0 = (str_mask as i64) < 0;

        let all_struct = m.opens | m.closes;
        if all_struct != 0 {
            let outside_0 = all_struct & !str_mask;
            if outside_0 != 0 {
                process_struct_bits(
                    data,
                    base,
                    m.opens,
                    outside_0,
                    &mut depth_0,
                    &mut min_depth_0,
                    &mut events_0,
                );
            }
            if track_inside {
                let outside_1 = all_struct & str_mask;
                if outside_1 != 0 {
                    process_struct_bits(
                        data,
                        base,
                        m.opens,
                        outside_1,
                        &mut depth_1,
                        &mut min_depth_1,
                        &mut events_1,
                    );
                }
            }
        }
        base += 64;
    }

    if !rem.is_empty() {
        let m = classify_tail(rem);
        let (escaped, _) = compute_escaped_mask(m.backslashes, prev_escaped);
        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_str_0 {
            str_mask = !str_mask;
        }
        let last_bit = 1u64 << (rem.len() - 1);
        in_str_0 = (str_mask & last_bit) != 0;

        let valid_mask = (1u64 << rem.len()) - 1;
        let all_struct = (m.opens | m.closes) & valid_mask;
        if all_struct != 0 {
            let outside_0 = all_struct & !str_mask;
            if outside_0 != 0 {
                process_struct_bits(
                    data,
                    base,
                    m.opens,
                    outside_0,
                    &mut depth_0,
                    &mut min_depth_0,
                    &mut events_0,
                );
            }
            if track_inside {
                let outside_1 = all_struct & str_mask;
                if outside_1 != 0 {
                    process_struct_bits(
                        data,
                        base,
                        m.opens,
                        outside_1,
                        &mut depth_1,
                        &mut min_depth_1,
                        &mut events_1,
                    );
                }
            }
        }
    }

    SpeculativeChunk {
        quote_parity: in_str_0,
        delta_outside: depth_0,
        min_depth_outside: min_depth_0,
        events_outside: events_0,
        delta_inside: depth_1,
        min_depth_inside: min_depth_1,
        events_inside: events_1,
    }
}

/// Processes unquoted structural delimiter bits within one 64-byte block.
#[inline(always)]
#[allow(clippy::too_many_arguments)]
fn process_single_thread_struct_bits(
    data: &[u8],
    base: usize,
    opens: u64,
    mut struct_bits: u64,
    doc_depth: i32,
    depth: &mut i32,
    open_start: &mut Option<usize>,
    prev_end: &mut usize,
    spans: &mut Vec<(usize, usize)>,
) -> Result<()> {
    while struct_bits != 0 {
        let tz = struct_bits.trailing_zeros() as usize;
        let bit = 1u64 << tz;
        struct_bits &= struct_bits - 1;
        let pos = base + tz;
        if (opens & bit) != 0 {
            if *depth == doc_depth && data[pos] == b'{' {
                if open_start.is_some() {
                    return Err(Error::InvalidJson(format!(
                        "nested unclosed document at byte {pos}"
                    )));
                }
                *open_start = Some(pos);
            }
            *depth += 1;
        } else {
            *depth -= 1;
            if *depth < 0 {
                return Err(Error::InvalidJson(
                    "unbalanced JSON braces/brackets: negative nesting depth".to_string(),
                ));
            }
            if *depth == doc_depth && data[pos] == b'}' {
                let s = open_start.take().ok_or_else(|| {
                    Error::InvalidJson(format!(
                        "malformed JSON closing brace at byte {pos} without opening brace"
                    ))
                })?;
                let e = pos + 1;
                if s >= e || s < *prev_end {
                    return Err(Error::InvalidJson(format!(
                        "malformed JSON document span ({s}, {e}) following offset {}",
                        *prev_end
                    )));
                }
                spans.push((s, e));
                *prev_end = e;
            }
        }
    }
    Ok(())
}

/// Single-threaded fast path: scans `data` in one pass with known initial state
/// `(in_string = false, depth = 0)` and emits validated `(start, end)` spans directly.
fn scan_single_threaded(data: &[u8], doc_depth: i32) -> Result<Vec<(usize, usize)>> {
    let mut prev_escaped = 0u64;
    let mut in_string = false;
    let mut depth: i32 = 0;
    let mut open_start: Option<usize> = None;
    let mut prev_end = 0usize;
    let mut spans = Vec::new();

    let mut base = 0usize;
    let (blocks, rem) = data.as_chunks::<64>();
    for block in blocks {
        let m = classify_block_64(block);
        let (escaped, next_esc) = compute_escaped_mask(m.backslashes, prev_escaped);
        prev_escaped = next_esc;

        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_string {
            str_mask = !str_mask;
        }
        in_string = (str_mask as i64) < 0;

        let struct_bits = (m.opens | m.closes) & !str_mask;
        if struct_bits != 0 {
            process_single_thread_struct_bits(
                data,
                base,
                m.opens,
                struct_bits,
                doc_depth,
                &mut depth,
                &mut open_start,
                &mut prev_end,
                &mut spans,
            )?;
        }
        base += 64;
    }

    if !rem.is_empty() {
        let m = classify_tail(rem);
        let (escaped, _) = compute_escaped_mask(m.backslashes, prev_escaped);
        let unescaped_quotes = m.quotes & !escaped;
        let mut str_mask = prefix_xor(unescaped_quotes);
        if in_string {
            str_mask = !str_mask;
        }
        let last_bit = 1u64 << (rem.len() - 1);
        in_string = (str_mask & last_bit) != 0;

        let valid_mask = (1u64 << rem.len()) - 1;
        let struct_bits = (m.opens | m.closes) & !str_mask & valid_mask;
        if struct_bits != 0 {
            process_single_thread_struct_bits(
                data,
                base,
                m.opens,
                struct_bits,
                doc_depth,
                &mut depth,
                &mut open_start,
                &mut prev_end,
                &mut spans,
            )?;
        }
    }

    if in_string {
        return Err(Error::InvalidJson("unterminated JSON string".to_string()));
    }
    if depth != 0 {
        return Err(Error::InvalidJson(format!(
            "unbalanced JSON braces/brackets: final depth {depth}"
        )));
    }
    if open_start.is_some() {
        return Err(Error::InvalidJson(
            "unbalanced JSON documents: unclosed top-level object".to_string(),
        ));
    }

    Ok(spans)
}

/// Scans raw JSON bytes (either a JSON array of objects `[ {...}, {...} ]` or NDJSON
/// `{...}\n{...}`) using 100% safe 64-bit SWAR + single-pass speculative parallel
/// structural scanning, returning `(start, end)` byte spans of every top-level JSON
/// object.
///
/// Each returned `(start, end)` range slices directly into `data` as a valid JSON
/// object slice `&data[start..end]`, starting with `{` and ending immediately after
/// its matching `}`.
///
/// # Parallelism
///
/// For inputs of at least 256 KiB on multi-core CPUs, scanning fans out across
/// [`std::thread::available_parallelism`] threads via [`std::thread::scope`] in a
/// **single pass** over the input buffer, followed by a tiny serial prefix resolution
/// of per-chunk brace events. Smaller inputs run on the calling thread directly.
///
/// # Errors
///
/// Returns [`Error::InvalidJson`] if the input does not start with `[` or `{`,
/// contains an unterminated string literal, dips to negative nesting depth, or
/// has unbalanced or malformed braces/brackets.
pub fn scan_document_spans(data: &[u8]) -> Result<Vec<(usize, usize)>> {
    let num_threads = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(1);
    scan_document_spans_with_threads(data, num_threads)
}

/// Like [`scan_document_spans`], but caps parallelism to at most `max_threads`
/// worker threads (`max_threads <= 1` runs the single-threaded fast path).
pub fn scan_document_spans_with_threads(
    data: &[u8],
    max_threads: usize,
) -> Result<Vec<(usize, usize)>> {
    let first_non_ws = match data.iter().position(|b| !b.is_ascii_whitespace()) {
        Some(pos) => pos,
        None => return Ok(Vec::new()),
    };

    let doc_depth = match data[first_non_ws] {
        b'[' => 1,
        b'{' => 0,
        other => {
            return Err(Error::InvalidJson(format!(
                "expected JSON array '[' or object '{{', found byte 0x{other:02x}"
            )));
        }
    };

    let num_threads = max_threads.max(1);

    if data.len() < PARALLEL_THRESHOLD || num_threads <= 1 {
        return scan_single_threaded(data, doc_depth);
    }

    // Divide the buffer into 64-byte-aligned chunks for clean 64-byte block processing.
    let chunk_size = (data.len().div_ceil(num_threads)).max(64 * 1024);
    let chunk_size = (chunk_size + 63) & !63;

    let mut ranges = Vec::with_capacity(num_threads);
    let mut off = 0;
    while off < data.len() {
        let end = (off + chunk_size).min(data.len());
        ranges.push((off, end));
        off = end;
    }

    // Single parallel pass: scan every chunk ONCE speculatively under both string states.
    let chunks: Vec<SpeculativeChunk> = std::thread::scope(|scope| {
        let handles: Vec<_> = ranges
            .iter()
            .enumerate()
            .map(|(idx, &(s, e))| {
                let track_inside = idx > 0;
                scope.spawn(move || scan_chunk_speculative(data, s, e, track_inside))
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });

    // Resolve true (in_string, depth) per chunk and validate global balance.
    let mut resolved = Vec::with_capacity(chunks.len());
    let mut cur_in_str = false;
    let mut cur_depth: i32 = 0;
    let mut est_events = 0usize;

    for chunk in &chunks {
        let (delta, min_rel, ev_len) = if cur_in_str {
            (
                chunk.delta_inside,
                chunk.min_depth_inside,
                chunk.events_inside.len(),
            )
        } else {
            (
                chunk.delta_outside,
                chunk.min_depth_outside,
                chunk.events_outside.len(),
            )
        };
        if cur_depth + min_rel < 0 {
            return Err(Error::InvalidJson(
                "unbalanced JSON braces/brackets: negative nesting depth".to_string(),
            ));
        }
        resolved.push((cur_in_str, cur_depth));
        est_events += ev_len;
        cur_depth += delta;
        cur_in_str ^= chunk.quote_parity;
    }

    if cur_in_str {
        return Err(Error::InvalidJson("unterminated JSON string".to_string()));
    }
    if cur_depth != 0 {
        return Err(Error::InvalidJson(format!(
            "unbalanced JSON braces/brackets: final depth {cur_depth}"
        )));
    }

    // Collect validated top-level document spans from the winning speculative event lists.
    let mut spans = Vec::with_capacity(est_events / 2);
    let mut open_start: Option<usize> = None;
    let mut prev_end = 0usize;

    for (chunk, &(in_str, start_depth)) in chunks.iter().zip(resolved.iter()) {
        let events = if in_str {
            &chunk.events_inside
        } else {
            &chunk.events_outside
        };
        let target_rel = doc_depth - start_depth;
        for &ev in events {
            if ev.rel_depth != target_rel {
                continue;
            }
            if ev.is_open {
                if open_start.is_some() {
                    return Err(Error::InvalidJson(format!(
                        "nested unclosed document at byte {}",
                        ev.pos
                    )));
                }
                open_start = Some(ev.pos);
            } else {
                let s = open_start.take().ok_or_else(|| {
                    Error::InvalidJson(format!(
                        "malformed JSON closing brace at byte {} without opening brace",
                        ev.pos
                    ))
                })?;
                let e = ev.pos;
                if s >= e || s < prev_end {
                    return Err(Error::InvalidJson(format!(
                        "malformed JSON document span ({s}, {e}) following offset {prev_end}"
                    )));
                }
                spans.push((s, e));
                prev_end = e;
            }
        }
    }

    if open_start.is_some() {
        return Err(Error::InvalidJson(
            "unbalanced JSON documents: unclosed top-level object".to_string(),
        ));
    }

    Ok(spans)
}

