//! Selective document extraction, strict validation, and fused single-pass streaming drivers.

use crate::error::{Error, Result};

use super::parse::{
    ParseErr, find_qbc_short, parse_scalar, parse_scalar_array, parse_string_escaped,
    skip_compound_strict, skip_value, skip_ws,
};
use super::trie::{ExtractedValue, PathTrie, TrieNode};

/// Strictly validates that `doc` is a single complete, well-formed RFC 8259 JSON object encoded
/// in valid UTF-8, with no trailing non-whitespace bytes after the closing `}`.
///
/// Allocates zero heap memory for JSON nesting depths up to 64.
pub fn validate_json_object(doc: &[u8]) -> Result<()> {
    validate_json_object_inner(doc).map_err(|e| e.into_error(None))
}

#[inline]
fn validate_json_object_inner(doc: &[u8]) -> std::result::Result<(), ParseErr> {
    std::str::from_utf8(doc).map_err(|_| ParseErr::InvalidUtf8)?;
    let pos = skip_ws(doc, 0);
    if pos >= doc.len() {
        return Err(ParseErr::EmptyDoc);
    }
    if doc[pos] != b'{' {
        return Err(ParseErr::ExpectedRootObject(doc[pos]));
    }
    let end = skip_compound_strict(doc, pos)?;
    let tail = skip_ws(doc, end);
    if tail < doc.len() {
        return Err(ParseErr::TrailingAfterObject(tail, doc[tail]));
    }
    Ok(())
}

/// Selectively extracts every path registered in `trie` from a single JSON object document `doc`,
/// while strictly validating the entire document against RFC 8259 and UTF-8.
///
/// Populates `out[field_idx]` for each matched path (with **last-key-wins** semantics on duplicate
/// keys) and leaves missing paths as `None`. Clears `out[..trie.field_count()]` before parsing so
/// callers can reuse a single scratch slice across documents.
///
/// Even when `trie.field_count() == 0`, the entire JSON object is strictly validated.
pub fn extract_fields<'a>(
    doc: &'a [u8],
    trie: &PathTrie,
    out: &mut [Option<ExtractedValue<'a>>],
) -> Result<()> {
    let field_count = trie.field_count();
    if out.len() < field_count {
        return Err(Error::InvalidQuery(format!(
            "output slice too small: got {}, need at least {field_count}",
            out.len()
        )));
    }

    for slot in &mut out[..field_count] {
        *slot = None;
    }

    if field_count == 0 {
        return validate_json_object(doc);
    }

    let doc_str = std::str::from_utf8(doc).map_err(|_| ParseErr::InvalidUtf8.into_error(None))?;

    let pos = skip_ws(doc, 0);
    if pos >= doc.len() {
        return Err(ParseErr::EmptyDoc.into_error(None));
    }
    if doc[pos] != b'{' {
        return Err(ParseErr::ExpectedRootObject(doc[pos]).into_error(None));
    }

    let end = if trie.is_flat_unique {
        extract_flat_object(doc, Some(doc_str), pos + 1, trie, out)
    } else {
        extract_object(doc, Some(doc_str), pos + 1, trie, 0, out)
    }
    .map_err(|e| e.into_error(Some(trie)))?;

    let tail = skip_ws(doc, end);
    if tail < doc.len() {
        return Err(ParseErr::TrailingAfterObject(tail, doc[tail]).into_error(None));
    }
    Ok(())
}

/// **Fused single-pass streaming scanner + selective extractor** for JSON arrays (`[ {...}, ... ]`)
/// and newline-delimited JSON (`{...}\n{...}`, NDJSON).
#[allow(dead_code)]
pub fn scan_and_extract_stream<'a, F>(data: &'a [u8], trie: &PathTrie, on_doc: F) -> Result<()>
where
    F: FnMut(usize, usize, &mut [Option<ExtractedValue<'a>>]) -> Result<()>,
{
    let data_str = std::str::from_utf8(data).map_err(|_| ParseErr::InvalidUtf8.into_error(None))?;
    scan_and_extract_stream_validated(data_str, trie, on_doc)
}

/// Same as [`scan_and_extract_stream`], accepting an already-validated `&str` to avoid redundant
/// UTF-8 validation when the caller owns a `String`.
pub fn scan_and_extract_stream_str<'a, F>(
    data: &'a str,
    trie: &PathTrie,
    on_doc: F,
) -> Result<()>
where
    F: FnMut(usize, usize, &mut [Option<ExtractedValue<'a>>]) -> Result<()>,
{
    scan_and_extract_stream_validated(data, trie, on_doc)
}

fn scan_and_extract_stream_validated<'a, F>(
    data_str: &'a str,
    trie: &PathTrie,
    on_doc: F,
) -> Result<()>
where
    F: FnMut(usize, usize, &mut [Option<ExtractedValue<'a>>]) -> Result<()>,
{
    let data = data_str.as_bytes();
    let pos = skip_ws(data, 0);
    if pos >= data.len() {
        return Ok(());
    }

    match data[pos] {
        b'[' => {
            let start = skip_ws(data, pos + 1);
            if start >= data.len() {
                return Err(ParseErr::UnterminatedArray.into_error(None));
            }
            if data[start] == b']' {
                let tail = skip_ws(data, start + 1);
                if tail < data.len() {
                    return Err(ParseErr::TrailingAfterArray(tail, data[tail]).into_error(None));
                }
                return Ok(());
            }
            scan_and_extract_range_inner::<false, _>(
                data,
                Some(data_str),
                start,
                data.len(),
                true,
                trie,
                on_doc,
            )
        }
        b'{' => scan_and_extract_range_inner::<false, _>(
            data,
            Some(data_str),
            pos,
            data.len(),
            false,
            trie,
            on_doc,
        ),
        other => Err(ParseErr::ExpectedTopLevel(other).into_error(None)),
    }
}

/// **Fused single-pass range streaming scanner + selective extractor** for parallel chunked
/// ingestion of JSON arrays (`is_array == true`) and NDJSON (`is_array == false`).
#[allow(dead_code)]
pub fn scan_and_extract_range<'a, F>(
    data: &'a [u8],
    range_start: usize,
    stop_at: usize,
    is_array: bool,
    trie: &PathTrie,
    on_doc: F,
) -> Result<()>
where
    F: FnMut(usize, usize, &mut [Option<ExtractedValue<'a>>]) -> Result<()>,
{
    scan_and_extract_range_inner::<true, _>(data, None, range_start, stop_at, is_array, trie, on_doc)
}

/// Same as [`scan_and_extract_range`], accepting an already-validated `&str` to skip per-document
/// UTF-8 re-validation during parallel extraction over a `String` buffer.
pub fn scan_and_extract_range_str<'a, F>(
    data: &'a str,
    range_start: usize,
    stop_at: usize,
    is_array: bool,
    trie: &PathTrie,
    on_doc: F,
) -> Result<()>
where
    F: FnMut(usize, usize, &mut [Option<ExtractedValue<'a>>]) -> Result<()>,
{
    scan_and_extract_range_inner::<false, _>(
        data.as_bytes(),
        Some(data),
        range_start,
        stop_at,
        is_array,
        trie,
        on_doc,
    )
}

fn scan_and_extract_range_inner<'a, const CHECK_DOC_UTF8: bool, F>(
    data: &'a [u8],
    data_str: Option<&'a str>,
    range_start: usize,
    stop_at: usize,
    is_array: bool,
    trie: &PathTrie,
    mut on_doc: F,
) -> Result<()>
where
    F: FnMut(usize, usize, &mut [Option<ExtractedValue<'a>>]) -> Result<()>,
{
    let limit = stop_at.min(data.len());
    if range_start >= limit {
        return Ok(());
    }

    let mut pos = skip_ws(data, range_start);
    if pos >= limit {
        return Ok(());
    }

    let mut scratch: Vec<Option<ExtractedValue<'a>>> = vec![None; trie.field_count()];

    if is_array {
        loop {
            if data[pos] != b'{' {
                return Err(ParseErr::ExpectedObjectInArray(pos, data[pos]).into_error(None));
            }
            let doc_start = pos;
            let doc_end = extract_one_streaming_doc(data, data_str, pos, trie, &mut scratch)
                .map_err(|e| e.into_error(Some(trie)))?;
            if CHECK_DOC_UTF8 && std::str::from_utf8(&data[doc_start..doc_end]).is_err() {
                return Err(ParseErr::InvalidUtf8.into_error(None));
            }
            on_doc(doc_start, doc_end, &mut scratch)?;

            pos = skip_ws(data, doc_end);
            if pos >= data.len() {
                return Err(ParseErr::UnterminatedArray.into_error(None));
            }
            match data[pos] {
                b',' => {
                    pos = skip_ws(data, pos + 1);
                    if pos >= data.len() {
                        return Err(ParseErr::UnterminatedArrayAfterComma.into_error(None));
                    }
                    if pos >= limit {
                        if data[pos] == b']' {
                            return Err(
                                ParseErr::ExpectedObjectInArray(pos, data[pos]).into_error(None)
                            );
                        }
                        return Ok(());
                    }
                }
                b']' => {
                    if stop_at >= data.len() {
                        let tail = skip_ws(data, pos + 1);
                        if tail < data.len() {
                            return Err(
                                ParseErr::TrailingAfterArray(tail, data[tail]).into_error(None)
                            );
                        }
                    }
                    return Ok(());
                }
                other => {
                    return Err(ParseErr::ExpectedCommaOrCloseBracket(pos, other).into_error(None));
                }
            }
        }
    } else {
        while pos < limit {
            if data[pos] != b'{' {
                return Err(ParseErr::ExpectedObjectInNdjson(pos, data[pos]).into_error(None));
            }
            let doc_start = pos;
            let doc_end = extract_one_streaming_doc(data, data_str, pos, trie, &mut scratch)
                .map_err(|e| e.into_error(Some(trie)))?;
            if CHECK_DOC_UTF8 && std::str::from_utf8(&data[doc_start..doc_end]).is_err() {
                return Err(ParseErr::InvalidUtf8.into_error(None));
            }
            on_doc(doc_start, doc_end, &mut scratch)?;
            pos = skip_ws(data, doc_end);
        }
        Ok(())
    }
}

#[inline(always)]
fn extract_one_streaming_doc<'a>(
    data: &'a [u8],
    data_str: Option<&'a str>,
    open_brace: usize,
    trie: &PathTrie,
    scratch: &mut [Option<ExtractedValue<'a>>],
) -> std::result::Result<usize, ParseErr> {
    if trie.field_count() == 0 {
        return skip_compound_strict(data, open_brace);
    }
    for slot in scratch.iter_mut() {
        *slot = None;
    }
    if trie.is_flat_unique {
        extract_flat_object(data, data_str, open_brace + 1, trie, scratch)
    } else {
        extract_object(data, data_str, open_brace + 1, trie, 0, scratch)
    }
}

/// Non-recursive, strictly RFC 8259-compliant fast path for flat unique top-level tries.
#[inline(always)]
fn extract_flat_object<'a>(
    doc: &'a [u8],
    doc_str: Option<&'a str>,
    mut pos: usize,
    trie: &PathTrie,
    out: &mut [Option<ExtractedValue<'a>>],
) -> std::result::Result<usize, ParseErr> {
    let len = doc.len();
    let root = &trie.nodes[0];

    if pos >= len {
        return Err(ParseErr::UnexpectedEofObject);
    }
    if doc[pos] != b'"' {
        pos = skip_ws(doc, pos);
        if pos >= len {
            return Err(ParseErr::UnexpectedEofObject);
        }
        if doc[pos] == b'}' {
            return Ok(pos + 1);
        }
        if doc[pos] != b'"' {
            return Err(ParseErr::ExpectedObjectKey(pos, doc[pos]));
        }
    }

    loop {
        let (slot_match, after_key) = read_key_and_lookup_flat(doc, pos + 1, trie, root)?;
        pos = after_key;
        if pos < len && doc[pos] == b':' {
            pos += 1;
        } else {
            pos = skip_ws(doc, pos);
            if pos >= len || doc[pos] != b':' {
                return Err(ParseErr::ExpectedColon(pos));
            }
            pos += 1;
        }
        if pos >= len {
            return Err(ParseErr::UnexpectedEofAfterColon);
        }
        if doc[pos] <= b' ' {
            pos = skip_ws(doc, pos);
            if pos >= len {
                return Err(ParseErr::UnexpectedEofAfterColon);
            }
        }

        match slot_match {
            None => {
                pos = skip_value(doc, pos)?;
            }
            Some(slot) => match doc[pos] {
                b'{' => {
                    out[slot] = None;
                    pos = skip_compound_strict(doc, pos)?;
                }
                b'[' => {
                    let (elems, after_arr) = parse_scalar_array(doc, doc_str, pos, slot)?;
                    pos = after_arr;
                    out[slot] = Some(ExtractedValue::Array(elems));
                }
                _ => {
                    let (val, after_val) = parse_scalar(doc, doc_str, pos)?;
                    pos = after_val;
                    out[slot] = Some(val);
                }
            },
        }

        if pos < len {
            let b = doc[pos];
            if b == b',' {
                pos += 1;
                if pos < len && doc[pos] == b'"' {
                    continue;
                }
                pos = skip_ws(doc, pos);
                if pos >= len {
                    return Err(ParseErr::UnexpectedEofAfterComma);
                }
                if doc[pos] != b'"' {
                    return Err(ParseErr::ExpectedObjectKey(pos, doc[pos]));
                }
                continue;
            }
            if b == b'}' {
                return Ok(pos + 1);
            }
        }

        pos = skip_ws(doc, pos);
        if pos >= len {
            return Err(ParseErr::UnexpectedEofObject);
        }
        match doc[pos] {
            b',' => {
                pos = skip_ws(doc, pos + 1);
                if pos >= len {
                    return Err(ParseErr::UnexpectedEofAfterComma);
                }
                if doc[pos] != b'"' {
                    return Err(ParseErr::ExpectedObjectKey(pos, doc[pos]));
                }
            }
            b'}' => return Ok(pos + 1),
            other => return Err(ParseErr::ExpectedCommaOrCloseBrace(pos, other)),
        }
    }
}

/// Strictly parses and validates a JSON object against `trie.nodes[node_idx]` (general recursive
/// path for nested dot-paths and duplicate registered paths).
fn extract_object<'a>(
    doc: &'a [u8],
    doc_str: Option<&'a str>,
    mut pos: usize,
    trie: &PathTrie,
    node_idx: usize,
    out: &mut [Option<ExtractedValue<'a>>],
) -> std::result::Result<usize, ParseErr> {
    let node = &trie.nodes[node_idx];

    pos = skip_ws(doc, pos);
    if pos >= doc.len() {
        return Err(ParseErr::UnexpectedEofObject);
    }
    if doc[pos] == b'}' {
        return Ok(pos + 1);
    }

    loop {
        if doc[pos] != b'"' {
            return Err(ParseErr::ExpectedObjectKey(pos, doc[pos]));
        }

        let (key_match, after_key) = read_key_and_lookup(doc, pos + 1, trie, node)?;
        pos = skip_ws(doc, after_key);
        if pos >= doc.len() || doc[pos] != b':' {
            return Err(ParseErr::ExpectedColon(pos));
        }
        pos = skip_ws(doc, pos + 1);
        if pos >= doc.len() {
            return Err(ParseErr::UnexpectedEofAfterColon);
        }

        match key_match {
            None => {
                pos = skip_value(doc, pos)?;
            }
            Some(child_idx) => {
                let child = &trie.nodes[child_idx];
                let first = doc[pos];
                if first == b'{' && !child.children.is_empty() {
                    clear_subtree(trie, child_idx, out);
                    pos = extract_object(doc, doc_str, pos + 1, trie, child_idx, out)?;
                } else if !child.leaves.is_empty() && first == b'[' {
                    if !child.children.is_empty() {
                        clear_descendants(trie, child_idx, out);
                    }
                    let (elems, after_arr) =
                        parse_scalar_array(doc, doc_str, pos, child.leaves[0])?;
                    pos = after_arr;
                    assign_leaves(&child.leaves, ExtractedValue::Array(elems), out);
                } else if !child.leaves.is_empty() && first != b'{' {
                    if !child.children.is_empty() {
                        clear_descendants(trie, child_idx, out);
                    }
                    let (val, after_val) = parse_scalar(doc, doc_str, pos)?;
                    pos = after_val;
                    assign_leaves(&child.leaves, val, out);
                } else {
                    clear_subtree(trie, child_idx, out);
                    pos = skip_value(doc, pos)?;
                }
            }
        }

        pos = skip_ws(doc, pos);
        if pos >= doc.len() {
            return Err(ParseErr::UnexpectedEofObject);
        }
        match doc[pos] {
            b',' => {
                pos = skip_ws(doc, pos + 1);
                if pos >= doc.len() {
                    return Err(ParseErr::UnexpectedEofAfterComma);
                }
            }
            b'}' => return Ok(pos + 1),
            other => return Err(ParseErr::ExpectedCommaOrCloseBrace(pos, other)),
        }
    }
}

fn clear_subtree(trie: &PathTrie, node_idx: usize, out: &mut [Option<ExtractedValue<'_>>]) {
    let node = &trie.nodes[node_idx];
    for &idx in &node.leaves {
        out[idx] = None;
    }
    for child in &node.children {
        clear_subtree(trie, child.node_idx, out);
    }
}

#[cold]
fn clear_descendants(trie: &PathTrie, node_idx: usize, out: &mut [Option<ExtractedValue<'_>>]) {
    for child in &trie.nodes[node_idx].children {
        clear_subtree(trie, child.node_idx, out);
    }
}

#[inline(always)]
fn assign_leaves<'a>(
    leaves: &[usize],
    val: ExtractedValue<'a>,
    out: &mut [Option<ExtractedValue<'a>>],
) {
    if leaves.len() == 1 {
        out[leaves[0]] = Some(val);
        return;
    }

    let last = leaves.len() - 1;
    for &idx in &leaves[..last] {
        out[idx] = Some(val.clone());
    }
    out[leaves[last]] = Some(val);
}

#[inline(always)]
fn read_key_and_lookup_flat(
    doc: &[u8],
    start: usize,
    trie: &PathTrie,
    root: &TrieNode,
) -> std::result::Result<(Option<usize>, usize), ParseErr> {
    let Some(idx) = find_qbc_short(doc, start) else {
        return Err(ParseErr::UnterminatedKey);
    };
    let b = doc[idx];
    if b == b'"' {
        Ok((trie.find_flat_slot(root, &doc[start..idx]), idx + 1))
    } else if b == b'\\' {
        let (unescaped, next_pos) = parse_string_escaped(doc, start, idx)?;
        Ok((trie.find_flat_slot(root, unescaped.as_bytes()), next_pos))
    } else {
        Err(ParseErr::ControlCharInKey(b))
    }
}

#[inline(always)]
fn read_key_and_lookup(
    doc: &[u8],
    start: usize,
    trie: &PathTrie,
    node: &TrieNode,
) -> std::result::Result<(Option<usize>, usize), ParseErr> {
    let Some(idx) = find_qbc_short(doc, start) else {
        return Err(ParseErr::UnterminatedKey);
    };
    let b = doc[idx];
    if b == b'"' {
        Ok((trie.find_child(node, &doc[start..idx]), idx + 1))
    } else if b == b'\\' {
        let (unescaped, next_pos) = parse_string_escaped(doc, start, idx)?;
        Ok((trie.find_child(node, unescaped.as_bytes()), next_pos))
    } else {
        Err(ParseErr::ControlCharInKey(b))
    }
}
