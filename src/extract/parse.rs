//! Low-level RFC 8259 JSON tokenizers, strict iterative skippers, and SWAR byte scanners.
//!
//! All functions in this submodule return a compact `Copy` [`ParseErr`] (zero `Drop` glue or
//! `format!` bloat in hot loops), converted to [`crate::error::Error`] only at the cold public
//! API boundary.

use std::borrow::Cow;

use super::{ExtractedValue, PathTrie, ScalarValue};
use crate::error::Error;

/// Compact `Copy` internal error code so hot-path parser functions return register-sized
/// `Result<T, ParseErr>` with zero `String` drop glue or `format!` code bloat.
#[derive(Debug, Clone, Copy)]
pub(super) enum ParseErr {
    EmptyDoc,
    ExpectedRootObject(u8),
    ExpectedTopLevel(u8),
    TrailingAfterObject(usize, u8),
    UnexpectedEofObject,
    UnexpectedEofAfterColon,
    UnexpectedEofAfterComma,
    ExpectedObjectKey(usize, u8),
    ExpectedColon(usize),
    ExpectedCommaOrCloseBrace(usize, u8),
    UnterminatedKey,
    UnterminatedString,
    UnterminatedEscape,
    ControlCharInKey(u8),
    ControlCharInString(u8),
    InvalidUtf8,
    InvalidEscape(u8),
    TruncatedUnicodeEscape,
    InvalidHexDigit(u8),
    UnpairedHighSurrogate,
    InvalidLowSurrogate(u16),
    UnpairedLowSurrogate,
    InvalidUnicodeScalar,
    InvalidLiteral(usize),
    UnexpectedValueByte(usize, u8),
    UnexpectedSkipByte(usize, u8),
    UnexpectedEofNumber,
    LeadingZeroNumber,
    InvalidNumber(usize),
    MissingFracDigits(usize),
    MissingExpDigits(usize),
    TrailingNumberByte(usize, u8),
    InvalidFloat(usize),
    FloatOverflow(usize),
    UnterminatedCompound,
    UnterminatedArray,
    UnterminatedArrayAfterComma,
    TrailingAfterArray(usize, u8),
    ExpectedObjectInArray(usize, u8),
    ExpectedCommaOrCloseBracket(usize, u8),
    ExpectedObjectInNdjson(usize, u8),
    NestedContainerInArray { slot: usize, is_object: bool },
}

impl ParseErr {
    /// Converts this compact error code into a structured [`crate::error::Error`].
    #[cold]
    #[inline(never)]
    pub(super) fn into_error(self, trie: Option<&PathTrie>) -> Error {
        if let Self::NestedContainerInArray { slot, is_object } = self {
            let field = trie
                .and_then(|t| t.field_name(slot))
                .unwrap_or("<unknown>")
                .to_string();
            return Error::TypeMismatch {
                field,
                doc_id: None,
                expected: "scalar array element".to_string(),
                found: if is_object { "object" } else { "array" }.to_string(),
            };
        }

        let msg = match self {
            Self::EmptyDoc => "empty JSON document".to_string(),
            Self::ExpectedRootObject(b) => {
                format!("expected JSON object '{{', found byte 0x{b:02x}")
            }
            Self::ExpectedTopLevel(b) => {
                format!("expected JSON array '[' or object '{{', found byte 0x{b:02x}")
            }
            Self::TrailingAfterObject(pos, b) => {
                format!("unexpected trailing byte 0x{b:02x} after JSON object at byte {pos}")
            }
            Self::UnexpectedEofObject => "unexpected end of JSON object".to_string(),
            Self::UnexpectedEofAfterColon => "unexpected end of JSON after ':'".to_string(),
            Self::UnexpectedEofAfterComma => "unexpected end of JSON object after ','".to_string(),
            Self::ExpectedObjectKey(pos, b) => {
                format!("expected object key '\"' at byte {pos}, found 0x{b:02x}")
            }
            Self::ExpectedColon(pos) => format!("expected ':' after object key at byte {pos}"),
            Self::ExpectedCommaOrCloseBrace(pos, b) => {
                format!("expected ',' or '}}' in JSON object at byte {pos}, found 0x{b:02x}")
            }
            Self::UnterminatedKey => "unterminated JSON object key".to_string(),
            Self::UnterminatedString => "unterminated JSON string".to_string(),
            Self::UnterminatedEscape => "unterminated escape sequence in JSON string".to_string(),
            Self::ControlCharInKey(b) => {
                format!("unescaped control character 0x{b:02x} in JSON object key")
            }
            Self::ControlCharInString(b) => {
                format!("unescaped control character 0x{b:02x} in JSON string")
            }
            Self::InvalidUtf8 => "invalid UTF-8 in JSON input".to_string(),
            Self::InvalidEscape(b) => format!("invalid escape sequence '\\x{b:02x}' in JSON string"),
            Self::TruncatedUnicodeEscape => {
                "truncated \\uXXXX escape in JSON string".to_string()
            }
            Self::InvalidHexDigit(b) => format!("invalid hex digit 0x{b:02x} in \\uXXXX escape"),
            Self::UnpairedHighSurrogate => {
                "unpaired high UTF-16 surrogate in JSON string".to_string()
            }
            Self::InvalidLowSurrogate(low) => {
                format!("invalid low UTF-16 surrogate 0x{low:04x} in JSON string")
            }
            Self::UnpairedLowSurrogate => {
                "unpaired low UTF-16 surrogate in JSON string".to_string()
            }
            Self::InvalidUnicodeScalar => "invalid Unicode scalar value".to_string(),
            Self::InvalidLiteral(pos) => format!("invalid JSON literal at byte {pos}"),
            Self::UnexpectedValueByte(pos, b) => {
                format!("unexpected byte 0x{b:02x} for JSON value at byte {pos}")
            }
            Self::UnexpectedSkipByte(pos, b) => {
                format!("unexpected byte 0x{b:02x} while skipping JSON value at byte {pos}")
            }
            Self::UnexpectedEofNumber => "unexpected end of JSON number after '-'".to_string(),
            Self::LeadingZeroNumber => "leading zero in JSON number".to_string(),
            Self::InvalidNumber(pos) => format!("invalid JSON number at byte {pos}"),
            Self::MissingFracDigits(pos) => {
                format!("missing fractional digits in JSON number at byte {pos}")
            }
            Self::MissingExpDigits(pos) => {
                format!("missing exponent digits in JSON number at byte {pos}")
            }
            Self::TrailingNumberByte(pos, b) => {
                format!("unexpected trailing byte 0x{b:02x} in JSON number at byte {pos}")
            }
            Self::InvalidFloat(pos) => format!("failed to parse float at byte {pos}"),
            Self::FloatOverflow(pos) => {
                format!("floating-point number overflows finite IEEE-754 f64 at byte {pos}")
            }
            Self::UnterminatedCompound => "unterminated JSON object or array".to_string(),
            Self::UnterminatedArray => "unterminated JSON array".to_string(),
            Self::UnterminatedArrayAfterComma => "unterminated JSON array after ','".to_string(),
            Self::TrailingAfterArray(pos, b) => {
                format!("unexpected trailing byte 0x{b:02x} after JSON array at byte {pos}")
            }
            Self::ExpectedObjectInArray(pos, b) => {
                format!("expected JSON object '{{' in array at byte {pos}, found 0x{b:02x}")
            }
            Self::ExpectedCommaOrCloseBracket(pos, b) => {
                format!("expected ',' or ']' in JSON array at byte {pos}, found 0x{b:02x}")
            }
            Self::ExpectedObjectInNdjson(pos, b) => {
                format!("expected JSON object '{{' in NDJSON stream at byte {pos}, found 0x{b:02x}")
            }
            Self::NestedContainerInArray { .. } => unreachable!(),
        };
        Error::InvalidJson(msg)
    }
}

/// Advances past RFC 8259 JSON whitespace (`' '`, `'\t'`, `'\n'`, `'\r'`).
///
/// Fast-paths minified JSON (`data[pos] > b' '`) with a single unsigned comparison.
#[inline(always)]
pub(super) fn skip_ws(data: &[u8], mut pos: usize) -> usize {
    if pos < data.len() && data[pos] > b' ' {
        return pos;
    }
    while pos < data.len() && matches!(data[pos], b' ' | b'\t' | b'\n' | b'\r') {
        pos += 1;
    }
    pos
}

/// Returns `true` if `pos` is at end-of-input or a valid JSON value delimiter (`','`, `'}'`,
/// `']'`, or whitespace), catching malformed trailing tokens like `123abc` or `true1`.
#[inline(always)]
pub(super) fn is_value_terminator(data: &[u8], pos: usize) -> bool {
    pos >= data.len()
        || matches!(
            data[pos],
            b',' | b'}' | b']' | b' ' | b'\t' | b'\n' | b'\r'
        )
}

/// Parses a scalar JSON value (`string`, `number`, `true`, `false`, or `null`) at `pos`.
#[inline(always)]
pub(super) fn parse_scalar<'a>(
    doc: &'a [u8],
    doc_str: Option<&'a str>,
    pos: usize,
) -> Result<(ExtractedValue<'a>, usize), ParseErr> {
    match doc[pos] {
        b'"' => {
            let (s, next) = parse_string(doc, doc_str, pos + 1)?;
            Ok((ExtractedValue::Str(s), next))
        }
        b'-' | b'0'..=b'9' => parse_number(doc, pos),
        b't' => {
            if doc[pos..].starts_with(b"true") && is_value_terminator(doc, pos + 4) {
                Ok((ExtractedValue::Bool(true), pos + 4))
            } else {
                Err(ParseErr::InvalidLiteral(pos))
            }
        }
        b'f' => {
            if doc[pos..].starts_with(b"false") && is_value_terminator(doc, pos + 5) {
                Ok((ExtractedValue::Bool(false), pos + 5))
            } else {
                Err(ParseErr::InvalidLiteral(pos))
            }
        }
        b'n' => {
            if doc[pos..].starts_with(b"null") && is_value_terminator(doc, pos + 4) {
                Ok((ExtractedValue::Null, pos + 4))
            } else {
                Err(ParseErr::InvalidLiteral(pos))
            }
        }
        other => Err(ParseErr::UnexpectedValueByte(pos, other)),
    }
}

/// Strictly parses a JSON array of scalar elements starting at its opening `[` (`open_bracket`).
///
/// - Empty arrays `[]` return `Ok((Vec::new(), end))` with zero allocation.
/// - `null` elements inside the array are skipped while remaining strictly validated.
/// - Nested objects (`{...}`) or nested arrays (`[...]`) inside an indexed array field are first
///   validated for RFC 8259 syntax (so malformed JSON yields `InvalidJson`) and then rejected with
///   [`ParseErr::NestedContainerInArray`] (`Error::TypeMismatch`).
pub(super) fn parse_scalar_array<'a>(
    doc: &'a [u8],
    doc_str: Option<&'a str>,
    open_bracket: usize,
    slot: usize,
) -> Result<(Vec<ScalarValue<'a>>, usize), ParseErr> {
    let len = doc.len();
    let mut pos = skip_ws(doc, open_bracket + 1);
    if pos >= len {
        return Err(ParseErr::UnterminatedCompound);
    }
    if doc[pos] == b']' {
        return Ok((Vec::new(), pos + 1));
    }

    let mut elems = Vec::new();
    loop {
        let first = doc[pos];
        if first == b'{' || first == b'[' {
            // Strictly validate nested syntax first so malformed JSON surfaces as InvalidJson.
            let _ = skip_compound_strict(doc, pos)?;
            return Err(ParseErr::NestedContainerInArray {
                slot,
                is_object: first == b'{',
            });
        }

        let (val, after_val) = parse_scalar(doc, doc_str, pos)?;
        pos = after_val;
        match val {
            ExtractedValue::Int(i) => elems.push(ScalarValue::Int(i)),
            ExtractedValue::Float(f) => elems.push(ScalarValue::Float(f)),
            ExtractedValue::Str(s) => elems.push(ScalarValue::Str(s)),
            ExtractedValue::Bool(b) => elems.push(ScalarValue::Bool(b)),
            ExtractedValue::Null => {}
            ExtractedValue::Array(_) => unreachable!(),
        }

        pos = skip_ws(doc, pos);
        if pos >= len {
            return Err(ParseErr::UnterminatedCompound);
        }
        match doc[pos] {
            b',' => {
                pos = skip_ws(doc, pos + 1);
                if pos >= len {
                    return Err(ParseErr::UnterminatedCompound);
                }
            }
            b']' => return Ok((elems, pos + 1)),
            other => return Err(ParseErr::ExpectedCommaOrCloseBracket(pos, other)),
        }
    }
}

/// Parses a JSON string starting right after its opening `"`.
///
/// Returns [`Cow::Borrowed`] directly into `doc` when no `\` escape is encountered, rejecting
/// unescaped control characters (`< 0x20`) per RFC 8259. When `doc_str` is `Some` (input already
/// validated as UTF-8), slices directly via `str::get` in O(1) without re-running UTF-8 validation.
#[inline(always)]
pub(super) fn parse_string<'a>(
    doc: &'a [u8],
    doc_str: Option<&'a str>,
    start: usize,
) -> Result<(Cow<'a, str>, usize), ParseErr> {
    let Some(idx) = find_qbc_short(doc, start) else {
        return Err(ParseErr::UnterminatedString);
    };
    let b = doc[idx];
    if b == b'"' {
        let s = match doc_str {
            Some(full) => full.get(start..idx).ok_or(ParseErr::InvalidUtf8)?,
            None => std::str::from_utf8(&doc[start..idx]).map_err(|_| ParseErr::InvalidUtf8)?,
        };
        Ok((Cow::Borrowed(s), idx + 1))
    } else if b == b'\\' {
        let (owned, next) = parse_string_escaped(doc, start, idx)?;
        Ok((Cow::Owned(owned), next))
    } else {
        Err(ParseErr::ControlCharInString(b))
    }
}

/// Decodes a JSON string containing at least one `\` escape (located at `first_esc`).
///
/// Supports all RFC 8259 escape sequences: `\"`, `\\`, `\/`, `\b`, `\f`, `\n`, `\r`, `\t`, and
/// `\uXXXX`, including **UTF-16 surrogate pairs** (`0xD800..=0xDBFF` followed by `\u` +
/// `0xDC00..=0xDFFF`, reconstructed via `0x10000 + (((high - 0xD800) << 10) | (low - 0xDC00))`).
#[cold]
pub(super) fn parse_string_escaped(
    doc: &[u8],
    start: usize,
    first_esc: usize,
) -> Result<(String, usize), ParseErr> {
    let prefix = std::str::from_utf8(&doc[start..first_esc]).map_err(|_| ParseErr::InvalidUtf8)?;
    let mut out = String::with_capacity((first_esc - start) + 16);
    out.push_str(prefix);

    let mut pos = first_esc;
    loop {
        pos += 1;
        if pos >= doc.len() {
            return Err(ParseErr::UnterminatedEscape);
        }
        match doc[pos] {
            b'"' => { out.push('"'); pos += 1; }
            b'\\' => { out.push('\\'); pos += 1; }
            b'/' => { out.push('/'); pos += 1; }
            b'b' => { out.push('\x08'); pos += 1; }
            b'f' => { out.push('\x0C'); pos += 1; }
            b'n' => { out.push('\n'); pos += 1; }
            b'r' => { out.push('\r'); pos += 1; }
            b't' => { out.push('\t'); pos += 1; }
            b'u' => {
                pos += 1;
                let code_unit = parse_hex4(&doc[pos..])?;
                pos += 4;
                if (0xD800..=0xDBFF).contains(&code_unit) {
                    if pos + 6 > doc.len() || doc[pos] != b'\\' || doc[pos + 1] != b'u' {
                        return Err(ParseErr::UnpairedHighSurrogate);
                    }
                    let low = parse_hex4(&doc[pos + 2..])?;
                    if !(0xDC00..=0xDFFF).contains(&low) {
                        return Err(ParseErr::InvalidLowSurrogate(low));
                    }
                    pos += 6;
                    let cp =
                        0x10000 + (((code_unit as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                    let ch = char::from_u32(cp).ok_or(ParseErr::InvalidUnicodeScalar)?;
                    out.push(ch);
                } else if (0xDC00..=0xDFFF).contains(&code_unit) {
                    return Err(ParseErr::UnpairedLowSurrogate);
                } else {
                    let ch =
                        char::from_u32(code_unit as u32).ok_or(ParseErr::InvalidUnicodeScalar)?;
                    out.push(ch);
                }
            }
            other => return Err(ParseErr::InvalidEscape(other)),
        }

        let Some(next) = find_qbc_short(doc, pos) else {
            return Err(ParseErr::UnterminatedString);
        };
        if next > pos {
            let chunk =
                std::str::from_utf8(&doc[pos..next]).map_err(|_| ParseErr::InvalidUtf8)?;
            out.push_str(chunk);
        }
        let b = doc[next];
        if b == b'"' {
            return Ok((out, next + 1));
        } else if b == b'\\' {
            pos = next;
        } else {
            return Err(ParseErr::ControlCharInString(b));
        }
    }
}

/// Strictly validates a single RFC 8259 escape sequence starting right after `\` (at `pos`),
/// returning the byte offset immediately after the escape (including paired UTF-16 surrogates).
#[cold]
fn validate_escape(doc: &[u8], pos: usize) -> Result<usize, ParseErr> {
    if pos >= doc.len() {
        return Err(ParseErr::UnterminatedEscape);
    }
    match doc[pos] {
        b'"' | b'\\' | b'/' | b'b' | b'f' | b'n' | b'r' | b't' => Ok(pos + 1),
        b'u' => {
            let mut p = pos + 1;
            let code_unit = parse_hex4(&doc[p..])?;
            p += 4;
            if (0xD800..=0xDBFF).contains(&code_unit) {
                if p + 6 > doc.len() || doc[p] != b'\\' || doc[p + 1] != b'u' {
                    return Err(ParseErr::UnpairedHighSurrogate);
                }
                let low = parse_hex4(&doc[p + 2..])?;
                if !(0xDC00..=0xDFFF).contains(&low) {
                    return Err(ParseErr::InvalidLowSurrogate(low));
                }
                p += 6;
            } else if (0xDC00..=0xDFFF).contains(&code_unit) {
                return Err(ParseErr::UnpairedLowSurrogate);
            }
            Ok(p)
        }
        other => Err(ParseErr::InvalidEscape(other)),
    }
}

/// Parses 4 ASCII hexadecimal digits into a 16-bit code unit.
#[inline]
fn parse_hex4(bytes: &[u8]) -> Result<u16, ParseErr> {
    if bytes.len() < 4 {
        return Err(ParseErr::TruncatedUnicodeEscape);
    }
    let mut val = 0u16;
    for &b in &bytes[..4] {
        let digit = match b {
            b'0'..=b'9' => (b - b'0') as u16,
            b'a'..=b'f' => (b - b'a' + 10) as u16,
            b'A'..=b'F' => (b - b'A' + 10) as u16,
            _ => return Err(ParseErr::InvalidHexDigit(b)),
        };
        val = (val << 4) | digit;
    }
    Ok(val)
}

/// Hand-rolled RFC 8259 JSON number parser.
///
/// Accumulates integer magnitudes into an unsigned `u64` in an unchecked fast loop for the first
/// 18 digits (`10^18 - 1 < i64::MAX`), returning immediately when terminated by a JSON delimiter.
/// Falls back to `str::parse::<f64>()` on `.`, `e`/`E`, or `i64` overflow.
#[inline(always)]
fn parse_number<'a>(doc: &'a [u8], start: usize) -> Result<(ExtractedValue<'a>, usize), ParseErr> {
    let len = doc.len();
    let mut pos = start;
    let neg = doc[pos] == b'-';
    if neg {
        pos += 1;
        if pos >= len {
            return Err(ParseErr::UnexpectedEofNumber);
        }
    }

    let mut acc: u64 = 0;
    let mut overflow = false;

    if doc[pos] == b'0' {
        pos += 1;
        if is_value_terminator(doc, pos) {
            return Ok((ExtractedValue::Int(0), pos));
        }
        if pos < len && doc[pos].is_ascii_digit() {
            return Err(ParseErr::LeadingZeroNumber);
        }
    } else if doc[pos].is_ascii_digit() {
        let fast_end = len.min(pos + 18);
        while pos < fast_end {
            let d = doc[pos].wrapping_sub(b'0');
            if d > 9 {
                if is_value_terminator(doc, pos) {
                    let v = if neg {
                        0u64.wrapping_sub(acc) as i64
                    } else {
                        acc as i64
                    };
                    return Ok((ExtractedValue::Int(v), pos));
                }
                break;
            }
            acc = acc * 10 + d as u64;
            pos += 1;
        }
        while pos < len {
            let d = doc[pos].wrapping_sub(b'0');
            if d > 9 {
                break;
            }
            if !overflow {
                match acc.checked_mul(10).and_then(|v| v.checked_add(d as u64)) {
                    Some(v) => acc = v,
                    None => overflow = true,
                }
            }
            pos += 1;
        }
    } else {
        return Err(ParseErr::InvalidNumber(start));
    }

    let mut is_float = false;
    if pos < len && doc[pos] == b'.' {
        is_float = true;
        pos += 1;
        let frac_start = pos;
        while pos < len && doc[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == frac_start {
            return Err(ParseErr::MissingFracDigits(start));
        }
    }

    if pos < len && (doc[pos] == b'e' || doc[pos] == b'E') {
        is_float = true;
        pos += 1;
        if pos < len && (doc[pos] == b'+' || doc[pos] == b'-') {
            pos += 1;
        }
        let exp_start = pos;
        while pos < len && doc[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == exp_start {
            return Err(ParseErr::MissingExpDigits(start));
        }
    }

    if !is_value_terminator(doc, pos) {
        return Err(ParseErr::TrailingNumberByte(pos, doc[pos]));
    }

    if !is_float && !overflow {
        if !neg && acc <= i64::MAX as u64 {
            return Ok((ExtractedValue::Int(acc as i64), pos));
        }
        if neg && acc <= (i64::MAX as u64) + 1 {
            return Ok((ExtractedValue::Int(0u64.wrapping_sub(acc) as i64), pos));
        }
    }

    let s = std::str::from_utf8(&doc[start..pos]).map_err(|_| ParseErr::InvalidUtf8)?;
    let f: f64 = s.parse().map_err(|_| ParseErr::InvalidFloat(start))?;
    if !f.is_finite() {
        return Err(ParseErr::FloatOverflow(start));
    }
    Ok((ExtractedValue::Float(f), pos))
}

/// Strictly validates and skips any single RFC 8259 JSON value starting at `pos` without heap
/// allocation (for container nesting depths up to 64).
#[inline(always)]
pub(super) fn skip_value(doc: &[u8], pos: usize) -> Result<usize, ParseErr> {
    match doc[pos] {
        b'"' => skip_string(doc, pos + 1),
        b'{' | b'[' => skip_compound_strict(doc, pos),
        b'-' | b'0'..=b'9' => skip_number(doc, pos),
        b't' => {
            if doc[pos..].starts_with(b"true") && is_value_terminator(doc, pos + 4) {
                Ok(pos + 4)
            } else {
                Err(ParseErr::InvalidLiteral(pos))
            }
        }
        b'f' => {
            if doc[pos..].starts_with(b"false") && is_value_terminator(doc, pos + 5) {
                Ok(pos + 5)
            } else {
                Err(ParseErr::InvalidLiteral(pos))
            }
        }
        b'n' => {
            if doc[pos..].starts_with(b"null") && is_value_terminator(doc, pos + 4) {
                Ok(pos + 4)
            } else {
                Err(ParseErr::InvalidLiteral(pos))
            }
        }
        other => Err(ParseErr::UnexpectedSkipByte(pos, other)),
    }
}

/// Strictly validates and skips a JSON string starting right after its opening `"`.
#[inline(always)]
fn skip_string(doc: &[u8], mut pos: usize) -> Result<usize, ParseErr> {
    loop {
        let Some(idx) = find_qbc_long(doc, pos) else {
            return Err(ParseErr::UnterminatedString);
        };
        let b = doc[idx];
        if b == b'"' {
            return Ok(idx + 1);
        }
        if b == b'\\' {
            pos = validate_escape(doc, idx + 1)?;
        } else {
            return Err(ParseErr::ControlCharInString(b));
        }
    }
}

/// Strictly validates and skips a JSON number token against the RFC 8259 number grammar,
/// also rejecting numbers that overflow finite IEEE-754 `f64` (such as `1e309`).
#[inline]
fn skip_number(doc: &[u8], start: usize) -> Result<usize, ParseErr> {
    let len = doc.len();
    let mut pos = start;
    if doc[pos] == b'-' {
        pos += 1;
        if pos >= len {
            return Err(ParseErr::UnexpectedEofNumber);
        }
    }
    let int_start = pos;
    if doc[pos] == b'0' {
        pos += 1;
        if pos < len && doc[pos].is_ascii_digit() {
            return Err(ParseErr::LeadingZeroNumber);
        }
    } else if doc[pos].is_ascii_digit() {
        pos += 1;
        while pos < len && doc[pos].is_ascii_digit() {
            pos += 1;
        }
    } else {
        return Err(ParseErr::InvalidNumber(start));
    }
    let int_digits = pos - int_start;

    if pos < len && doc[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        while pos < len && doc[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == frac_start {
            return Err(ParseErr::MissingFracDigits(start));
        }
    }

    let mut has_exp = false;
    if pos < len && (doc[pos] == b'e' || doc[pos] == b'E') {
        has_exp = true;
        pos += 1;
        if pos < len && (doc[pos] == b'+' || doc[pos] == b'-') {
            pos += 1;
        }
        let exp_start = pos;
        while pos < len && doc[pos].is_ascii_digit() {
            pos += 1;
        }
        if pos == exp_start {
            return Err(ParseErr::MissingExpDigits(start));
        }
    }

    if !is_value_terminator(doc, pos) {
        return Err(ParseErr::TrailingNumberByte(pos, doc[pos]));
    }

    // Any finite number without an exponent and <= 308 integer digits is strictly < 10^308 < f64::MAX.
    if has_exp || int_digits > 308 {
        let s = std::str::from_utf8(&doc[start..pos]).map_err(|_| ParseErr::InvalidUtf8)?;
        let f: f64 = s.parse().map_err(|_| ParseErr::InvalidFloat(start))?;
        if !f.is_finite() {
            return Err(ParseErr::FloatOverflow(start));
        }
    }

    Ok(pos)
}

/// Iteratively skips and **strictly validates** a JSON object (`{ ... }`) or array (`[ ... ]`)
/// starting at its opening delimiter `open_pos`.
///
/// Uses a 64-bit register bit-stack (`stack_bits`: `0` = `{`, `1` = `[`) for the first 64 nesting
/// levels so typical JSON requires zero heap allocation and arbitrary nesting depth cannot
/// overflow the call stack.
pub(super) fn skip_compound_strict(doc: &[u8], open_pos: usize) -> Result<usize, ParseErr> {
    let mut depth: usize = 1;
    let mut stack_bits: u64 = u64::from(doc[open_pos] == b'[');
    let mut overflow: Vec<u8> = Vec::new();
    let mut pos = skip_ws(doc, open_pos + 1);
    let mut expect_first = true;

    loop {
        if pos >= doc.len() {
            return Err(ParseErr::UnterminatedCompound);
        }

        let top_is_arr = if depth <= 64 {
            ((stack_bits >> (depth - 1)) & 1) != 0
        } else {
            overflow.last() == Some(&b'[')
        };

        let closed_empty = if top_is_arr {
            expect_first && doc[pos] == b']'
        } else {
            expect_first && doc[pos] == b'}'
        };

        if closed_empty {
            pos += 1;
            depth -= 1;
            if depth >= 64 {
                overflow.pop();
            }
        } else {
            if !top_is_arr {
                if doc[pos] != b'"' {
                    return Err(ParseErr::ExpectedObjectKey(pos, doc[pos]));
                }
                pos = skip_string(doc, pos + 1)?;
                pos = skip_ws(doc, pos);
                if pos >= doc.len() || doc[pos] != b':' {
                    return Err(ParseErr::ExpectedColon(pos));
                }
                pos = skip_ws(doc, pos + 1);
                if pos >= doc.len() {
                    return Err(ParseErr::UnexpectedEofAfterColon);
                }
            }

            match doc[pos] {
                b'{' => {
                    if depth < 64 {
                        stack_bits &= !(1u64 << depth);
                    } else {
                        overflow.push(b'{');
                    }
                    depth += 1;
                    pos = skip_ws(doc, pos + 1);
                    expect_first = true;
                    continue;
                }
                b'[' => {
                    if depth < 64 {
                        stack_bits |= 1u64 << depth;
                    } else {
                        overflow.push(b'[');
                    }
                    depth += 1;
                    pos = skip_ws(doc, pos + 1);
                    expect_first = true;
                    continue;
                }
                b'"' => pos = skip_string(doc, pos + 1)?,
                b'-' | b'0'..=b'9' => pos = skip_number(doc, pos)?,
                b't' => {
                    if doc[pos..].starts_with(b"true") && is_value_terminator(doc, pos + 4) {
                        pos += 4;
                    } else {
                        return Err(ParseErr::InvalidLiteral(pos));
                    }
                }
                b'f' => {
                    if doc[pos..].starts_with(b"false") && is_value_terminator(doc, pos + 5) {
                        pos += 5;
                    } else {
                        return Err(ParseErr::InvalidLiteral(pos));
                    }
                }
                b'n' => {
                    if doc[pos..].starts_with(b"null") && is_value_terminator(doc, pos + 4) {
                        pos += 4;
                    } else {
                        return Err(ParseErr::InvalidLiteral(pos));
                    }
                }
                other => return Err(ParseErr::UnexpectedSkipByte(pos, other)),
            }
        }

        loop {
            if depth == 0 {
                return Ok(pos);
            }
            pos = skip_ws(doc, pos);
            if pos >= doc.len() {
                return Err(ParseErr::UnterminatedCompound);
            }
            let cur_is_arr = if depth <= 64 {
                ((stack_bits >> (depth - 1)) & 1) != 0
            } else {
                overflow.last() == Some(&b'[')
            };
            match doc[pos] {
                b',' => {
                    pos = skip_ws(doc, pos + 1);
                    if pos >= doc.len() {
                        return Err(ParseErr::UnterminatedCompound);
                    }
                    expect_first = false;
                    break;
                }
                b'}' if !cur_is_arr => {
                    pos += 1;
                    depth -= 1;
                    if depth >= 64 {
                        overflow.pop();
                    }
                }
                b']' if cur_is_arr => {
                    pos += 1;
                    depth -= 1;
                    if depth >= 64 {
                        overflow.pop();
                    }
                }
                other => {
                    return Err(if cur_is_arr {
                        ParseErr::ExpectedCommaOrCloseBracket(pos, other)
                    } else {
                        ParseErr::ExpectedCommaOrCloseBrace(pos, other)
                    });
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// 100% safe auto-vectorized & 64-bit SWAR (SIMD Within A Register) scanners
// ---------------------------------------------------------------------------

const LO: u64 = 0x0101_0101_0101_0101;
const HI: u64 = 0x8080_8080_8080_8080;

/// SWAR zero-byte detector: sets bit 7 (`0x80`) in each byte lane of `x` that equals `0x00`.
#[inline(always)]
const fn has_zero_byte(x: u64) -> u64 {
    x.wrapping_sub(LO) & !x & HI
}

/// SWAR control-byte detector: sets bit 7 (`0x80`) in the lowest byte lane of `x` that is
/// strictly less than `0x20` (RFC 8259 unescaped control characters).
#[inline(always)]
const fn has_byte_lt_0x20(x: u64) -> u64 {
    x.wrapping_sub(0x20 * LO) & !x & HI
}

/// ARM64 NEON 16-byte SIMD scanner locating the first `"`, `\`, or control byte (`< 0x20`) in a
/// fixed 16-byte chunk using the `vshrn_n_u16::<4>` nibble-mask compaction trick.
#[cfg(all(target_arch = "aarch64", target_endian = "little"))]
#[allow(unsafe_code)]
#[inline(always)]
fn find_quote_bs_ctrl_neon(chunk: &[u8; 16]) -> Option<usize> {
    use std::arch::aarch64::*;
    // SAFETY: `chunk` is `&[u8; 16]`, guaranteeing 16 readable initialized bytes at
    // `chunk.as_ptr()`, and `cfg(all(target_arch = "aarch64", target_endian = "little"))`
    // guarantees ARMv8-A little-endian NEON intrinsics are unconditionally available.
    let mask: u64 = unsafe {
        let v = vld1q_u8(chunk.as_ptr());
        let m = vorrq_u8(
            vorrq_u8(
                vceqq_u8(v, vdupq_n_u8(b'"')),
                vceqq_u8(v, vdupq_n_u8(b'\\')),
            ),
            vcltq_u8(v, vdupq_n_u8(0x20)),
        );
        // Narrow each 16-bit pair right by 4 bits so every byte mask (0x00/0xFF) becomes a 4-bit
        // nibble (0x0/0xF) inside one u64; `trailing_zeros() >> 2` is the exact byte index 0..16.
        let narrow = vshrn_n_u16::<4>(vreinterpretq_u16_u8(m));
        vget_lane_u64::<0>(vreinterpret_u64_u8(narrow))
    };
    if mask != 0 {
        Some((mask.trailing_zeros() >> 2) as usize)
    } else {
        None
    }
}

/// Finds the next `"`, `\`, or unescaped control byte (`< 0x20`) at or after `pos`, optimized for
/// long unindexed strings via 16-byte NEON SIMD on little-endian `aarch64` (falling back to safe
/// auto-vectorized 16-byte + 64-bit SWAR scanning on all other targets).
#[inline(always)]
pub(super) fn find_qbc_long(data: &[u8], pos: usize) -> Option<usize> {
    const Q_MASK: u64 = (b'"' as u64) * LO;
    const BS_MASK: u64 = (b'\\' as u64) * LO;

    let slice = &data[pos..];
    let mut offset = 0usize;

    let (chunks16, rem16) = slice.as_chunks::<16>();
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    for c in chunks16 {
        if let Some(i) = find_quote_bs_ctrl_neon(c) {
            return Some(pos + offset + i);
        }
        offset += 16;
    }

    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    for c in chunks16 {
        let mut any = 0u8;
        for &b in c {
            any |= u8::from((b == b'"') | (b == b'\\') | (b < 0x20));
        }
        if any != 0 {
            let w0 = u64::from_le_bytes([c[0], c[1], c[2], c[3], c[4], c[5], c[6], c[7]]);
            let h0 =
                has_zero_byte(w0 ^ Q_MASK) | has_zero_byte(w0 ^ BS_MASK) | has_byte_lt_0x20(w0);
            if h0 != 0 {
                return Some(pos + offset + (h0.trailing_zeros() >> 3) as usize);
            }
            let w1 = u64::from_le_bytes([c[8], c[9], c[10], c[11], c[12], c[13], c[14], c[15]]);
            let h1 =
                has_zero_byte(w1 ^ Q_MASK) | has_zero_byte(w1 ^ BS_MASK) | has_byte_lt_0x20(w1);
            return Some(pos + offset + 8 + (h1.trailing_zeros() >> 3) as usize);
        }
        offset += 16;
    }

    let (chunks8, rem) = rem16.as_chunks::<8>();
    for &c in chunks8 {
        let w = u64::from_le_bytes(c);
        let hit = has_zero_byte(w ^ Q_MASK) | has_zero_byte(w ^ BS_MASK) | has_byte_lt_0x20(w);
        if hit != 0 {
            return Some(pos + offset + (hit.trailing_zeros() >> 3) as usize);
        }
        offset += 8;
    }

    for (i, &b) in rem.iter().enumerate() {
        if b == b'"' || b == b'\\' || b < 0x20 {
            return Some(pos + offset + i);
        }
    }
    None
}

/// Finds the next `"`, `\`, or unescaped control byte (`< 0x20`) at or after `pos`, optimized for
/// short strings and JSON object keys via 16-byte NEON SIMD on little-endian `aarch64` and 8-byte
/// SWAR chunks elsewhere.
#[inline(always)]
pub(super) fn find_qbc_short(data: &[u8], pos: usize) -> Option<usize> {
    #[cfg(all(target_arch = "aarch64", target_endian = "little"))]
    {
        find_qbc_long(data, pos)
    }

    #[cfg(not(all(target_arch = "aarch64", target_endian = "little")))]
    {
        const Q_MASK: u64 = (b'"' as u64) * LO;
        const BS_MASK: u64 = (b'\\' as u64) * LO;

        let slice = &data[pos..];
        let mut offset = 0usize;

        let (chunks8, rem) = slice.as_chunks::<8>();
        for &c in chunks8 {
            let w = u64::from_le_bytes(c);
            let hit =
                has_zero_byte(w ^ Q_MASK) | has_zero_byte(w ^ BS_MASK) | has_byte_lt_0x20(w);
            if hit != 0 {
                return Some(pos + offset + (hit.trailing_zeros() >> 3) as usize);
            }
            offset += 8;
        }

        for (i, &b) in rem.iter().enumerate() {
            if b == b'"' || b == b'\\' || b < 0x20 {
                return Some(pos + offset + i);
            }
        }
        None
    }
}
