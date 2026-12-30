//! Unicode-aware, ASCII-fast lowercase alphanumeric tokenizer with 0-based token positions.

use crate::ds::FlatSet;

/// Tokenizes `text` into lowercase alphanumeric terms, invoking `on_token(term, position)` with
/// each token's 0-based ordinal position in `text`.
///
/// Uses a zero-allocation 64-byte stack buffer for standard ASCII tokens (`<= 64` bytes) and
/// falls back seamlessly to Unicode `char::is_alphanumeric` + `char::to_lowercase` whenever a
/// token contains non-ASCII UTF-8 bytes or exceeds 64 bytes.
pub fn tokenize(text: &str, mut on_token: impl FnMut(&str, u32)) {
    let bytes = text.as_bytes();
    let len = bytes.len();
    let mut i = 0usize;
    let mut pos = 0u32;
    let mut ascii_buf = [0u8; 64];
    let mut overflow = String::new();

    while i < len {
        let b = bytes[i];
        if b < 0x80 {
            if !b.is_ascii_alphanumeric() {
                i += 1;
                continue;
            }
            let start = i;
            let mut n = 0usize;
            let mut hit_non_ascii = false;
            while i < len {
                let c = bytes[i];
                if c >= 0x80 {
                    hit_non_ascii = true;
                    break;
                }
                if !c.is_ascii_alphanumeric() {
                    break;
                }
                if n < ascii_buf.len() {
                    ascii_buf[n] = c.to_ascii_lowercase();
                }
                n += 1;
                i += 1;
            }

            if !hit_non_ascii && n <= ascii_buf.len() {
                // Every byte written into `ascii_buf[..n]` is ASCII alphanumeric (< 0x80).
                if let Ok(tok) = std::str::from_utf8(&ascii_buf[..n]) {
                    on_token(tok, pos);
                    pos = pos.saturating_add(1);
                }
                continue;
            }

            // Re-scan this token from `start` with full Unicode handling.
            i = start;
            pos = emit_unicode_run(text, &mut i, pos, &mut overflow, &mut on_token);
        } else {
            pos = emit_unicode_run(text, &mut i, pos, &mut overflow, &mut on_token);
        }
    }
}

/// Scans forward from `*idx` across one contiguous Unicode alphanumeric token (or skips a
/// non-alphanumeric Unicode character), emitting lowercased tokens and updating `*idx` and `pos`.
fn emit_unicode_run(
    text: &str,
    idx: &mut usize,
    mut pos: u32,
    buf: &mut String,
    on_token: &mut impl FnMut(&str, u32),
) -> u32 {
    buf.clear();
    let slice = &text[*idx..];
    let mut consumed = 0usize;
    let mut started = false;

    for ch in slice.chars() {
        let ch_len = ch.len_utf8();
        if ch.is_alphanumeric() {
            started = true;
            for lc in ch.to_lowercase() {
                buf.push(lc);
            }
            consumed += ch_len;
        } else if !started {
            // Skip leading non-alphanumeric Unicode punctuation/whitespace.
            consumed += ch_len;
            break;
        } else {
            break;
        }
    }

    *idx += consumed.max(1);
    if !buf.is_empty() {
        on_token(buf.as_str(), pos);
        pos = pos.saturating_add(1);
    }
    pos
}

/// Tokenizes `text` into an ordered `Vec<String>` of lowercase terms (preserving duplicates and
/// adjacency for phrase matching).
pub fn tokenize_vec(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    tokenize(text, |tok, _| out.push(tok.to_string()));
    out
}

/// Tokenizes `text` into deduplicated lowercase terms (preserving first-seen order).
pub fn tokenize_unique(text: &str) -> Vec<String> {
    let mut seen: FlatSet<String> = FlatSet::new();
    let mut out = Vec::new();
    tokenize(text, |tok, _| {
        if !seen.contains(tok) {
            let owned = tok.to_string();
            seen.insert(owned.clone());
            out.push(owned);
        }
    });
    out
}
