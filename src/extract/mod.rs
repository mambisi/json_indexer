//! Selective, zero-allocation dot-path JSON field extractor and fused single-pass streamer.
//!
//! Compiles requested dot-separated field paths (e.g. `"title"`, `"user.address.city"`,
//! `"genres"`) into a [`PathTrie`] and streams raw UTF-8 JSON bytes with **100% strict RFC 8259
//! validation**, zero-copy [`std::borrow::Cow::Borrowed`] strings, explicit 3-state presence
//! (absent vs `null` vs present), multi-valued scalar array extraction, and auto-vectorized /
//! SWAR skipping of unindexed fields.

mod engine;
mod parse;
mod trie;

#[cfg(test)]
mod tests;

#[allow(unused_imports)]
pub use engine::{
    extract_fields, scan_and_extract_range, scan_and_extract_range_str, scan_and_extract_stream,
    scan_and_extract_stream_str, validate_json_object,
};
#[allow(unused_imports)]
pub use trie::{ExtractedValue, PathTrie, ScalarValue, validate_field_path};
