//! Single-pass parallel SWAR structural JSON document scanner (`#![forbid(unsafe_code)]`).
//!
//! Locates parallel chunk boundaries (and exact `(start, end)` byte spans in
//! tests) of top-level JSON objects in JSON arrays or NDJSON using 100% safe
//! 64-bit **SWAR (SIMD Within A Register)** bit-parallel scanning and dynamic
//! `AtomicUsize` work-stealing.

#[cfg(test)]
mod spans;
mod swar;
#[cfg(test)]
mod tests;

pub(crate) use swar::find_parallel_chunk_starts;
