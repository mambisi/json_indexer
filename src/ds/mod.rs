//! Hand-rolled, zero-`unsafe` data structures built directly on `Vec`.
//!
//! Provides an open-addressed linear-probing hash map ([`FlatMap`]) and hash set ([`FlatSet`])
//! backed by a fast 64-bit mixing hasher ([`MixHasher`]), plus 0-indexed binary heaps
//! ([`MinHeap`] and [`MaxHeap`]) for k-way segment merging and top-K aggregation.

#[allow(dead_code)]
mod hash_map;
#[allow(dead_code)]
mod heap;
#[cfg(test)]
mod tests;

#[allow(unused_imports)]
pub(crate) use hash_map::{Entry, FlatMap, FlatSet, MixHasher, OccupiedEntry, VacantEntry};
#[allow(unused_imports)]
pub(crate) use heap::{MaxHeap, MinHeap};
