#![forbid(unsafe_code)]

//! Pure-`std`, zero-`unsafe`, LevelDB-style lock-free-read Arena SkipList [`MemTable`].
//!
//! This module implements the mutable in-memory write buffer of an **LSM-Tree**
//! (*Log-Structured Merge-Tree*) JSON index with:
//! - **Paged zero-`unsafe` Arena Allocation**: fixed-size node pages stored in
//!   [`std::sync::OnceLock`] never relocate, allowing unlimited lock-free concurrent
//!   readers via atomic `Acquire`/`Release` traversal.
//! - **Probabilistic SkipList Towers**: deterministic xorshift64 branching-4 towers
//!   (`MAX_HEIGHT = 12`) supporting $O(\log N)$ point/range/keyset seeks and $O(N)$
//!   zero-sort level-0 `JIDX0005` SSTable flushes.
//! - **Lossless Numeric Promotion**: mixed `Int` + `Float` columns preserve exact
//!   `i64` precision above $2^{53}$ without mutating pinned snapshots.
//! - **Explicit 3-State Presence, Composite Indexes & Live Full-Text**: lock-free
//!   paged bitmaps, multi-column composite SkipLists, and live tokenized inverted
//!   indexes flushing cleanly into `JIDX0005`.

mod composite;
mod queries;
mod skiplist;
mod store;
mod table;
#[cfg(test)]
mod tests;

#[allow(unused_imports)]
pub use self::composite::{CompositeIndexSpec, CompositeKey, CompositeKeyVal};
#[cfg(test)]
pub(crate) use self::skiplist::{SkipList, StringKey};
pub use self::store::{FieldKey, MemTableFieldSpec};
pub use self::table::MemTable;
