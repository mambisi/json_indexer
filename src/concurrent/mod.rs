#![forbid(unsafe_code)]

//! Pure-`std`, zero-`unsafe`, multi-concurrent **LSM-Tree** JSON indexer with
//! **16-way write-striped MemTables**, **linearizable MVCC snapshots**,
//! **epoch-scoped MVCC metadata reclamation**, **automatic L0 compaction**,
//! **schema-leak-free atomic `update_raw`**, **$O(1)$ document routing**,
//! **deadlock-free zero-allocation point gets**, and full Round-3 query,
//! projection, composite-index, and full-text search symmetry with [`crate::Index`].

mod agg;
mod builder;
mod compact;
mod composite;
mod eval;
mod fulltext;
mod group_by;
mod mvcc;
mod order;
mod order_nulls;
mod project;
mod query;
mod segments;
mod snapshot;
mod store;

#[cfg(test)]
mod tests;
#[cfg(test)]
mod tests_round3;

pub use self::builder::ConcurrentIndexBuilder;
pub use self::group_by::{ConcurrentGroupBy, SnapshotGroupBy};
pub use self::mvcc::{
    ACTIVE_SHARDS, DEFAULT_FLUSH_THRESHOLD_BYTES, DEFAULT_FLUSH_THRESHOLD_DOCS,
};
pub use self::query::{ConcurrentQuery, SnapshotQuery};
pub use self::snapshot::Snapshot;
pub use self::store::ConcurrentIndex;
