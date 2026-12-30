//! Zero-copy query engine, shared query types, pushdown aggregations, and `EXPLAIN`.
//!
//! Re-exports the shared query vocabulary (`Op`, `Order`, `QueryValue`, `Cursor`,
//! `AggValue`, `FieldStats`, `GroupKey`, `GroupCount`, `GroupStats`, `QueryPlan`)
//! used symmetrically by both static [`crate::Index`] and concurrent
//! [`crate::ConcurrentIndex`] / [`crate::Snapshot`] queries.

pub(crate) mod agg;
pub(crate) mod combinators;
pub(crate) mod composite;
pub(crate) mod eval;
pub(crate) mod eval_ops;
pub(crate) mod exec;
pub(crate) mod fulltext;
pub(crate) mod order;
pub(crate) mod order_unindexed;
pub(crate) mod project;
pub(crate) mod types;
#[cfg(test)]
mod tests;

pub use self::agg::GroupByQuery;
pub use self::exec::Query;
pub use self::types::{
    AggValue, Cursor, CursorKind, FieldStats, GroupCount, GroupKey, GroupStats, Op, Order,
    OrderPlan, OrderStrategy, OwnedScoredHit, PlanStep, PlanStrategy, ProjectedRow,
    ProjectedValue, ProjectionPlan, ProjectionStrategy, QueryPlan, QueryValue, ScoredHit,
    SegmentPlan,
};
