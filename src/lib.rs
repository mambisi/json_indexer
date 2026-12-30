#![doc = include_str!("../README.md")]
#![forbid(unsafe_code)]
#![deny(missing_docs)]

mod column;
mod composite;
mod error;
mod glob;
mod id_order;
mod index;
mod inverted;
mod merge;
mod mirror;
mod order;
mod parallel;
mod parse;
mod posting;
mod primary;
mod query;
mod rows;
mod shared;
mod snapshot;
mod store;
mod table;
mod text;
mod value;

use column::Column;
pub use composite::IndexDefinition;
pub use error::{Error, Result};
use index::check_workers;
pub use index::{Change, Index};
pub use inverted::MatchMode;
use order::Order;
use parse::Schema;
use primary::Primary;
pub use query::ScoredHit;
pub use query::{
    Access, Cursor, Direction, Group, GroupBy, Hit, Op, PlanStep, ProjectedRow, ProjectedValue,
    Projection, ProjectionPlan, Query, QueryPlan, SortStrategy, Stats,
};
use rows::{Row, Rows};
pub use shared::{Read, SharedIndex};
pub use store::Store;
pub use value::Value;
use value::{Cell, Span};
