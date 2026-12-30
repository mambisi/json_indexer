mod aggregate;
mod compound;
mod dictionary;
mod execute;
mod page;
mod plan;
mod predicate;
mod projection;
mod search;
mod window;

use crate::{Error, Index, Result, Value};
use execute::Candidate;
use plan::Clause;
use predicate::Filter;

pub(crate) use aggregate::Accumulator;
pub use aggregate::{Group, GroupBy, Stats};
pub(crate) use dictionary::Dictionary;
pub use execute::{Direction, Hit, Query};
pub use page::Cursor;
pub use plan::{Access, PlanStep, QueryPlan, SortStrategy};
pub use predicate::Op;
pub use projection::{ProjectedRow, ProjectedValue, Projection, ProjectionPlan};
pub use search::ScoredHit;
