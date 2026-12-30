//! A projection has one slot per requested path. Paths outside the schema
//! share one compiled selector and one parse of each surviving document.
use super::{Candidate, Error, Query, QueryPlan, Result};
use crate::{Cell, Schema};
use std::borrow::Cow;

/// One selected value. Container slices are complete JSON values. Text is
/// decoded and borrows the document or column whenever possible.
#[derive(Clone, Debug, PartialEq)]
pub enum ProjectedValue<'a> {
    /// The path is absent, independently of explicit null.
    Missing,
    /// Explicit JSON null.
    Null,
    /// A JSON boolean.
    Bool(bool),
    /// An exact signed integer.
    Int(i64),
    /// An exact unsigned integer.
    UInt(u64),
    /// A finite number containing a fraction or exponent.
    Float(f64),
    /// Decoded string contents without quotes.
    Text(Cow<'a, str>),
    /// A complete array including brackets and any nested values.
    Array(&'a str),
    /// A complete object including braces.
    Object(&'a str),
}

impl<'a> ProjectedValue<'a> {
    fn read(cell: &Cell, raw: &'a str, decoded: Option<Cow<'a, str>>) -> Self {
        match cell {
            Cell::Missing => Self::Missing,
            Cell::Null => Self::Null,
            Cell::Bool(v) => Self::Bool(*v),
            Cell::Int(v) => Self::Int(*v),
            Cell::UInt(v) => Self::UInt(*v),
            Cell::Float(v) => Self::Float(*v),
            Cell::Text(span, _) => Self::Text(Cow::Borrowed(span.get(raw))),
            Cell::Decoded(_) => Self::Text(decoded.expect("decoded text supplied")),
            Cell::Array(span) => Self::Array(span.get(raw)),
            Cell::Pending(a) => Self::Array(a.raw.get(raw)),
            Cell::Object(span) => Self::Object(span.get(raw)),
        }
    }
}

/// Selected fields in the caller's column order.
#[derive(Clone, Debug, PartialEq)]
pub struct ProjectedRow<'a> {
    /// Primary key of the matching document.
    pub id: &'a str,
    /// Values in the order passed to select.
    pub values: Vec<ProjectedValue<'a>>,
}

/// How a projection obtains its field values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProjectionPlan {
    /// Plan for finding the matching page.
    pub query: QueryPlan,
    /// Requested paths, in order.
    pub fields: Vec<String>,
    /// True if no JSON parser is required.
    pub covering: bool,
    /// Paths read by the selective parser, empty for a covering query.
    pub extracted: Vec<String>,
}

enum Slot {
    Column(usize),
    Extract(usize),
}

/// A lazy projection applied after filtering, ordering and pagination.
pub struct Projection<'a, 'q> {
    query: Query<'a, 'q>,
    fields: Vec<String>,
    slots: Vec<Slot>,
    selector: Option<Schema>,
}

impl<'a, 'q> Query<'a, 'q> {
    /// Select configured or unindexed paths. Invalid or repeated paths fail
    /// before any result is emitted. An empty selection returns IDs only.
    pub fn select(
        self,
        fields: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Projection<'a, 'q>> {
        let schema = &self.scope.at(0).schema;
        let mut names = Vec::new();
        let mut slots = Vec::new();
        let mut extract = Vec::new();
        for path in fields {
            let path = path.as_ref();
            if names.iter().any(|name| name == path) {
                return Err(Error::InvalidPath(path.to_owned()));
            }
            names.push(path.to_owned());
            slots.push(
                if let Some(i) = schema.names.iter().position(|name| name == path) {
                    Slot::Column(i)
                } else {
                    extract.push(path.to_owned());
                    Slot::Extract(extract.len() - 1)
                },
            );
        }
        let selector = if extract.is_empty() {
            None
        } else {
            Some(Schema::new(extract)?)
        };
        Ok(Projection {
            query: self,
            fields: names,
            slots,
            selector,
        })
    }

    /// Select and collect a page in one call.
    pub fn project(
        self,
        fields: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Vec<ProjectedRow<'a>>> {
        self.select(fields)?.collect()
    }
}

impl<'a> Projection<'a, '_> {
    /// Describe the selected columns without evaluating the query.
    pub fn explain(&self) -> ProjectionPlan {
        ProjectionPlan {
            query: self.query.explain(),
            fields: self.fields.clone(),
            covering: self.selector.is_none(),
            extracted: self
                .selector
                .as_ref()
                .map(|s| s.names.clone())
                .unwrap_or_default(),
        }
    }

    fn fill(
        &self,
        c: Candidate<'a>,
        values: &mut Vec<ProjectedValue<'a>>,
        extra: &mut Vec<Cell>,
    ) -> Result<()> {
        let raw = c.index.rows.raw(c.row);
        if let Some(s) = &self.selector {
            s.project(raw, extra)?;
        }
        values.reserve_exact(self.slots.len());
        for slot in &self.slots {
            values.push(match *slot {
                Slot::Column(i) => {
                    let cell = &c.index.columns[i].cells[c.row as usize];
                    let text = if let Cell::Decoded(s) = cell {
                        Some(Cow::Borrowed(s.as_str()))
                    } else {
                        None
                    };
                    ProjectedValue::read(cell, raw, text)
                }
                Slot::Extract(i) => {
                    let cell = std::mem::take(&mut extra[i]);
                    if let Cell::Decoded(s) = cell {
                        ProjectedValue::Text(Cow::Owned(*s))
                    } else {
                        ProjectedValue::read(&cell, raw, None)
                    }
                }
            });
        }
        Ok(())
    }

    fn visit(&self, mut send: impl FnMut(&'a str, &mut Vec<ProjectedValue<'a>>)) -> Result<()> {
        let mut values = Vec::with_capacity(self.slots.len());
        let mut result = Ok(());
        let mut extra = Vec::new();
        self.query.visit_candidates(|c| {
            if result.is_err() {
                return;
            }
            values.clear();
            result = self.fill(c, &mut values, &mut extra);
            if result.is_ok() {
                send(c.index.rows.id(c.row), &mut values);
            }
        });
        result
    }

    /// Visit selected rows with a reusable value buffer.
    pub fn for_each(&self, mut send: impl FnMut(&'a str, &[ProjectedValue<'a>])) -> Result<()> {
        self.visit(|id, values| send(id, values))
    }

    /// Collect all projected rows, borrowing text and JSON slices from this view.
    pub fn collect(&self) -> Result<Vec<ProjectedRow<'a>>> {
        let mut output = Vec::with_capacity(self.query.limit.min(32));
        self.visit(|id, values| {
            output.push(ProjectedRow {
                id,
                values: std::mem::take(values),
            })
        })?;
        Ok(output)
    }
}
