//! Named lexicographic orders. Only row numbers are duplicated. The key
//! and its tie breaker always come from the same row as the scalar orders.
use crate::{Column, Error, Index, Result, Rows, Schema, Value};
use std::cmp::Ordering;

/// Definition of a named compound order, from most to least significant path.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IndexDefinition {
    /// Unique name within a collection.
    pub name: String,
    /// Indexed paths, in order.
    pub fields: Vec<String>,
}

pub(crate) struct Composite {
    pub name: String,
    pub fields: Vec<usize>,
    pub ids: Vec<u32>,
}

pub(crate) fn compare(a: Option<Value<'_>>, b: Option<Value<'_>>) -> Ordering {
    match (a, b) {
        (Some(a), Some(b)) => a.compare(b),
        _ => a.is_some().cmp(&b.is_some()),
    }
}

fn tuple(rows: &Rows, columns: &[Column], fields: &[usize], a: u32, b: u32) -> Ordering {
    for &i in fields {
        let c = &columns[i].cells;
        let cmp = compare(c[a as usize].read(rows, a), c[b as usize].read(rows, b));
        if !cmp.is_eq() {
            return cmp;
        }
    }
    rows.id(a).cmp(rows.id(b))
}

impl Composite {
    pub fn define(
        schema: &Schema,
        name: &str,
        paths: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<Self> {
        if name.trim().is_empty() {
            return Err(Error::InvalidQuery("An index needs a name"));
        }
        let mut fields = Vec::new();
        for path in paths {
            let field = schema.field(path.as_ref())?;
            if fields.contains(&field) {
                return Err(Error::InvalidQuery("Repeated composite field"));
            }
            fields.push(field);
        }
        if fields.len() < 2 {
            return Err(Error::InvalidQuery("Choose at least two composite fields"));
        }
        Ok(Self {
            name: name.to_owned(),
            fields,
            ids: Vec::new(),
        })
    }

    pub fn rebuild(&mut self, rows: &Rows, columns: &[Column]) {
        self.ids = (0..rows.items.len() as u32).collect();
        self.ids
            .sort_unstable_by(|&a, &b| tuple(rows, columns, &self.fields, a, b));
    }

    pub fn edit(&mut self, rows: &Rows, columns: &[Column], r: u32, insert: bool) {
        let at = self
            .ids
            .partition_point(|&other| tuple(rows, columns, &self.fields, other, r).is_lt());
        if insert {
            self.ids.insert(at, r)
        } else {
            let old = self.ids.remove(at);
            debug_assert_eq!(old, r);
        }
    }
}

impl Index {
    /// Add a named order on two or more configured fields. Queries select
    /// eligible orders automatically, including equality on a leading prefix.
    pub fn create_index(
        &mut self,
        name: &str,
        fields: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<()> {
        if self.composites.iter().any(|c| c.name == name) {
            return Err(Error::InvalidQuery("Duplicate index name"));
        }
        let mut index = Composite::define(&self.schema, name, fields)?;
        index.rebuild(&self.rows, &self.columns);
        self.composites.push(index);
        Ok(())
    }

    /// Remove one named order without removing its data or scalar fields.
    pub fn drop_index(&mut self, name: &str) -> bool {
        let n = self.composites.len();
        self.composites.retain(|c| c.name != name);
        n != self.composites.len()
    }

    /// List named composite indexes in creation order.
    pub fn indexes(&self) -> Vec<IndexDefinition> {
        self.composites
            .iter()
            .map(|c| IndexDefinition {
                name: c.name.clone(),
                fields: c
                    .fields
                    .iter()
                    .map(|&i| self.schema.names[i].clone())
                    .collect(),
            })
            .collect()
    }

    pub(crate) fn rebuild_composites(&mut self) {
        for c in &mut self.composites {
            c.rebuild(&self.rows, &self.columns);
        }
    }

    pub(crate) fn link_orders(&mut self, r: u32, insert: bool) {
        self.link_changed_orders(r, insert, 0);
    }

    /// Keep a tuple in place when every component and the ID stayed equal.
    pub(crate) fn link_changed_orders(&mut self, r: u32, insert: bool, retained: u64) {
        for c in &mut self.composites {
            if retained != 0
                && c.fields
                    .iter()
                    .all(|&i| i < 64 && retained & (1u64 << i) != 0)
            {
                continue;
            }
            c.edit(&self.rows, &self.columns, r, insert);
        }
    }
}
