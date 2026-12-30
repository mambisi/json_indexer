//! A registry of independent, named indexes. Lookups borrow their owner.
use crate::Value;
use crate::table::Table;
use crate::value::Key;
use crate::{Error, Index, Result, SharedIndex};

/// An in-memory registry of named collections. Use `Store<SharedIndex>`
/// for independently writable collections shared between threads.
pub struct Store<T = Index> {
    entries: Table<Key, Option<T>>,
}

impl<T> Default for Store<T> {
    fn default() -> Self {
        Self {
            entries: Table::default(),
        }
    }
}

impl<T> Store<T> {
    /// Start with no collections.
    pub fn new() -> Self {
        Self::default()
    }
    /// Register a collection. Duplicate and empty names are rejected.
    pub fn add(&mut self, name: &str, index: T) -> Result<()> {
        if name.trim().is_empty() {
            return Err(Error::InvalidQuery("Empty collection name"));
        }
        let entry = self
            .entries
            .get_or_insert(Some(Value::Text(name)), || Key::Text(name.into()));
        if entry.is_some() {
            return Err(Error::InvalidQuery("Duplicate collection name"));
        }
        *entry = Some(index);
        Ok(())
    }
    /// Look up a named collection.
    pub fn get(&self, name: &str) -> Result<&T> {
        self.entries
            .get(Some(Value::Text(name)))
            .and_then(Option::as_ref)
            .ok_or_else(|| Error::UnknownIndex(name.to_owned()))
    }
    /// Borrow a collection exclusively for edits.
    pub fn get_mut(&mut self, name: &str) -> Result<&mut T> {
        self.entries
            .get_mut(Some(Value::Text(name)))
            .and_then(Option::as_mut)
            .ok_or_else(|| Error::UnknownIndex(name.to_owned()))
    }
    /// Remove and return one collection.
    pub fn remove(&mut self, name: &str) -> Option<T> {
        let mut removed = None;
        self.entries.edit(Some(Value::Text(name)), |slot| {
            removed = slot.take();
            true
        });
        removed
    }
    /// Iterate over names in unspecified order.
    pub fn names(&self) -> impl Iterator<Item = &str> {
        self.entries.keys().map(|key| match key {
            Key::Text(s) => s.as_ref(),
            _ => unreachable!(),
        })
    }
}

impl Store<Index> {
    /// Create a new local collection.
    pub fn create(
        &mut self,
        name: &str,
        fields: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<&mut Index> {
        self.add(name, Index::new(fields)?)?;
        self.get_mut(name)
    }
}

impl Store<SharedIndex> {
    /// Create a new sharded collection.
    pub fn create_shared(
        &mut self,
        name: &str,
        fields: impl IntoIterator<Item = impl AsRef<str>>,
        shards: usize,
    ) -> Result<&SharedIndex> {
        self.add(name, SharedIndex::new(fields, shards)?)?;
        self.get(name)
    }
}
