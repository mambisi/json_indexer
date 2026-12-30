//! Local construction, validation and the shared mutation path.
use crate::{Cell, Column, Error, Hit, Order, Primary, Query, Result, Row, Rows, Schema, Span};
use std::sync::Arc;

/// A mutable local index. Share an immutable index directly, or use
/// [`SharedIndex`](crate::SharedIndex) when several threads must mutate it.
pub struct Index {
    pub(super) schema: Arc<Schema>,
    pub(super) rows: Rows,
    pub(super) primary: Primary,
    pub(super) columns: Vec<Column>,
    pub(crate) journal: Option<Box<crate::mirror::Journal>>,
    pub(crate) composites: Vec<crate::composite::Composite>,
}

/// Batches apply in slice order. A bad document rejects the entire batch.
#[derive(Clone, Copy, Debug)]
pub enum Change<'a> {
    /// Insert or replace the document at the given ID with the supplied JSON.
    Put(&'a str, &'a str),
    /// Delete this ID if present.
    Remove(&'a str),
}

pub(super) enum Prepared<'a> {
    Put(&'a str, Row, Vec<Cell>),
    Remove(&'a str),
}

impl<'a> Change<'a> {
    pub(super) fn key(self) -> &'a str {
        match self {
            Self::Put(key, _) | Self::Remove(key) => key,
        }
    }
    pub(super) fn prepare(self, schema: &Schema) -> Result<Prepared<'a>> {
        match self {
            Self::Put(id, json) => {
                let cells = schema.document(json)?;
                Ok(Prepared::Put(id, Row::owned(id, json)?, cells))
            }
            Self::Remove(id) => Ok(Prepared::Remove(id)),
        }
    }
}

pub(super) fn check_workers(n: usize) -> Result<()> {
    if (1..=256).contains(&n) {
        Ok(())
    } else {
        Err(Error::InvalidWorkers)
    }
}

impl Index {
    /// Compile a set of dot paths. A single '*' addresses the root value.
    pub fn new(paths: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        Ok(Self::empty(Arc::new(Schema::new(paths)?)))
    }

    pub(super) fn empty(schema: Arc<Schema>) -> Self {
        let columns = schema.names.iter().map(|_| Column::default()).collect();
        Self {
            schema,
            rows: Rows::default(),
            primary: Primary::default(),
            columns,
            composites: Vec::new(),
            journal: None,
        }
    }

    /// Take ownership of an array of documents. Later duplicate IDs win.
    /// One worker runs entirely on the calling thread.
    pub fn from_json(
        paths: impl IntoIterator<Item = impl AsRef<str>>,
        id_path: &str,
        input: String,
        workers: usize,
    ) -> Result<Self> {
        Self::load(paths, id_path, input, workers, true)
    }

    pub(super) fn load(
        paths: impl IntoIterator<Item = impl AsRef<str>>,
        id_path: &str,
        input: String,
        workers: usize,
        build: bool,
    ) -> Result<Self> {
        check_workers(workers)?;
        let mut index = Self::new(paths)?;
        // Spreading a small buffer over many threads costs more stack and
        // allocator overhead than it saves. Keep roughly a MiB per worker.
        let workers = workers.min(input.len().div_ceil(1280 * 1024).max(1));
        let mut parts = index
            .schema
            .array(&input, id_path, workers, &index.primary)?;
        let count = parts.iter().map(|c| c.rows.len()).sum::<usize>();
        let padding = input.len() - parts.iter().map(|c| c.raw_bytes).sum::<usize>();
        index.rows.source = input.into_boxed_str().into();
        index.primary.reserve(count, &index.rows);
        let mut hashes;
        if parts.len() == 1 {
            let part = parts.pop().unwrap();
            hashes = part.hashes;
            index.rows.items = part.rows;
            for (column, cells) in index.columns.iter_mut().zip(part.columns) {
                column.cells = cells;
            }
        } else {
            hashes = Vec::with_capacity(count);
            index.rows.items.reserve_exact(count);
            for column in &mut index.columns {
                column.cells.reserve_exact(count);
            }
            for part in parts {
                hashes.extend(part.hashes);
                index.rows.items.extend(part.rows);
                for (column, cells) in index.columns.iter_mut().zip(part.columns) {
                    column.cells.extend(cells);
                }
            }
        }

        // Separators and whitespace are not referenced by any document.
        index.rows.discard(padding);

        // A distinct-ID import can build its primary table alongside the
        // sorted columns. Stop at the first duplicate, before adding it.
        // Probe a short prefix first to avoid sorting duplicate-heavy input
        // twice. All paths share the same last-write-wins compaction below.
        let mut live = 0;
        if build && workers >= 3 && count >= 4096 && !index.columns.is_empty() {
            let rows = &index.rows;
            let primary = &mut index.primary;
            let mut probe = |mut range: std::ops::Range<usize>| {
                range.find(|&i| primary.add_bulk(i as u32, rows, &hashes).is_some())
            };
            if let Some(first) = probe(0..256) {
                live = first;
            } else {
                let duplicate = std::thread::scope(|scope| -> Result<_> {
                    let job = std::thread::Builder::new()
                        .spawn_scoped(scope, || probe(256..count))
                        .map_err(|_| Error::WorkerFailed)?;
                    let sorted = Self::build_orders(rows, &mut index.columns, workers - 1);
                    let first = job.join().map_err(|_| Error::WorkerFailed)?;
                    sorted?;
                    Ok(first)
                })?;
                let Some(first) = duplicate else {
                    return Ok(index);
                };
                live = first;
                index.rows.ordered_ids.take();
                for col in &mut index.columns {
                    col.order = Order::default();
                }
            }
        }
        // The hash table refers only to the dense prefix already processed,
        // so moving a later row never invalidates an existing slot.
        let start = live;
        for i in start..count {
            if live != i {
                hashes.swap(live, i);
                index.rows.items.swap(live, i);
                for col in &mut index.columns {
                    col.cells.swap(live, i);
                }
            }
            if let Some(old) = index.primary.add_bulk(live as u32, &index.rows, &hashes) {
                index.rows.items.swap(old as usize, live);
                for col in &mut index.columns {
                    col.cells.swap(old as usize, live);
                }
            } else {
                live += 1;
            }
        }
        drop(hashes);
        let discarded = index.rows.items[live..].iter().map(Row::bulk_bytes).sum();
        index.rows.items.truncate(live);
        index.rows.discard(discarded);
        for col in &mut index.columns {
            col.cells.truncate(live);
        }
        // Large duplicate runs should not leave a mostly empty lookup table
        // or a full input-sized set of cells behind.
        if live < count / 2 {
            index.rows.items.shrink_to_fit();
            for col in &mut index.columns {
                col.cells.shrink_to_fit();
            }
            index.primary = Primary::default();
            index.primary.reserve(live, &index.rows);
        }
        if build {
            Self::build_orders(&index.rows, &mut index.columns, workers)?;
        }
        Ok(index)
    }

    pub(super) fn build_orders(rows: &Rows, columns: &mut [Column], workers: usize) -> Result<()> {
        if workers == 1 || columns.len() < 2 || rows.items.len() < 1024 {
            for col in columns {
                col.build(rows, workers)?;
            }
            return Ok(());
        }
        // Tied string keys need extra memory accesses and comparisons.
        // Partition the spare workers by estimated work after giving each
        // column a worker. Integer rounding is cumulative to stay in budget.
        let spare = workers.saturating_sub(columns.len());
        let weights: Vec<_> = columns
            .iter()
            .map(|col| {
                if col
                    .cells
                    .iter()
                    .take(32)
                    .any(|c| matches!(c, Cell::Text(..) | Cell::Decoded(_)))
                {
                    4
                } else {
                    1
                }
            })
            .collect();
        let total = weights.iter().sum::<usize>();
        let mut sum = 0;
        let budgets: Vec<_> = weights
            .into_iter()
            .map(|w| {
                let prev = spare * sum / total;
                sum += w;
                1 + spare * sum / total - prev
            })
            .collect();
        crate::parallel::chunks(columns, workers, |start, cols| {
            for (col, &workers) in cols.iter_mut().zip(&budgets[start..]) {
                col.build(rows, workers)?;
            }
            Ok(())
        })
    }

    /// Return the number of distinct live IDs.
    pub fn len(&self) -> usize {
        self.rows.items.len()
    }
    /// Return true if there are no live documents.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Borrow a document by its exact ID, without consulting the secondary indexes.
    pub fn get(&self, id: &str) -> Option<Hit<'_>> {
        self.primary.get(id, &self.rows).map(|r| self.rows.hit(r))
    }

    /// Start a query over all live rows. Filters and sorting use configured paths.
    pub fn query<'q>(&self) -> Query<'_, 'q> {
        Query::local(self)
    }

    /// Insert or replace a document. Returns true if the key was new.
    pub fn insert(&mut self, id: &str, json: &str) -> Result<bool> {
        let change = Change::Put(id, json).prepare(&self.schema)?;
        self.check_size(1)?;
        Ok(self.apply(change))
    }

    pub(super) fn check_size(&self, extra: usize) -> Result<()> {
        if extra > u32::MAX as usize - self.len() {
            Err(Error::TooLarge)
        } else {
            Ok(())
        }
    }

    /// Validate all changes before applying any, then apply them in slice order.
    pub fn batch(&mut self, changes: &[Change<'_>]) -> Result<()> {
        self.check_size(changes.len())?;
        let prepared = changes
            .iter()
            .map(|change| change.prepare(&self.schema))
            .collect::<Result<Vec<_>>>()?;
        for change in prepared {
            self.apply(change);
        }
        Ok(())
    }

    pub(super) fn apply(&mut self, change: Prepared<'_>) -> bool {
        let (key, row, cells) = match change {
            Prepared::Put(key, row, cells) => (key, row, cells),
            Prepared::Remove(id) => return self.remove(id),
        };
        if let Some(r) = self.primary.find_or_insert(key, &self.rows) {
            let mut retained = 0u64;
            let old = self.rows.raw(r);
            let new = row.raw("");
            for (i, (col, cell)) in self.columns.iter_mut().zip(&cells).enumerate() {
                if i < 64 && col.unchanged(r, old, new, cell) {
                    retained |= 1u64 << i;
                } else {
                    col.remove(&self.rows, r);
                }
            }
            // The old cells and document still describe the old tuple.
            self.link_changed_orders(r, false, retained);
            let removed = std::mem::replace(&mut self.rows.items[r as usize], row);
            self.rows.retire(removed);
            for (i, (col, cell)) in self.columns.iter_mut().zip(cells).enumerate() {
                if i < 64 && retained & (1u64 << i) != 0 {
                    col.cells[r as usize] = if let Cell::Pending(a) = cell {
                        Cell::Array(a.raw)
                    } else {
                        cell
                    };
                } else {
                    col.cells[r as usize] = cell;
                    col.insert(&self.rows, r);
                }
            }
            self.link_changed_orders(r, true, retained);
            false
        } else {
            let r = self.len() as u32;
            self.rows.items.push(row);
            self.rows.edit_id(r, true);
            for (col, cell) in self.columns.iter_mut().zip(cells) {
                col.cells.push(cell);
                col.insert(&self.rows, r);
            }
            self.link_orders(r, true);
            true
        }
    }

    /// Remove a row and all its secondary entries. Move the final row into
    /// the hole to keep storage dense, updating its row number everywhere.
    pub fn remove(&mut self, id: &str) -> bool {
        let Some(r) = self.primary.remove(id, &self.rows) else {
            return false;
        };
        self.link_orders(r, false);
        self.rows.edit_id(r, false);
        let last = self.len() as u32 - 1;
        if r != last {
            self.link_orders(last, false);
            self.rows.edit_id(last, false);
            self.primary.relocate(last, r, &self.rows);
        }
        for col in &mut self.columns {
            col.remove(&self.rows, r);
            if r != last {
                col.remove(&self.rows, last);
            }
            col.cells.swap_remove(r as usize);
        }
        let removed = self.rows.items.swap_remove(r as usize);
        self.rows.retire(removed);
        if r != last {
            self.link_orders(r, true);
            self.rows.edit_id(r, true);
            for col in &mut self.columns {
                col.insert(&self.rows, r);
            }
        }
        if self.is_empty() {
            self.rows.source = Default::default();
            self.rows.retired = 0;
        }
        true
    }

    /// Release the original array after extensive edits and trim spare capacity.
    pub fn compact(&mut self) -> Result<()> {
        let mut source = String::with_capacity(self.rows.arena_size()?);
        let mut entries = Vec::with_capacity(self.len());
        for row in &self.rows.items {
            let raw = row.raw(&self.rows.source);
            let id = row.id(&self.rows.source);
            let start = source.len();
            source.push_str(raw);
            source.push_str(id);
            entries.push(Row::Bulk {
                raw: Span::new(start, raw.len()),
                key: Span::new(start + raw.len(), id.len()),
            });
        }
        self.rows = Rows {
            source: source.into_boxed_str().into(),
            items: entries,
            retired: 0,
            ordered_ids: Default::default(),
        };
        self.primary = Primary::default();
        self.primary.reserve(self.len(), &self.rows);
        for col in &mut self.columns {
            col.cells.shrink_to_fit();
        }
        self.rebuild_composites();
        Self::build_orders(&self.rows, &mut self.columns, 1)
    }
}

impl std::fmt::Debug for Index {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Index")
            .field("len", &self.len())
            .field("fields", &self.schema.names)
            .finish_non_exhaustive()
    }
}
