//! Under sustained contention, readers share a single secondary copy of
//! the shard indexes. The original bulk bytes are shared. Writers never
//! acquire the mirror lock. A refresh takes all primary locks in ascending
//! order to detach the journals at one consistent cut. Larger backlogs
//! apply backpressure during replay. Queries never hold a primary lock.
use crate::{Cell, Error, Index, Result, Row, SharedIndex, index::Prepared};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{RwLock, RwLockReadGuard};

const PRESSURE: usize = 40;
const MAX_PENDING: usize = 4096;
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct Journal {
    edits: Vec<Edit>,
    bytes: usize,
    reset: bool,
}

enum Edit {
    Put(String, Row, Vec<Cell>),
    Remove(String),
}

// Include the allocations that Vec<Cell>::clone will duplicate. A
// compact JSON array of small scalars can expand by an order of magnitude.
fn cell_bytes(cells: &[Cell]) -> usize {
    let mut bytes = std::mem::size_of_val(cells);
    for cell in cells {
        if bytes > MAX_BYTES {
            break;
        }
        let extra = match cell {
            Cell::Decoded(s) => size_of::<String>().saturating_add(s.len()),
            Cell::Pending(a) => size_of_val(&**a).saturating_add(cell_bytes(&a.items)),
            _ => continue,
        };
        bytes = bytes.saturating_add(extra);
    }
    bytes
}

impl Journal {
    pub fn record(&mut self, change: &Prepared<'_>) {
        if self.reset {
            return;
        }
        let payload = match change {
            Prepared::Put(key, row, cells) => row
                .lengths()
                .0
                .saturating_add(key.len().saturating_mul(2))
                .saturating_add(cell_bytes(cells)),
            Prepared::Remove(key) => key.len(),
        };
        self.bytes = self
            .bytes
            .saturating_add(payload)
            .saturating_add(size_of::<Edit>());
        if self.edits.len() >= MAX_PENDING || self.bytes > MAX_BYTES {
            self.invalidate();
            return;
        }
        self.edits.push(match change {
            Prepared::Put(id, row, cells) => Edit::Put((*id).into(), row.clone(), cells.clone()),
            Prepared::Remove(id) => Edit::Remove((*id).into()),
        });
    }

    pub fn invalidate(&mut self) {
        self.edits = Vec::new();
        self.reset = true;
    }
}

impl Index {
    // All keys and decoded cells are already validated. Rebuild derived
    // order structures once rather than replaying the entire write history.
    fn fork(&self) -> Self {
        let mut next = Self::empty(self.schema.clone());
        next.rows.source = self.rows.source.clone();
        next.rows.items = self.rows.items.clone();
        next.rows.retired = self.rows.retired;
        next.primary.reserve(self.len(), &next.rows);
        for (src, dst) in self.columns.iter().zip(&mut next.columns) {
            dst.cells = src.cells.clone();
        }
        Self::build_orders(&next.rows, &mut next.columns, 1).expect("serial build uses no workers");
        for def in self.indexes() {
            next.create_index(&def.name, &def.fields)
                .expect("validated schema");
        }
        next
    }
}

#[derive(Default)]
pub(crate) struct Mirror {
    pub parts: Vec<Index>,
    revision: u64,
}

#[derive(Default)]
pub(crate) struct Cache {
    view: RwLock<Mirror>,
    revision: AtomicU64,
    pressure: AtomicUsize,
}

impl Cache {
    // Distinguish sustained starvation from an occasional long scheduler
    // delay. An uncontended writer decays the estimate without writing the
    // shared cache line at all when the estimate is already zero.
    pub fn observe(&self, slow: bool) {
        let old = self.pressure.load(Ordering::Relaxed);
        if old >= PRESSURE || old == 0 && !slow {
            return;
        }
        let _ = self
            .pressure
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |n| {
                if n >= PRESSURE {
                    None
                } else if slow {
                    Some(n + 5)
                } else {
                    Some(n.saturating_sub(1))
                }
            });
    }
    pub fn enabled(&self) -> bool {
        self.pressure.load(Ordering::Relaxed) >= PRESSURE
    }
    pub fn changed(&self) {
        self.revision.fetch_add(1, Ordering::Release);
    }
}

impl SharedIndex {
    /// Enable a separate reader copy immediately. The index also enables it
    /// adaptively when repeated long reads delay writers. The copy is built
    /// on the next read. Compaction releases it.
    pub fn isolate_reads(&self) {
        self.cache.pressure.store(PRESSURE, Ordering::Release);
    }

    pub(crate) fn release_mirror(&self) -> Result<()> {
        let mut mirror = self.cache.view.write().map_err(|_| Error::Poisoned)?;
        let mut locks = self.lock_all()?;
        for index in &mut locks {
            index.journal = None;
        }
        *mirror = Mirror::default();
        self.cache.pressure.store(0, Ordering::Release);
        Ok(())
    }

    pub(crate) fn mirrored(&self) -> Result<RwLockReadGuard<'_, Mirror>> {
        let required = self.cache.revision.load(Ordering::Acquire);
        let fresh = |m: &Mirror| !m.parts.is_empty() && m.revision >= required;
        loop {
            let view = self.cache.view.read().map_err(|_| Error::Poisoned)?;
            if fresh(&view) {
                return Ok(view);
            }
            drop(view);
            let mut view = self.cache.view.write().map_err(|_| Error::Poisoned)?;
            if fresh(&view) {
                continue;
            }
            let mut locks = self.lock_all()?;
            // If compaction raced the admission check, recreate a complete
            // mirror and journals together before publishing either.
            self.isolate_reads();
            let revision = self.cache.revision.load(Ordering::Acquire);
            let mut batches = Vec::with_capacity(locks.len());
            for (i, index) in locks.iter_mut().enumerate() {
                let journal = index.journal.replace(Box::default());
                if let Some(journal) = journal
                    && !journal.reset
                    && i < view.parts.len()
                {
                    batches.push(journal.edits);
                } else {
                    let copy = index.fork();
                    if i == view.parts.len() {
                        view.parts.push(copy);
                    } else {
                        view.parts[i] = copy;
                    }
                    batches.push(Vec::new());
                }
            }
            // Continuous writes faster than replay would otherwise make
            // each following read wait through an ever larger backlog.
            let backlog = batches.iter().map(Vec::len).sum::<usize>();
            let _backpressure = if backlog > 32 { Some(locks) } else { None };
            for (index, edits) in view.parts.iter_mut().zip(batches) {
                for edit in edits {
                    match edit {
                        Edit::Put(id, row, cells) => {
                            index.apply(Prepared::Put(&id, row, cells));
                        }
                        Edit::Remove(id) => {
                            index.remove(&id);
                        }
                    }
                }
            }
            view.revision = revision;
        }
    }
}
