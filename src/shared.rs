use super::{Change, Error, Index, Query, Result, Schema, check_workers};
use std::hash::{BuildHasher, RandomState};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{
    Arc, LockResult, RwLock, RwLockReadGuard, RwLockWriteGuard, TryLockError, TryLockResult,
};

// A point write usually finishes sooner than a blocked thread can wake up.
// Space out unsuccessful probes and park on the standard lock after a
// bounded number of hints. Long-lived guards never cause unbounded spinning.
fn acquire<T>(
    probe: impl Fn() -> TryLockResult<T>,
    wait: impl FnOnce() -> LockResult<T>,
) -> Result<T> {
    for attempt in 0..22 {
        match probe() {
            Ok(guard) => return Ok(guard),
            Err(TryLockError::Poisoned(_)) => return Err(Error::Poisoned),
            Err(TryLockError::WouldBlock) => {
                for _ in 0..(1 << attempt.min(6)) {
                    std::hint::spin_loop();
                }
            }
        }
    }
    wait().map_err(|_| Error::Poisoned)
}

#[repr(align(128))]
struct Shard {
    index: RwLock<Index>,
    waiting: AtomicUsize,
}

impl Shard {
    fn new(index: Index) -> Self {
        Self {
            index: RwLock::new(index),
            waiting: AtomicUsize::new(0),
        }
    }
    fn read(&self) -> Result<RwLockReadGuard<'_, Index>> {
        // Let an already waiting writer take the next short interval
        // between readers. Always fall back to the standard lock.
        if self.waiting.load(Ordering::Relaxed) != 0 {
            for _ in 0..512 {
                if self.waiting.load(Ordering::Relaxed) == 0 {
                    break;
                }
                std::hint::spin_loop();
            }
            if self.waiting.load(Ordering::Relaxed) != 0 {
                return self.index.read().map_err(|_| Error::Poisoned);
            }
        }
        acquire(|| self.index.try_read(), || self.index.read())
    }
    fn write(&self) -> Result<RwLockWriteGuard<'_, Index>> {
        acquire(|| self.index.try_write(), || self.index.write())
    }
}

/// Independent key partitions. Wrap this in an Arc to move handles into threads.
/// All operations involving several shards lock them in ascending order.
pub struct SharedIndex {
    schema: Arc<Schema>,
    hash: RandomState,
    shards: Box<[Shard]>,
    pub(crate) cache: crate::mirror::Cache,
}

/// A consistent borrowed view. Drop it before writing from the same thread.
pub struct Read<'a> {
    guards: Guards<'a>,
    hash: &'a RandomState,
}

pub(crate) enum Guards<'a> {
    Single(RwLockReadGuard<'a, Index>),
    Direct(Vec<RwLockReadGuard<'a, Index>>),
    Published(RwLockReadGuard<'a, crate::mirror::Mirror>),
}
impl Guards<'_> {
    pub fn len(&self) -> usize {
        match self {
            Self::Single(_) => 1,
            Self::Direct(v) => v.len(),
            Self::Published(v) => v.parts.len(),
        }
    }
    fn iter(&self) -> impl Iterator<Item = &Index> {
        (0..self.len()).map(|i| &self[i])
    }
}
impl std::ops::Index<usize> for Guards<'_> {
    type Output = Index;
    fn index(&self, i: usize) -> &Index {
        match self {
            Self::Single(v) => {
                debug_assert_eq!(i, 0);
                v
            }
            Self::Direct(v) => &v[i],
            Self::Published(v) => &v.parts[i],
        }
    }
}

impl From<Index> for SharedIndex {
    /// Move an existing index into one partition without rebuilding it.
    fn from(index: Index) -> Self {
        Self {
            schema: index.schema.clone(),
            hash: RandomState::new(),
            cache: Default::default(),
            shards: Box::new([Shard::new(index)]),
        }
    }
}

impl SharedIndex {
    /// Compile the paths once and distribute IDs across 1 to 256 write partitions.
    pub fn new(paths: impl IntoIterator<Item = impl AsRef<str>>, shards: usize) -> Result<Self> {
        check_workers(shards)?;
        let schema = Arc::new(Schema::new(paths)?);
        let partitions = (0..shards)
            .map(|_| Shard::new(Index::empty(schema.clone())))
            .collect();
        Ok(Self {
            schema,
            hash: RandomState::new(),
            cache: Default::default(),
            shards: partitions,
        })
    }

    /// Load a JSON array, using the worker count as the number of write partitions.
    pub fn from_json(
        paths: impl IntoIterator<Item = impl AsRef<str>>,
        id_path: &str,
        input: String,
        workers: usize,
    ) -> Result<Self> {
        Self::from_json_sharded(paths, id_path, input, workers, workers)
    }

    /// Choose the build parallelism and the number of write partitions independently.
    pub fn from_json_sharded(
        paths: impl IntoIterator<Item = impl AsRef<str>>,
        id_path: &str,
        input: String,
        workers: usize,
        shards: usize,
    ) -> Result<Self> {
        check_workers(shards)?;
        let index = Index::load(paths, id_path, input, workers, shards == 1)?;
        Self::partition(index, shards, workers)
    }

    /// Move an index into independent hash partitions, preserving decoded cells.
    /// One partition moves the existing index without a copy.
    pub fn from_index(index: Index, shards: usize) -> Result<Self> {
        check_workers(shards)?;
        Self::partition(index, shards, 1)
    }

    fn partition(index: Index, shards: usize, workers: usize) -> Result<Self> {
        if shards == 1 {
            return Ok(index.into());
        }
        let hash = RandomState::new();
        let definitions = index.indexes();
        let schema = index.schema;
        let mut parts: Vec<_> = (0..shards).map(|_| Index::empty(schema.clone())).collect();
        // A byte routes each document. Size all destination arenas before
        // copying so transient capacity growth cannot double a large shard.
        let mut targets = Vec::with_capacity(index.rows.items.len());
        let mut lengths = vec![(0u32, 0usize); shards];
        for row in &index.rows.items {
            let target = hash.hash_one(row.id(&index.rows.source)) as usize % shards;
            targets.push(target as u8);
            let (raw, key) = row.lengths();
            let size = u32::try_from(raw.checked_add(key).ok_or(Error::TooLarge)?)
                .map_err(|_| Error::TooLarge)?;
            let (bytes, count) = &mut lengths[target];
            *bytes = bytes.checked_add(size).ok_or(Error::TooLarge)?;
            *count += 1;
        }
        let mut arenas = Vec::with_capacity(shards);
        for (part, (bytes, count)) in parts.iter_mut().zip(lengths) {
            arenas.push(String::with_capacity(bytes as usize));
            part.rows.items.reserve_exact(count);
            for col in &mut part.columns {
                col.cells.reserve_exact(count);
            }
        }
        // Separate arenas let each partition independently release old bytes.
        for (row, &target) in index.rows.items.into_iter().zip(&targets) {
            let target = target as usize;
            let raw = row.raw(&index.rows.source);
            let id = row.id(&index.rows.source);
            let arena = &mut arenas[target];
            let start = arena.len();
            arena.push_str(raw);
            arena.push_str(id);
            parts[target].rows.items.push(crate::Row::Bulk {
                raw: crate::Span::new(start, raw.len()),
                key: crate::Span::new(start + raw.len(), id.len()),
            });
        }
        drop(index.rows.source);
        for (i, col) in index.columns.into_iter().enumerate() {
            for (cell, &target) in col.cells.into_iter().zip(&targets) {
                parts[target as usize].columns[i].cells.push(cell);
            }
        }
        for (part, arena) in parts.iter_mut().zip(arenas) {
            part.rows.source = arena.into_boxed_str().into();
        }
        let jobs = workers.min(targets.len().div_ceil(1024).max(1));
        drop(targets);
        crate::parallel::chunks(&mut parts, jobs, |_, parts| {
            for part in parts {
                part.primary.reserve(part.len(), &part.rows);
                Index::build_orders(&part.rows, &mut part.columns, 1)?;
                for def in &definitions {
                    part.create_index(&def.name, &def.fields)?;
                }
            }
            Ok(())
        })?;
        Ok(Self {
            schema,
            hash,
            cache: Default::default(),
            shards: parts.into_iter().map(Shard::new).collect(),
        })
    }

    /// Build a named composite order atomically across all partitions.
    pub fn create_index(
        &self,
        name: &str,
        fields: impl IntoIterator<Item = impl AsRef<str>>,
    ) -> Result<()> {
        let paths: Vec<_> = fields.into_iter().map(|v| v.as_ref().to_owned()).collect();
        let mut locks = self
            .shards
            .iter()
            .map(Shard::write)
            .collect::<Result<Vec<_>>>()?;
        for part in &mut locks {
            part.create_index(name, &paths)?;
            if let Some(log) = &mut part.journal {
                log.invalidate();
                self.cache.changed();
            }
        }
        Ok(())
    }

    /// Drop a named order across all partitions.
    pub fn drop_index(&self, name: &str) -> Result<bool> {
        let mut locks = self
            .shards
            .iter()
            .map(Shard::write)
            .collect::<Result<Vec<_>>>()?;
        let mut found = false;
        for part in &mut locks {
            found |= part.drop_index(name);
            if let Some(log) = &mut part.journal {
                log.invalidate();
                self.cache.changed();
            }
        }
        Ok(found)
    }

    /// List the current named composite orders.
    pub fn indexes(&self) -> Result<Vec<crate::IndexDefinition>> {
        Ok(self.shards[0].read()?.indexes())
    }

    /// Build positional postings for every partition of the current view.
    pub fn prepare_full_text(&self, path: &str) -> Result<()> {
        self.read()?.prepare_full_text(path)
    }

    /// Serialize a single consistent view in the local index format.
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        self.read()?.snapshot()
    }

    /// Restore a local or shared snapshot as a single partition.
    pub fn from_snapshot(bytes: Vec<u8>) -> Result<Self> {
        Ok(Index::from_snapshot(bytes)?.into())
    }

    /// Restore with bounded parallelism into one partition.
    pub fn from_snapshot_with_workers(bytes: Vec<u8>, workers: usize) -> Result<Self> {
        Ok(Index::from_snapshot_with_workers(bytes, workers)?.into())
    }

    /// Restore and distribute the snapshot across the requested partitions.
    pub fn from_snapshot_sharded(bytes: Vec<u8>, workers: usize, shards: usize) -> Result<Self> {
        check_workers(shards)?;
        Self::partition(
            Index::from_snapshot_with_workers(bytes, workers)?,
            shards,
            workers,
        )
    }

    /// Open a trusted snapshot file as a single partition.
    pub fn open_snapshot(path: impl AsRef<std::path::Path>, workers: usize) -> Result<Self> {
        Ok(Index::open_snapshot(path, workers)?.into())
    }

    /// Count all rows in a consistent view.
    pub fn len(&self) -> Result<usize> {
        Ok(self.read()?.len())
    }

    /// Test whether a consistent view has no rows.
    pub fn is_empty(&self) -> Result<bool> {
        Ok(self.read()?.is_empty())
    }

    fn shard(&self, id: &str) -> usize {
        self.hash.hash_one(id) as usize % self.shards.len()
    }

    pub(crate) fn lock_all(&self) -> Result<Vec<RwLockWriteGuard<'_, Index>>> {
        self.shards.iter().map(Shard::write).collect()
    }

    fn writer(&self, i: usize) -> Result<RwLockWriteGuard<'_, Index>> {
        let lock = &self.shards[i].index;
        let mut slow = false;
        let guard = acquire(
            || lock.try_write(),
            || {
                self.shards[i].waiting.fetch_add(1, Ordering::Relaxed);
                let start = std::time::Instant::now();
                let guard = lock.write();
                self.shards[i].waiting.fetch_sub(1, Ordering::Relaxed);
                if start.elapsed() >= std::time::Duration::from_micros(80) {
                    slow = true;
                }
                guard
            },
        );
        self.cache.observe(slow);
        guard
    }

    fn commit(&self, part: &mut Index, change: crate::index::Prepared<'_>) -> bool {
        if let Some(log) = &mut part.journal {
            log.record(&change);
            self.cache.changed();
        }
        part.apply(change)
    }

    /// Parse and validate outside the lock. Writers to other shards can proceed.
    pub fn insert(&self, id: &str, json: &str) -> Result<bool> {
        let change = Change::Put(id, json).prepare(&self.schema)?;
        let mut shard = self.writer(self.shard(id))?;
        shard.check_size(1)?;
        Ok(self.commit(&mut shard, change))
    }

    /// Remove the document and its secondary keys. Return true if it existed.
    pub fn remove(&self, id: &str) -> Result<bool> {
        let mut shard = self.writer(self.shard(id))?;
        Ok(self.commit(&mut shard, crate::index::Prepared::Remove(id)))
    }

    /// A point read takes just one lock. The owned result can outlive that lock.
    pub fn get(&self, id: &str) -> Result<Option<String>> {
        let shard = self.shards[self.shard(id)].read()?;
        Ok(shard.get(id).map(|hit| hit.json.to_owned()))
    }

    /// Acquire a consistent view across partitions. A writer may wait for this
    /// guard, so finish the read before I/O, awaiting or re-entering the index.
    pub fn read(&self) -> Result<Read<'_>> {
        if self.cache.enabled() {
            return Ok(Read {
                guards: Guards::Published(self.mirrored()?),
                hash: &self.hash,
            });
        }
        if let [shard] = self.shards.as_ref() {
            return Ok(Read {
                guards: Guards::Single(shard.read()?),
                hash: &self.hash,
            });
        }
        let mut guards = Vec::with_capacity(self.shards.len());
        for shard in &self.shards {
            guards.push(shard.read()?);
        }
        Ok(Read {
            guards: Guards::Direct(guards),
            hash: &self.hash,
        })
    }

    /// Repack live rows and rebuild search accelerators one shard at a time.
    /// Writers on other shards can proceed. A later error leaves earlier
    /// shards compacted and preserves every document. Drop read guards first.
    pub fn compact(&self) -> Result<()> {
        self.release_mirror()?;
        for shard in &self.shards {
            shard.write()?.compact()?;
        }
        Ok(())
    }

    /// All changed partitions remain locked until every operation has applied.
    pub fn batch(&self, changes: &[Change<'_>]) -> Result<()> {
        // A small batch should only allocate for the operations and touched
        // shards. Stable sorting preserves caller order for every key.
        let mut pending = Vec::with_capacity(changes.len());
        for change in changes {
            pending.push((self.shard(change.key()), change.prepare(&self.schema)?));
        }
        pending.sort_by_key(|(shard, _)| *shard);
        let mut locked = Vec::with_capacity(pending.len().min(self.shards.len()));
        for group in pending.chunk_by(|a, b| a.0 == b.0) {
            let guard = self.writer(group[0].0)?;
            guard.check_size(group.len())?;
            locked.push((guard, group.len()));
        }
        let mut pending = pending.into_iter();
        for (guard, count) in &mut locked {
            for (_, change) in pending.by_ref().take(*count) {
                self.commit(guard, change);
            }
        }
        Ok(())
    }
}

impl Read<'_> {
    /// List the named composite orders in this view.
    pub fn indexes(&self) -> Vec<crate::IndexDefinition> {
        self.guards[0].indexes()
    }

    /// Build positional postings for this view without reacquiring locks.
    pub fn prepare_full_text(&self, path: &str) -> Result<()> {
        self.guards
            .iter()
            .try_for_each(|part| part.prepare_full_text(path))
    }

    /// Encode this exact view without reacquiring any shard locks.
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        let parts: Vec<_> = self.guards.iter().collect();
        crate::snapshot::encode(&parts)
    }

    /// Start a query over all partitions in this view.
    pub fn query<'q>(&self) -> Query<'_, 'q> {
        if self.guards.len() == 1 {
            self.guards[0].query()
        } else {
            Query::shared(&self.guards)
        }
    }
    /// Return the number of distinct IDs in this view.
    pub fn len(&self) -> usize {
        self.guards.iter().map(|s| s.len()).sum()
    }
    /// Return true if all partitions are empty.
    pub fn is_empty(&self) -> bool {
        self.guards.iter().all(|s| s.is_empty())
    }
    /// Borrow one document without reacquiring any shard locks.
    pub fn get(&self, id: &str) -> Option<super::Hit<'_>> {
        self.guards[self.hash.hash_one(id) as usize % self.guards.len()].get(id)
    }
}

impl std::fmt::Debug for SharedIndex {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SharedIndex")
            .field("shards", &self.shards.len())
            .field("fields", &self.schema.names)
            .finish_non_exhaustive()
    }
}
impl std::fmt::Debug for Read<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Read")
            .field("shards", &self.guards.len())
            .field("len", &self.len())
            .finish_non_exhaustive()
    }
}
