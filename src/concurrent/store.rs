//! [`ConcurrentIndex`] — 16-way write-striped LSM-Tree JSON index with
//! linearizable MVCC snapshots, epoch-scoped MVCC metadata reclamation on
//! `compact()`, automatic L0 compaction, schema-leak-free atomic `update_raw`,
//! deadlock-free linearizable `with_doc_raw`, and linearizable `delete()`.

use std::path::Path;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Mutex, RwLock};

use crate::error::{Error, Result};
use crate::format::FieldType;
use crate::memtable::{CompositeIndexSpec, MemTableFieldSpec};
use crate::Index;

use super::builder::{ConcurrentIndexBuilder, build_initial_sstable};
use super::mvcc::{
    ACTIVE_SHARDS, ActiveStripes, DEFAULT_FLUSH_THRESHOLD_BYTES,
    DEFAULT_FLUSH_THRESHOLD_DOCS, DeleteWait, IdMap, MvccTables,
    PaddedAtomicU64, PaddedMutex, PaddedVersionShard, PaddedWriteStripe, SstSegment, UNBORN_SEQ,
    VERSION_SHARDS, Version, current_shard_index, current_stripe_index, field_type_from_atomic,
    field_type_to_tag, is_doc_visible_at, lookup_doc_raw_in_version, lookup_doc_str_in_version,
    pack_route,
};
use super::snapshot::Snapshot;

/// Multi-concurrent, zero-`unsafe`, pure-`std` **LSM-Tree** JSON index.
///
/// Combines [`ACTIVE_SHARDS`] (16) cache-line-padded write-striped `MemTable`s,
/// optional frozen immutable `MemTable`s, and immutable flat SSTable [`Index`]
/// segments under linearizable MVCC [`Snapshot`]s with epoch-scoped metadata
/// reclamation on [`ConcurrentIndex::compact`].
#[derive(Debug)]
pub struct ConcurrentIndex {
    pub(super) field_specs: Arc<Vec<MemTableFieldSpec>>,
    pub(super) field_names: Arc<Vec<String>>,
    pub(super) composite_specs: Arc<Vec<CompositeIndexSpec>>,
    pub(super) fulltext_fields: Arc<Vec<String>>,
    field_types: Vec<AtomicU8>,
    pub(super) flush_threshold_docs: usize,
    pub(super) flush_threshold_bytes: usize,

    // Cache-line-padded reader version shards (each holds a private Arc<Version>).
    version_shards: Box<[PaddedVersionShard]>,
    // Seqlock epoch bumped around every structural version publication.
    version_epoch: PaddedAtomicU64,
    // Monotonic MVCC visibility sequence published after commits.
    pub(super) visible_seq: PaddedAtomicU64,
    // Monotonic global document ID allocator.
    pub(super) next_doc_id: PaddedAtomicU64,
    // Monotonic segment ID allocator (1 reserved for initial base SSTable).
    next_seg_id: AtomicU64,

    // Cache-line-padded per-stripe write locks + tiny leaf commit mutex.
    pub(super) write_stripes: Box<[PaddedWriteStripe]>,
    pub(super) commit_mu: PaddedMutex<()>,
    // Guards epoch-scoped `MvccTables` handoff during `compact()` Phase 3:
    // read-locked only by `delete()` / `update_raw()`, NEVER by readers!
    pub(super) mvcc_swap_rw: RwLock<()>,
    // Serializes structural version transitions (`flush`, `compact`, `insert_batch_json`).
    pub(super) structural_mu: Mutex<()>,
    pub(super) flush_in_progress: AtomicBool,
}

impl ConcurrentIndex {
    /// Returns a new [`ConcurrentIndexBuilder`].
    #[inline]
    pub fn builder() -> ConcurrentIndexBuilder {
        ConcurrentIndexBuilder::new()
    }

    /// Convenience constructor bulk-loading raw JSON bytes straight into an L0
    /// SSTable with automatic type inference for `fields`.
    pub fn from_json<I, S>(fields: I, raw_bytes: &[u8]) -> Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::builder()
            .fields(paths_into_vec(fields))
            .from_json(raw_bytes)
    }

    /// Wraps an existing immutable flat SSTable [`Index`] for live concurrent
    /// inserts, updates, deletes, flushes, and compactions.
    pub fn from_index(index: Index) -> Self {
        let specs: Vec<MemTableFieldSpec> = index
            .field_names()
            .into_iter()
            .map(MemTableFieldSpec::auto)
            .collect();
        let (composites, fulltexts) = {
            let view = index.view();
            let comps: Vec<CompositeIndexSpec> = view
                .composite_names()
                .into_iter()
                .filter_map(|name| {
                    let ct = view.composite_table(name)?;
                    Some(CompositeIndexSpec {
                        name: name.to_owned(),
                        fields: ct.fields().into_iter().map(str::to_owned).collect(),
                    })
                })
                .collect();
            let fts: Vec<String> = view
                .fulltext_fields()
                .into_iter()
                .map(str::to_owned)
                .collect();
            (comps, fts)
        };
        Self::from_parts(
            specs,
            composites,
            fulltexts,
            Some(index),
            DEFAULT_FLUSH_THRESHOLD_DOCS,
            DEFAULT_FLUSH_THRESHOLD_BYTES,
        )
        .expect("existing Index always has valid unique field names")
    }

    pub(super) fn from_parts(
        field_specs: Vec<MemTableFieldSpec>,
        composite_specs: Vec<CompositeIndexSpec>,
        fulltext_fields: Vec<String>,
        initial_index: Option<Index>,
        flush_threshold_docs: usize,
        flush_threshold_bytes: usize,
    ) -> Result<Self> {
        let field_names: Vec<String> = field_specs.iter().map(|s| s.path.clone()).collect();
        let field_types: Vec<AtomicU8> = field_specs
            .iter()
            .map(|spec| {
                let tag = spec
                    .explicit_type
                    .or_else(|| {
                        initial_index.as_ref().and_then(|idx| {
                            let view = idx.view();
                            let t = view.field_table(&spec.path)?;
                            if t.is_empty() {
                                None
                            } else {
                                Some(t.field_type())
                            }
                        })
                    })
                    .map(field_type_to_tag)
                    .unwrap_or(0);
                AtomicU8::new(tag)
            })
            .collect();

        let (initial_base_len, sstables) = match initial_index {
            Some(idx) if idx.doc_count() > 0 => {
                let n = idx.doc_count() as u64;
                let seg = SstSegment {
                    seg_id: 1,
                    index: Arc::new(idx),
                    id_map: IdMap::Contiguous(0),
                    max_birth_seq: 0,
                };
                (n, vec![seg])
            }
            _ => (0, Vec::new()),
        };

        let mut seg_counter = 2u64;
        let active = Arc::new(ActiveStripes::with_extras(
            &field_specs,
            &composite_specs,
            &fulltext_fields,
            &mut || {
                let id = seg_counter;
                seg_counter += 1;
                id
            },
        )?);

        let mvcc = Arc::new(MvccTables::new_initial(initial_base_len));
        let field_specs_arc = Arc::new(field_specs);
        let field_names_arc = Arc::new(field_names);
        let composite_specs_arc = Arc::new(composite_specs);
        let fulltext_fields_arc = Arc::new(fulltext_fields);

        let mut shards = Vec::with_capacity(VERSION_SHARDS);
        for _ in 0..VERSION_SHARDS {
            shards.push(PaddedVersionShard::new(Arc::new(Version {
                active: Arc::clone(&active),
                frozen: Vec::new(),
                sstables: sstables.clone(),
                mvcc: Arc::clone(&mvcc),
                field_specs: Arc::clone(&field_specs_arc),
                field_names: Arc::clone(&field_names_arc),
                composite_specs: Arc::clone(&composite_specs_arc),
                fulltext_fields: Arc::clone(&fulltext_fields_arc),
            })));
        }

        let mut write_stripes = Vec::with_capacity(ACTIVE_SHARDS);
        for _ in 0..ACTIVE_SHARDS {
            write_stripes.push(PaddedWriteStripe::new());
        }

        Ok(Self {
            field_specs: field_specs_arc,
            field_names: field_names_arc,
            composite_specs: composite_specs_arc,
            fulltext_fields: fulltext_fields_arc,
            field_types,
            flush_threshold_docs,
            flush_threshold_bytes,
            version_shards: shards.into_boxed_slice(),
            version_epoch: PaddedAtomicU64::new(0),
            visible_seq: PaddedAtomicU64::new(0),
            next_doc_id: PaddedAtomicU64::new(initial_base_len),
            next_seg_id: AtomicU64::new(seg_counter),
            write_stripes: write_stripes.into_boxed_slice(),
            commit_mu: PaddedMutex::new(()),
            mvcc_swap_rw: RwLock::new(()),
            structural_mu: Mutex::new(()),
            flush_in_progress: AtomicBool::new(false),
        })
    }

    #[inline]
    pub(super) fn alloc_seg_id(&self) -> u64 {
        self.next_seg_id.fetch_add(1, AtomicOrdering::Relaxed)
    }

    /// Publishes a new structural `Version` across all 64 reader shards using
    /// the even/odd `version_epoch` seqlock protocol. Must be called under `structural_mu`.
    pub(super) fn publish_version(&self, new_ver: Version) {
        self.version_epoch.0.fetch_add(1, AtomicOrdering::Release);
        for shard in self.version_shards.iter() {
            let private_copy = Arc::new(Version {
                active: Arc::clone(&new_ver.active),
                frozen: new_ver.frozen.clone(),
                sstables: new_ver.sstables.clone(),
                mvcc: Arc::clone(&new_ver.mvcc),
                field_specs: Arc::clone(&new_ver.field_specs),
                field_names: Arc::clone(&new_ver.field_names),
                composite_specs: Arc::clone(&new_ver.composite_specs),
                fulltext_fields: Arc::clone(&new_ver.fulltext_fields),
            });
            let mut guard = shard.lock.write().unwrap_or_else(|e| e.into_inner());
            *guard = private_copy;
        }
        self.version_epoch.0.fetch_add(1, AtomicOrdering::Release);
    }

    #[inline]
    fn load_consistent_version_and_seq(&self) -> (Arc<Version>, u64) {
        let shard = &self.version_shards[current_shard_index()];
        loop {
            let e1 = self.version_epoch.0.load(AtomicOrdering::Acquire);
            if !e1.is_multiple_of(2) {
                std::hint::spin_loop();
                continue;
            }
            let ver = {
                let guard = shard.lock.read().unwrap_or_else(|e| e.into_inner());
                Arc::clone(&guard)
            };
            let snap_seq = self.visible_seq.0.load(AtomicOrdering::Acquire);
            let e2 = self.version_epoch.0.load(AtomicOrdering::Acquire);
            if e1 == e2 {
                return (ver, snap_seq);
            }
            std::hint::spin_loop();
        }
    }

    #[inline]
    pub(super) fn clone_current_version(&self) -> Arc<Version> {
        let shard = &self.version_shards[current_shard_index()];
        let guard = shard.lock.read().unwrap_or_else(|e| e.into_inner());
        Arc::clone(&guard)
    }

    #[inline]
    fn update_observed_field_types(&self, mem: &crate::memtable::MemTable) {
        for (i, name) in self.field_names.iter().enumerate() {
            let cur = self.field_types[i].load(AtomicOrdering::Relaxed);
            if cur >= 2 {
                continue;
            }
            if let Some(ft) = mem.field_type(name) {
                let new_tag = field_type_to_tag(ft);
                if cur == 0 || (cur == 1 && new_tag == 2) {
                    self.field_types[i].store(new_tag, AtomicOrdering::Release);
                }
            }
        }
    }

    // ------------------------------------------------------------------------
    // MVCC Snapshots, Introspection & Linearizable Point Gets
    // ------------------------------------------------------------------------

    /// Captures a linearizable, lock-free-readable MVCC [`Snapshot`].
    #[inline]
    pub fn snapshot(&self) -> Snapshot {
        let (version, snap_seq) = self.load_consistent_version_and_seq();
        Snapshot { version, snap_seq }
    }

    /// Returns the registered indexed field names in schema order.
    pub fn field_names(&self) -> Vec<&str> {
        self.field_names.iter().map(String::as_str).collect()
    }

    /// Returns the names of all registered composite multi-column indexes.
    pub fn composite_index_names(&self) -> Vec<&str> {
        self.composite_specs
            .iter()
            .map(|c| c.name.as_str())
            .collect()
    }

    /// Returns the names of all registered full-text search fields.
    pub fn fulltext_fields(&self) -> Vec<&str> {
        self.fulltext_fields.iter().map(String::as_str).collect()
    }

    /// Returns the inferred or explicit [`FieldType`] of `field`, if known.
    pub fn field_type(&self, field: &str) -> Option<FieldType> {
        let idx = self.field_names.iter().position(|n| n == field)?;
        field_type_from_atomic(&self.field_types[idx])
    }

    /// Returns `true` if any live or flushed segment indexes `field` as a
    /// multi-valued JSON array column.
    pub fn field_is_multivalue(&self, field: &str) -> bool {
        let ver = self.clone_current_version();
        ver.sstables
            .iter()
            .any(|s| s.index.field_is_multivalue(field))
            || ver
                .frozen
                .iter()
                .any(|m| m.table.field_is_multivalue(field))
            || ver
                .active
                .stripes
                .iter()
                .any(|m| m.table.field_is_multivalue(field))
    }

    /// Returns the exact count of currently visible (live) documents.
    #[inline]
    pub fn doc_count(&self) -> usize {
        self.snapshot().doc_count()
    }

    /// Returns the number of active tombstones in the current MVCC epoch
    /// (resets to `0` after [`ConcurrentIndex::compact`] reclaims them).
    #[inline]
    pub fn deleted_count(&self) -> u64 {
        self.clone_current_version().mvcc.deleted_count()
    }

    /// Returns the current number of immutable SSTable segments.
    #[inline]
    pub fn sstable_count(&self) -> usize {
        self.clone_current_version().sstables.len()
    }

    /// Returns the current number of frozen `MemTable`s awaiting flush.
    #[inline]
    pub fn frozen_memtable_count(&self) -> usize {
        self.clone_current_version().frozen.len()
    }

    /// Returns the total documents currently buffered across all active stripes.
    pub fn active_memtable_docs(&self) -> u32 {
        let ver = self.clone_current_version();
        let mut total = 0u32;
        ver.active.for_each_non_empty(|_, seg| {
            total = total.saturating_add(seg.table.doc_count());
        });
        total
    }

    /// Returns the approximate total bytes currently buffered across all active stripes.
    pub fn active_memtable_bytes(&self) -> usize {
        let ver = self.clone_current_version();
        let mut total = 0usize;
        ver.active.for_each_non_empty(|_, seg| {
            total = total.saturating_add(seg.table.approx_bytes());
        });
        total
    }

    /// Linearizable, zero-allocation, deadlock-free point lookup invoking `f`
    /// with the raw JSON byte slice of `doc_id`.
    #[inline]
    pub fn with_doc_raw<R>(&self, doc_id: u64, f: impl FnOnce(&[u8]) -> R) -> Option<R> {
        let ver = self.clone_current_version();
        if ver.mvcc.is_clean_contiguous_base(doc_id)
            && !ver.mvcc.base_has_deletes()
            && let Some(raw) = lookup_doc_raw_in_version(&ver, doc_id)
        {
            return Some(f(raw));
        }
        drop(ver);
        let (ver, snap_seq) = self.load_consistent_version_and_seq();
        if !is_doc_visible_at(&ver, doc_id, snap_seq) {
            return None;
        }
        let raw = lookup_doc_raw_in_version(&ver, doc_id)?;
        Some(f(raw))
    }

    /// Linearizable, zero-allocation, deadlock-free UTF-8 point lookup.
    #[inline]
    pub fn with_doc_str<R>(&self, doc_id: u64, f: impl FnOnce(&str) -> R) -> Option<R> {
        let ver = self.clone_current_version();
        if ver.mvcc.is_clean_contiguous_base(doc_id)
            && !ver.mvcc.base_has_deletes()
            && let Some(s) = lookup_doc_str_in_version(&ver, doc_id)
        {
            return Some(f(s));
        }
        drop(ver);
        let (ver, snap_seq) = self.load_consistent_version_and_seq();
        if !is_doc_visible_at(&ver, doc_id, snap_seq) {
            return None;
        }
        let s = lookup_doc_str_in_version(&ver, doc_id)?;
        Some(f(s))
    }

    /// Returns an owned copy of the raw JSON bytes of `doc_id` if currently visible.
    #[inline]
    pub fn doc_raw(&self, doc_id: u64) -> Option<Vec<u8>> {
        self.with_doc_raw(doc_id, <[u8]>::to_vec)
    }

    /// Alias for [`ConcurrentIndex::doc_raw`].
    #[inline]
    pub fn get_raw(&self, doc_id: u64) -> Option<Vec<u8>> {
        self.doc_raw(doc_id)
    }

    /// Returns an owned copy of the UTF-8 JSON string of `doc_id` if currently visible.
    #[inline]
    pub fn doc_str(&self, doc_id: u64) -> Option<String> {
        self.with_doc_str(doc_id, str::to_owned)
    }

    // ------------------------------------------------------------------------
    // Multi-Concurrent Writes, Schema-Safe Atomic Updates & Linearizable Deletes
    // ------------------------------------------------------------------------

    /// Inserts one raw JSON object byte slice into this thread's write stripe
    /// and atomically publishes it at a new MVCC sequence.
    pub fn insert_raw(&self, json_bytes: &[u8]) -> Result<u64> {
        let stripe_idx = current_stripe_index();
        let (gid, needs_flush) = {
            let _stripe_guard = self.write_stripes[stripe_idx]
                .lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let ver = self.clone_current_version();
            let seg = &ver.active.stripes[stripe_idx];

            let local_id = seg.table.insert_raw(json_bytes)?;
            let gid = self.next_doc_id.0.fetch_add(1, AtomicOrdering::AcqRel);
            seg.global_ids.set(local_id, gid);
            ver.active.mark_non_empty(stripe_idx);
            ver.mvcc.set_route(
                gid,
                pack_route(false, stripe_idx as u8, seg.seg_id, local_id),
            );
            self.update_observed_field_types(&seg.table);

            {
                let _c = self.commit_mu.0.lock().unwrap_or_else(|e| e.into_inner());
                let seq = self.visible_seq.0.load(AtomicOrdering::Relaxed) + 1;
                ver.mvcc.set_birth_committed(gid, seq);
                self.visible_seq.0.store(seq, AtomicOrdering::Release);
            }

            let needs = self.should_auto_flush_sampled(&ver, seg, local_id);
            (gid, needs)
        };

        if needs_flush {
            self.try_auto_flush();
        }
        Ok(gid)
    }

    /// Convenience wrapper around [`ConcurrentIndex::insert_raw`] accepting a `&str`.
    #[inline]
    pub fn insert_str(&self, json: &str) -> Result<u64> {
        self.insert_raw(json.as_bytes())
    }

    /// Atomically validates and inserts a batch of raw JSON objects.
    pub fn insert_batch_raw(&self, docs: &[&[u8]]) -> Result<Vec<u64>> {
        if docs.is_empty() {
            return Ok(Vec::new());
        }
        let stripe_idx = current_stripe_index();
        let (gids, needs_flush) = {
            let _stripe_guard = self.write_stripes[stripe_idx]
                .lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let ver = self.clone_current_version();
            let seg = &ver.active.stripes[stripe_idx];

            let local_ids = seg.table.insert_batch_raw_atomic(docs)?;
            let count = local_ids.len() as u64;
            let base_gid = self.next_doc_id.0.fetch_add(count, AtomicOrdering::AcqRel);
            let mut gids = Vec::with_capacity(local_ids.len());

            for (offset, &local_id) in local_ids.iter().enumerate() {
                let gid = base_gid + offset as u64;
                seg.global_ids.set(local_id, gid);
                ver.mvcc.set_route(
                    gid,
                    pack_route(false, stripe_idx as u8, seg.seg_id, local_id),
                );
                gids.push(gid);
            }
            ver.active.mark_non_empty(stripe_idx);
            self.update_observed_field_types(&seg.table);

            {
                let _c = self.commit_mu.0.lock().unwrap_or_else(|e| e.into_inner());
                let seq = self.visible_seq.0.load(AtomicOrdering::Relaxed) + 1;
                for &gid in &gids {
                    ver.mvcc.set_birth_committed(gid, seq);
                }
                self.visible_seq.0.store(seq, AtomicOrdering::Release);
            }

            let last_local = *local_ids.last().unwrap_or(&0);
            let needs = self.should_auto_flush_sampled(&ver, seg, last_local);
            (gids, needs)
        };

        if needs_flush {
            self.try_auto_flush();
        }
        Ok(gids)
    }

    /// Convenience wrapper around [`ConcurrentIndex::insert_batch_raw`] for `&[&str]`.
    pub fn insert_batch_str(&self, docs: &[&str]) -> Result<Vec<u64>> {
        let byte_slices: Vec<&[u8]> = docs.iter().map(|s| s.as_bytes()).collect();
        self.insert_batch_raw(&byte_slices)
    }

    /// Parallel bulk JSON ingest (JSON array `[...]` or NDJSON) compiled directly
    /// into an immutable SSTable segment and atomically published.
    pub fn insert_batch_json(&self, raw_json_bytes: &[u8]) -> Result<Vec<u64>> {
        let idx = build_initial_sstable(
            &self.field_specs,
            &self.composite_specs,
            &self.fulltext_fields,
            raw_json_bytes,
        )?;
        let n = idx.doc_count();
        if n == 0 {
            return Ok(Vec::new());
        }

        for (i, name) in self.field_names.iter().enumerate() {
            if let Some(table) = idx.view().field_table(name)
                && !table.is_empty()
            {
                let new_tag = field_type_to_tag(table.field_type());
                let cur = self.field_types[i].load(AtomicOrdering::Acquire);
                if cur == 0 || (cur == 1 && new_tag == 2) {
                    self.field_types[i].store(new_tag, AtomicOrdering::Release);
                }
            }
        }

        let _struct_guard = self
            .structural_mu
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let seg_id = self.alloc_seg_id();
        let base_gid = self
            .next_doc_id
            .0
            .fetch_add(n as u64, AtomicOrdering::AcqRel);

        let cur = self.clone_current_version();
        for local_id in 0..n {
            let gid = base_gid + local_id as u64;
            cur.mvcc
                .set_route(gid, pack_route(true, 0x7F, seg_id, local_id));
        }

        let mut sstables = cur.sstables.clone();
        sstables.push(SstSegment {
            seg_id,
            index: Arc::new(idx),
            id_map: IdMap::Contiguous(base_gid),
            max_birth_seq: u64::MAX,
        });
        self.publish_version(Version {
            active: Arc::clone(&cur.active),
            frozen: cur.frozen.clone(),
            sstables,
            mvcc: Arc::clone(&cur.mvcc),
            field_specs: Arc::clone(&self.field_specs),
            field_names: Arc::clone(&self.field_names),
            composite_specs: Arc::clone(&self.composite_specs),
            fulltext_fields: Arc::clone(&self.fulltext_fields),
        });

        {
            let _c = self.commit_mu.0.lock().unwrap_or_else(|e| e.into_inner());
            let seq = self.visible_seq.0.load(AtomicOrdering::Relaxed) + 1;
            for offset in 0..n as u64 {
                cur.mvcc.set_birth_committed(base_gid + offset, seq);
            }
            self.visible_seq.0.store(seq, AtomicOrdering::Release);
        }

        Ok((base_gid..base_gid + n as u64).collect())
    }

    /// Atomically replaces `doc_id` with `new_json_bytes` at a single MVCC
    /// commit sequence — zero duplicate reads, zero missing gaps, and **zero
    /// schema/memtable mutation** if `doc_id` was already deleted or invalid!
    pub fn update_raw(&self, doc_id: u64, new_json_bytes: &[u8]) -> Result<u64> {
        let stripe_idx = current_stripe_index();
        let (new_gid, needs_flush) = {
            let _swap_guard = self.mvcc_swap_rw.read().unwrap_or_else(|e| e.into_inner());
            let _stripe_guard = self.write_stripes[stripe_idx]
                .lock
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            let ver = self.clone_current_version();
            let seg = &ver.active.stripes[stripe_idx];

            // 1. Pure pre-validation (strict RFC 8259 + schema compatibility)
            //    with ZERO MemTable or field-type mutation!
            seg.table.validate_insert_raw(new_json_bytes)?;

            // 2. Verify `doc_id` is committed and claim `DELETE_PENDING` BEFORE
            //    mutating any `MemTable` or inferred field type!
            let birth = ver.mvcc.birth_seq(doc_id);
            let cur_vis = self.visible_seq.0.load(AtomicOrdering::Acquire);
            if birth == UNBORN_SEQ || birth > cur_vis {
                return Err(Error::InvalidQuery(format!(
                    "cannot update non-existent doc_id {doc_id}"
                )));
            }

            loop {
                if ver.mvcc.try_claim_delete(doc_id) {
                    break;
                }
                match ver.mvcc.wait_for_delete_settled(doc_id, &self.visible_seq.0) {
                    DeleteWait::Committed => {
                        return Err(Error::InvalidQuery(format!(
                            "doc_id {doc_id} was already deleted"
                        )));
                    }
                    DeleteWait::Released => continue,
                }
            }

            // 3. Insert replacement into `MemTable`; release claim on any error.
            let local_id = match seg.table.insert_raw(new_json_bytes) {
                Ok(lid) => lid,
                Err(err) => {
                    ver.mvcc.release_delete_claim(doc_id);
                    return Err(err);
                }
            };

            let new_gid = self.next_doc_id.0.fetch_add(1, AtomicOrdering::AcqRel);
            seg.global_ids.set(local_id, new_gid);
            ver.active.mark_non_empty(stripe_idx);
            ver.mvcc.set_route(
                new_gid,
                pack_route(false, stripe_idx as u8, seg.seg_id, local_id),
            );
            self.update_observed_field_types(&seg.table);

            // 4. Atomic leaf commit: BOTH birth(new_gid) AND delete(doc_id) share `seq`.
            {
                let _c = self.commit_mu.0.lock().unwrap_or_else(|e| e.into_inner());
                let seq = self.visible_seq.0.load(AtomicOrdering::Relaxed) + 1;
                ver.mvcc.set_birth_committed(new_gid, seq);
                ver.mvcc.set_delete_committed(doc_id, seq);
                self.visible_seq.0.store(seq, AtomicOrdering::Release);
            }

            let needs = self.should_auto_flush_sampled(&ver, seg, local_id);
            (new_gid, needs)
        };

        if needs_flush {
            self.try_auto_flush();
        }
        Ok(new_gid)
    }

    /// Convenience wrapper around [`ConcurrentIndex::update_raw`] accepting a `&str`.
    #[inline]
    pub fn update_str(&self, doc_id: u64, new_json: &str) -> Result<u64> {
        self.update_raw(doc_id, new_json.as_bytes())
    }

    /// Linearizable MVCC deletion of `doc_id`.
    ///
    /// Returns `true` for the single winning thread, and `false` if `doc_id`
    /// does not exist or was already deleted (spinning until the winner's delete
    /// is visible before returning `false`).
    pub fn delete(&self, doc_id: u64) -> bool {
        let _swap_guard = self.mvcc_swap_rw.read().unwrap_or_else(|e| e.into_inner());
        let ver = self.clone_current_version();
        let birth = ver.mvcc.birth_seq(doc_id);
        let cur_vis = self.visible_seq.0.load(AtomicOrdering::Acquire);
        if birth == UNBORN_SEQ || birth > cur_vis {
            return false;
        }
        loop {
            if ver.mvcc.try_claim_delete(doc_id) {
                let _c = self.commit_mu.0.lock().unwrap_or_else(|e| e.into_inner());
                let seq = self.visible_seq.0.load(AtomicOrdering::Relaxed) + 1;
                ver.mvcc.set_delete_committed(doc_id, seq);
                self.visible_seq.0.store(seq, AtomicOrdering::Release);
                return true;
            }
            match ver.mvcc.wait_for_delete_settled(doc_id, &self.visible_seq.0) {
                DeleteWait::Committed => return false,
                DeleteWait::Released => continue,
            }
        }
    }

    /// Exports the current live state as a single immutable flat SSTable [`Index`].
    pub fn to_index(&self) -> Result<Index> {
        let snap = self.snapshot();
        snap.to_index()
    }

    /// Exports and streams the current live state to `path` as an SSTable file.
    pub fn save(&self, path: impl AsRef<Path>) -> Result<()> {
        let index = self.to_index()?;
        index.save(path)
    }
}

fn paths_into_vec<I, S>(paths: I) -> Vec<String>
where
    I: IntoIterator<Item = S>,
    S: Into<String>,
{
    paths.into_iter().map(Into::into).collect()
}
