//! Open-addressed linear-probing hash map ([`FlatMap`]) and set ([`FlatSet`]) built directly on
//! `Vec` with no standard-library collection dependencies.
//!
//! # Open Addressing, Load Factor, and Linear Probing
//!
//! Rather than allocating linked-list buckets on the heap (separate chaining), [`FlatMap`] stores
//! all entries inline inside a single power-of-two `Vec<Option<Slot<K, V>>>` array:
//! - **Open addressing**: every key maps via `hash & (cap - 1)` to an initial home slot in the
//!   flat array.
//! - **Linear probing**: on a collision, lookup scans consecutive slots `(idx + 1) & mask` until
//!   either a matching key or an empty slot is found. Contiguous probing is highly cache-friendly
//!   because adjacent slots share the same CPU cache line.
//! - **Load factor (`<= 70%`)**: before `len + 1` exceeds `70%` of table capacity, the table
//!   doubles in size and re-inserts existing entries using their cached 64-bit hashes (no
//!   re-hashing). Keeping load <= 70% guarantees O(1) expected probe length (~1.5 probes).
//! - **Backward-shift deletion**: [`FlatMap::remove`] shifts subsequent displaced entries backward
//!   when their home slot precedes the vacated slot, eliminating tombstones and preventing
//!   probe-chain degradation under churn.

use std::borrow::Borrow;
use std::hash::{Hash, Hasher};

/// Minimum non-empty table capacity (always a power of two).
const MIN_CAPACITY: usize = 8;

/// Fast 64-bit mixing hasher (FNV-1a byte accumulation with SplitMix64/Murmur3 finalizer).
///
/// Self-contained 64-bit hasher built solely on `std::hash::Hasher`.
/// Integer writes (`write_u32`, `write_u64`, `write_usize`) mix directly in a few instructions
/// so sequential document IDs distribute uniformly without clustering.
#[derive(Debug, Clone, Copy)]
pub(crate) struct MixHasher(u64);

impl Default for MixHasher {
    #[inline]
    fn default() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }
}

impl MixHasher {
    /// Creates a new [`MixHasher`] initialized to the 64-bit FNV offset basis.
    #[inline]
    pub(crate) const fn new() -> Self {
        Self(0xcbf2_9ce4_8422_2325)
    }

    #[inline]
    fn mix_word(&mut self, word: u64) {
        let mut x = self.0 ^ word.wrapping_add(0x9e37_79b9_7f4a_7c15);
        x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        self.0 = x ^ (x >> 31);
    }
}

impl Hasher for MixHasher {
    #[inline]
    fn finish(&self) -> u64 {
        let mut x = self.0;
        x ^= x >> 33;
        x = x.wrapping_mul(0xff51_afd7_ed55_8ccd);
        x ^= x >> 33;
        x = x.wrapping_mul(0xc4ce_b9fe_1a85_ec53);
        x ^ (x >> 33)
    }

    #[inline]
    fn write(&mut self, bytes: &[u8]) {
        const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;
        let mut h = self.0;
        let (chunks, rem) = bytes.as_chunks::<8>();
        for &c in chunks {
            let w = u64::from_le_bytes(c);
            h ^= w;
            h = h.wrapping_mul(FNV_PRIME);
            h = h.rotate_left(13);
        }
        for &b in rem {
            h ^= u64::from(b);
            h = h.wrapping_mul(FNV_PRIME);
        }
        self.0 = h;
    }

    #[inline]
    fn write_u8(&mut self, i: u8) {
        self.mix_word(u64::from(i));
    }

    #[inline]
    fn write_u32(&mut self, i: u32) {
        self.mix_word(u64::from(i));
    }

    #[inline]
    fn write_u64(&mut self, i: u64) {
        self.mix_word(i);
    }

    #[inline]
    fn write_usize(&mut self, i: usize) {
        self.mix_word(i as u64);
    }

    #[inline]
    fn write_i64(&mut self, i: i64) {
        self.mix_word(i as u64);
    }
}

#[inline]
fn hash_key<Q: Hash + ?Sized>(key: &Q) -> u64 {
    let mut hasher = MixHasher::new();
    key.hash(&mut hasher);
    hasher.finish()
}

/// Computes the power-of-two table capacity needed to hold `expected` entries at `<= 70%` load.
#[inline]
fn capacity_for_len(expected: usize) -> usize {
    if expected == 0 {
        return 0;
    }
    // Need `cap * 7 / 10 >= expected` => `cap >= ceil(expected * 10 / 7)`.
    let min_slots = expected
        .saturating_mul(10)
        .saturating_add(6)
        / 7;
    min_slots.max(MIN_CAPACITY).next_power_of_two()
}

#[derive(Debug, Clone)]
struct Slot<K, V> {
    hash: u64,
    key: K,
    val: V,
}

/// Open-addressed linear-probing hash map with power-of-two capacity and `<= 70%` max load factor.
#[derive(Debug, Clone)]
pub(crate) struct FlatMap<K, V> {
    slots: Vec<Option<Slot<K, V>>>,
    len: usize,
}

impl<K, V> Default for FlatMap<K, V> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<K, V> FlatMap<K, V> {
    /// Creates an empty [`FlatMap`] without allocating heap memory.
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            slots: Vec::new(),
            len: 0,
        }
    }

    /// Creates an empty [`FlatMap`] pre-sized to hold at least `capacity` entries without rehashing.
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        let cap = capacity_for_len(capacity);
        let mut slots = Vec::with_capacity(cap);
        slots.resize_with(cap, || None);
        Self { slots, len: 0 }
    }

    /// Returns the number of key-value pairs in the map.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.len
    }

    /// Returns `true` if the map contains no entries.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Removes all entries while retaining the allocated backing table.
    pub(crate) fn clear(&mut self) {
        if self.len > 0 {
            for slot in &mut self.slots {
                *slot = None;
            }
            self.len = 0;
        }
    }

    /// Iterates over all `(&K, &V)` pairs in arbitrary table order.
    #[inline]
    pub(crate) fn iter(&self) -> impl Iterator<Item = (&K, &V)> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref().map(|slot| (&slot.key, &slot.val)))
    }

    /// Iterates mutably over all `(&K, &mut V)` pairs in arbitrary table order.
    #[inline]
    pub(crate) fn iter_mut(&mut self) -> impl Iterator<Item = (&K, &mut V)> {
        self.slots
            .iter_mut()
            .filter_map(|s| s.as_mut().map(|slot| (&slot.key, &mut slot.val)))
    }

    /// Iterates over all keys in arbitrary table order.
    #[inline]
    pub(crate) fn keys(&self) -> impl Iterator<Item = &K> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref().map(|slot| &slot.key))
    }

    /// Iterates over all values in arbitrary table order.
    #[inline]
    pub(crate) fn values(&self) -> impl Iterator<Item = &V> {
        self.slots
            .iter()
            .filter_map(|s| s.as_ref().map(|slot| &slot.val))
    }

    /// Iterates mutably over all values in arbitrary table order.
    #[inline]
    pub(crate) fn values_mut(&mut self) -> impl Iterator<Item = &mut V> {
        self.slots
            .iter_mut()
            .filter_map(|s| s.as_mut().map(|slot| &mut slot.val))
    }
}

impl<K: Hash + Eq, V> FlatMap<K, V> {
    /// Ensures at least one additional entry can be inserted without exceeding the 70% load factor.
    #[inline]
    fn ensure_capacity(&mut self) {
        let cap = self.slots.len();
        if cap == 0 {
            self.rehash(MIN_CAPACITY);
        } else if (self.len + 1) * 10 > cap * 7 {
            self.rehash(cap.saturating_mul(2));
        }
    }

    fn rehash(&mut self, new_cap: usize) {
        let mut new_slots: Vec<Option<Slot<K, V>>> = Vec::with_capacity(new_cap);
        new_slots.resize_with(new_cap, || None);
        let mask = new_cap - 1;

        for slot in self.slots.drain(..).flatten() {
            let mut idx = (slot.hash as usize) & mask;
            while new_slots[idx].is_some() {
                idx = (idx + 1) & mask;
            }
            new_slots[idx] = Some(slot);
        }

        self.slots = new_slots;
    }

    /// Finds the index of `key` if present, or the first empty slot along its probe chain.
    #[inline]
    fn find_slot<Q: Hash + Eq + ?Sized>(&self, hash: u64, key: &Q) -> (usize, bool)
    where
        K: Borrow<Q>,
    {
        let mask = self.slots.len() - 1;
        let mut idx = (hash as usize) & mask;
        loop {
            match &self.slots[idx] {
                None => return (idx, false),
                Some(slot) if slot.hash == hash && slot.key.borrow() == key => return (idx, true),
                Some(_) => idx = (idx + 1) & mask,
            }
        }
    }

    /// Inserts a key-value pair, returning the previous value if the key was already present.
    pub(crate) fn insert(&mut self, key: K, value: V) -> Option<V> {
        self.ensure_capacity();
        let hash = hash_key(&key);
        let (idx, found) = self.find_slot(hash, &key);
        if found {
            let slot = self.slots[idx].as_mut().expect("occupied slot");
            Some(std::mem::replace(&mut slot.val, value))
        } else {
            self.slots[idx] = Some(Slot {
                hash,
                key,
                val: value,
            });
            self.len += 1;
            None
        }
    }

    /// Returns a shared reference to the value associated with `key`, if present.
    #[inline]
    pub(crate) fn get<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> Option<&V>
    where
        K: Borrow<Q>,
    {
        if self.len == 0 {
            return None;
        }
        let hash = hash_key(key);
        let (idx, found) = self.find_slot(hash, key);
        if found {
            self.slots[idx].as_ref().map(|s| &s.val)
        } else {
            None
        }
    }

    /// Returns a mutable reference to the value associated with `key`, if present.
    #[inline]
    pub(crate) fn get_mut<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> Option<&mut V>
    where
        K: Borrow<Q>,
    {
        if self.len == 0 {
            return None;
        }
        let hash = hash_key(key);
        let (idx, found) = self.find_slot(hash, key);
        if found {
            self.slots[idx].as_mut().map(|s| &mut s.val)
        } else {
            None
        }
    }

    /// Returns `true` if the map contains an entry for `key`.
    #[inline]
    pub(crate) fn contains_key<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        if self.len == 0 {
            return false;
        }
        let hash = hash_key(key);
        self.find_slot(hash, key).1
    }

    /// Removes `key` from the map using tombstone-free **backward-shift deletion**, returning its
    /// previous value if present.
    pub(crate) fn remove<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> Option<V>
    where
        K: Borrow<Q>,
    {
        if self.len == 0 {
            return None;
        }
        let hash = hash_key(key);
        let (mut hole, found) = self.find_slot(hash, key);
        if !found {
            return None;
        }

        let removed = self.slots[hole].take().expect("occupied slot").val;
        self.len -= 1;

        let mask = self.slots.len() - 1;
        let mut cur = (hole + 1) & mask;
        while let Some(slot) = self.slots[cur].as_ref() {
            let home = (slot.hash as usize) & mask;
            // Distance from `home` to `hole` vs `home` to `cur` modulo table size:
            // shift `cur` back into `hole` iff `hole` lies between `home` and `cur` inclusively.
            let dist_hole = hole.wrapping_sub(home) & mask;
            let dist_cur = cur.wrapping_sub(home) & mask;
            if dist_hole < dist_cur {
                self.slots[hole] = self.slots[cur].take();
                hole = cur;
            }
            cur = (cur + 1) & mask;
        }

        Some(removed)
    }

    /// Returns an [`Entry`] view for in-place lookup or insertion of `key`.
    pub(crate) fn entry(&mut self, key: K) -> Entry<'_, K, V> {
        self.ensure_capacity();
        let hash = hash_key(&key);
        let (idx, found) = self.find_slot(hash, &key);
        if found {
            Entry::Occupied(OccupiedEntry { map: self, idx })
        } else {
            Entry::Vacant(VacantEntry {
                map: self,
                idx,
                hash,
                key,
            })
        }
    }
}

impl<K, V> IntoIterator for FlatMap<K, V> {
    type Item = (K, V);
    type IntoIter = FlatMapIntoIter<K, V>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        FlatMapIntoIter {
            inner: self.slots.into_iter(),
        }
    }
}

/// Owning iterator over `(K, V)` entries in a [`FlatMap`].
pub(crate) struct FlatMapIntoIter<K, V> {
    inner: std::vec::IntoIter<Option<Slot<K, V>>>,
}

impl<K, V> Iterator for FlatMapIntoIter<K, V> {
    type Item = (K, V);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.inner
            .by_ref()
            .flatten()
            .next()
            .map(|slot| (slot.key, slot.val))
    }
}

impl<K: Hash + Eq, V> FromIterator<(K, V)> for FlatMap<K, V> {
    fn from_iter<T: IntoIterator<Item = (K, V)>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, _) = iter.size_hint();
        let mut map = Self::with_capacity(lower);
        for (k, v) in iter {
            map.insert(k, v);
        }
        map
    }
}

/// A view into a single entry in a [`FlatMap`], either occupied or vacant.
pub(crate) enum Entry<'a, K, V> {
    /// An existing entry matching the requested key.
    Occupied(OccupiedEntry<'a, K, V>),
    /// An empty slot ready to accept a newly inserted value.
    Vacant(VacantEntry<'a, K, V>),
}

/// A handle to an occupied slot in a [`FlatMap`].
pub(crate) struct OccupiedEntry<'a, K, V> {
    map: &'a mut FlatMap<K, V>,
    idx: usize,
}

/// A handle to a vacant slot in a [`FlatMap`].
pub(crate) struct VacantEntry<'a, K, V> {
    map: &'a mut FlatMap<K, V>,
    idx: usize,
    hash: u64,
    key: K,
}

impl<'a, K, V> OccupiedEntry<'a, K, V> {
    /// Returns a shared reference to the stored value.
    #[inline]
    pub(crate) fn get(&self) -> &V {
        &self.map.slots[self.idx].as_ref().expect("occupied slot").val
    }

    /// Returns a mutable reference to the stored value.
    #[inline]
    pub(crate) fn get_mut(&mut self) -> &mut V {
        &mut self.map.slots[self.idx].as_mut().expect("occupied slot").val
    }

    /// Converts the handle into a mutable reference tied to the map's lifetime.
    #[inline]
    pub(crate) fn into_mut(self) -> &'a mut V {
        &mut self.map.slots[self.idx].as_mut().expect("occupied slot").val
    }
}

impl<'a, K, V> VacantEntry<'a, K, V> {
    /// Inserts `value` into this vacant slot and returns a mutable reference to it.
    #[inline]
    pub(crate) fn insert(self, value: V) -> &'a mut V {
        self.map.slots[self.idx] = Some(Slot {
            hash: self.hash,
            key: self.key,
            val: value,
        });
        self.map.len += 1;
        &mut self.map.slots[self.idx].as_mut().expect("inserted slot").val
    }
}

impl<'a, K, V> Entry<'a, K, V> {
    /// Ensures a value is in the entry by inserting `default` if vacant.
    #[inline]
    pub(crate) fn or_insert(self, default: V) -> &'a mut V {
        match self {
            Self::Occupied(e) => e.into_mut(),
            Self::Vacant(e) => e.insert(default),
        }
    }

    /// Ensures a value is in the entry by inserting the result of `f()` if vacant.
    #[inline]
    pub(crate) fn or_insert_with<F: FnOnce() -> V>(self, f: F) -> &'a mut V {
        match self {
            Self::Occupied(e) => e.into_mut(),
            Self::Vacant(e) => e.insert(f()),
        }
    }

    /// Ensures a value is in the entry by inserting `V::default()` if vacant.
    #[inline]
    pub(crate) fn or_default(self) -> &'a mut V
    where
        V: Default,
    {
        match self {
            Self::Occupied(e) => e.into_mut(),
            Self::Vacant(e) => e.insert(V::default()),
        }
    }

    /// Provides in-place mutable access to an occupied entry before any potential insertion.
    #[inline]
    pub(crate) fn and_modify<F: FnOnce(&mut V)>(mut self, f: F) -> Self {
        if let Self::Occupied(ref mut e) = self {
            f(e.get_mut());
        }
        self
    }
}

/// Open-addressed hash set implemented as a zero-overhead wrapper around [`FlatMap<K, ()>`].
#[derive(Debug, Clone)]
pub(crate) struct FlatSet<K> {
    map: FlatMap<K, ()>,
}

impl<K> Default for FlatSet<K> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<K> FlatSet<K> {
    /// Creates an empty [`FlatSet`] without allocating heap memory.
    #[inline]
    pub(crate) const fn new() -> Self {
        Self {
            map: FlatMap::new(),
        }
    }

    /// Creates an empty [`FlatSet`] pre-sized for at least `capacity` elements.
    #[inline]
    pub(crate) fn with_capacity(capacity: usize) -> Self {
        Self {
            map: FlatMap::with_capacity(capacity),
        }
    }

    /// Returns the number of elements in the set.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.map.len()
    }

    /// Returns `true` if the set contains no elements.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.map.is_empty()
    }

    /// Removes all elements while retaining allocated capacity.
    #[inline]
    pub(crate) fn clear(&mut self) {
        self.map.clear();
    }

    /// Iterates over all elements in arbitrary table order.
    #[inline]
    pub(crate) fn iter(&self) -> impl Iterator<Item = &K> {
        self.map.keys()
    }
}

impl<K: Hash + Eq> FlatSet<K> {
    /// Inserts `key` into the set, returning `true` if it was newly inserted (`false` if already
    /// present).
    #[inline]
    pub(crate) fn insert(&mut self, key: K) -> bool {
        self.map.insert(key, ()).is_none()
    }

    /// Returns `true` if the set contains `key`.
    #[inline]
    pub(crate) fn contains<Q: Hash + Eq + ?Sized>(&self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.map.contains_key(key)
    }

    /// Removes `key` from the set, returning `true` if it was present.
    #[inline]
    pub(crate) fn remove<Q: Hash + Eq + ?Sized>(&mut self, key: &Q) -> bool
    where
        K: Borrow<Q>,
    {
        self.map.remove(key).is_some()
    }
}

impl<K> IntoIterator for FlatSet<K> {
    type Item = K;
    type IntoIter = FlatSetIntoIter<K>;

    #[inline]
    fn into_iter(self) -> Self::IntoIter {
        FlatSetIntoIter {
            inner: self.map.into_iter(),
        }
    }
}

/// Owning iterator over elements in a [`FlatSet`].
pub(crate) struct FlatSetIntoIter<K> {
    inner: FlatMapIntoIter<K, ()>,
}

impl<K> Iterator for FlatSetIntoIter<K> {
    type Item = K;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(|(k, ())| k)
    }
}

impl<K: Hash + Eq> FromIterator<K> for FlatSet<K> {
    fn from_iter<T: IntoIterator<Item = K>>(iter: T) -> Self {
        let iter = iter.into_iter();
        let (lower, _) = iter.size_hint();
        let mut set = Self::with_capacity(lower);
        for k in iter {
            set.insert(k);
        }
        set
    }
}
