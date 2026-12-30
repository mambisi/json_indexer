//! Open addressing for scalar keys. A bucket contains a dense entry number.
//! Linear probing compares the full key after a hash match. Removing a key
//! closes its probe chain and moves the final dense entry into its slot.
use crate::{Value, value::Key};
use std::hash::{BuildHasher, RandomState};

pub(super) trait ScalarKey {
    fn scalar(&self) -> Option<Value<'_>>;
}
impl ScalarKey for Key {
    fn scalar(&self) -> Option<Value<'_>> {
        Some(self.value())
    }
}
impl ScalarKey for Option<Value<'_>> {
    fn scalar(&self) -> Option<Value<'_>> {
        *self
    }
}

struct Entry<K, V> {
    hash: usize,
    key: K,
    value: V,
}

pub(super) struct Table<K, V> {
    hash: RandomState,
    buckets: Vec<usize>,
    entries: Vec<Entry<K, V>>,
}

const EMPTY: usize = usize::MAX;

impl<K, V> Default for Table<K, V> {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            buckets: Vec::new(),
            entries: Vec::new(),
        }
    }
}

impl<K: ScalarKey, V: Default> Table<K, V> {
    // Equal integers, signed zeroes and integral floats share an i128
    // fingerprint. Adjacent large integers retain their low bits.
    fn fingerprint(&self, key: Option<Value<'_>>) -> usize {
        let hash = match key {
            None => self.hash.hash_one(0u8),
            Some(Value::Null) => self.hash.hash_one(1u8),
            Some(Value::Bool(b)) => self.hash.hash_one(2 + u8::from(b)),
            Some(Value::Int(n)) => self.hash.hash_one(i128::from(n)),
            Some(Value::UInt(n)) => self.hash.hash_one(i128::from(n)),
            Some(Value::Float(n)) if n.fract() == 0.0 && (n as i128) as f64 == n => {
                self.hash.hash_one(n as i128)
            }
            Some(Value::Float(n)) => self.hash.hash_one(n.to_bits()),
            Some(Value::Text(s)) => self.hash.hash_one(s),
        };
        hash as usize
    }

    fn probe(&self, hash: usize, key: Option<Value<'_>>) -> usize {
        let mask = self.buckets.len() - 1;
        let mut slot = hash & mask;
        loop {
            let at = self.buckets[slot];
            if at == EMPTY {
                return slot;
            }
            let entry = &self.entries[at];
            if entry.hash == hash
                && match (entry.key.scalar(), key) {
                    (Some(a), Some(b)) => a.compare(b).is_eq(),
                    (None, None) => true,
                    _ => false,
                }
            {
                return slot;
            }
            slot = (slot + 1) & mask;
        }
    }

    fn grow(&mut self) {
        let size = (self.buckets.len() * 2).max(8);
        let mut buckets = vec![EMPTY; size];
        for (i, e) in self.entries.iter().enumerate() {
            let mut slot = e.hash & (size - 1);
            while buckets[slot] != EMPTY {
                slot = (slot + 1) & (size - 1);
            }
            buckets[slot] = i;
        }
        self.buckets = buckets;
    }

    pub fn get(&self, key: Option<Value<'_>>) -> Option<&V> {
        if self.entries.is_empty() {
            return None;
        }
        let slot = self.probe(self.fingerprint(key), key);
        self.entries.get(self.buckets[slot]).map(|e| &e.value)
    }

    pub fn keys(&self) -> impl Iterator<Item = &K> {
        self.entries.iter().map(|e| &e.key)
    }

    pub fn get_mut(&mut self, key: Option<Value<'_>>) -> Option<&mut V> {
        if self.entries.is_empty() {
            return None;
        }
        let slot = self.probe(self.fingerprint(key), key);
        self.entries
            .get_mut(self.buckets[slot])
            .map(|e| &mut e.value)
    }

    pub fn get_or_insert(&mut self, key: Option<Value<'_>>, make: impl FnOnce() -> K) -> &mut V {
        if self.entries.len() >= self.buckets.len() / 4 * 3 {
            self.grow();
        }
        let hash = self.fingerprint(key);
        let slot = self.probe(hash, key);
        let at = &mut self.buckets[slot];
        if *at == EMPTY {
            *at = self.entries.len();
            self.entries.push(Entry {
                hash,
                key: make(),
                value: V::default(),
            });
        }
        &mut self.entries[*at].value
    }

    /// Edit one value, then remove its key when the callback returns true.
    pub fn edit(&mut self, key: Option<Value<'_>>, remove: impl FnOnce(&mut V) -> bool) {
        if self.entries.is_empty() {
            return;
        }
        let mut hole = self.probe(self.fingerprint(key), key);
        let at = self.buckets[hole];
        if at == EMPTY || !remove(&mut self.entries[at].value) {
            return;
        }
        if at + 1 != self.entries.len() {
            let last = self.entries.last().unwrap();
            let slot = self.probe(last.hash, last.key.scalar());
            self.buckets[slot] = at;
        }
        self.entries.swap_remove(at);
        let mask = self.buckets.len() - 1;
        let mut i = (hole + 1) & mask;
        while self.buckets[i] != EMPTY {
            let home = self.entries[self.buckets[i]].hash & mask;
            // Shift only entries whose original probe crossed the hole.
            if (hole.wrapping_sub(home) & mask) < (i.wrapping_sub(home) & mask) {
                self.buckets[hole] = self.buckets[i];
                hole = i;
            }
            i = (i + 1) & mask;
        }
        self.buckets[hole] = EMPTY;
    }

    pub fn into_pairs(self) -> impl ExactSizeIterator<Item = (K, V)> {
        self.entries.into_iter().map(|e| (e.key, e.value))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn relocation_and_backward_shifts_preserve_all_numeric_keys() {
        let mut t = Table::<Key, usize>::default();
        for pass in 0..15 {
            for i in 0..1233 {
                let key = Value::UInt(i);
                *t.get_or_insert(Some(key), || Key::own(key)) += 1;
            }
            for i in (0..1233).filter(|i| i % 3 == 0) {
                t.edit(Some(Value::Float(i as f64)), |_| true);
            }
            for i in 0..1233 {
                assert_eq!(
                    t.get(Some(Value::Int(i))).copied(),
                    (i % 3 != 0).then_some(pass + 1)
                );
            }
        }
    }
}
