use super::Rows;
use std::hash::{BuildHasher, RandomState};

// A slot contains only a row number. Compare actual keys on every probe, so
// even a full hash collision is harmless. One quarter of slots stay empty.
const EMPTY: u32 = u32::MAX;

#[derive(Default)]
pub(super) struct Primary {
    hash: RandomState,
    slots: Vec<u32>,
}

impl Primary {
    pub fn reserve(&mut self, count: usize, rows: &Rows) {
        if count <= self.slots.len() / 4 * 3 {
            return;
        }
        let capacity = (count + count.div_ceil(3)).max(8).next_power_of_two();
        self.slots = vec![EMPTY; capacity];
        for i in 0..rows.items.len() as u32 {
            self.add(i, rows);
        }
    }

    pub fn fingerprint(&self, key: &str) -> u32 {
        self.hash.hash_one(key) as u32
    }

    // Parsing workers compute fingerprints while the document IDs are hot.
    // Probe the compact array first, touching text only on a hash match.
    pub fn add_bulk(&mut self, r: u32, rows: &Rows, hashes: &[u32]) -> Option<u32> {
        let hash = hashes[r as usize];
        let mask = self.slots.len() - 1;
        let mut i = hash as usize & mask;
        loop {
            let other = self.slots[i];
            if other == EMPTY {
                self.slots[i] = r;
                return None;
            }
            if hashes[other as usize] == hash && rows.id(other) == rows.id(r) {
                return Some(other);
            }
            i = (i + 1) & mask;
        }
    }

    fn home(&self, key: &str) -> usize {
        self.fingerprint(key) as usize & (self.slots.len() - 1)
    }

    fn probe(&self, key: &str, rows: &Rows) -> usize {
        let mut i = self.home(key);
        loop {
            let r = self.slots[i];
            if r == EMPTY || rows.id(r) == key {
                return i;
            }
            i = (i + 1) & (self.slots.len() - 1);
        }
    }

    pub fn get(&self, key: &str, rows: &Rows) -> Option<u32> {
        if self.slots.is_empty() {
            return None;
        }
        let r = self.slots[self.probe(key, rows)];
        (r != EMPTY).then_some(r)
    }

    // A vacant slot can point straight at the next row. The caller appends
    // it immediately, while still holding exclusive access to this index.
    pub fn find_or_insert(&mut self, key: &str, rows: &Rows) -> Option<u32> {
        let n = rows.items.len();
        self.reserve(n + 1, rows);
        let slot = self.probe(key, rows);
        let prev = self.slots[slot];
        if prev == EMPTY {
            self.slots[slot] = n as u32;
            None
        } else {
            Some(prev)
        }
    }

    pub fn relocate(&mut self, from: u32, to: u32, rows: &Rows) {
        let slot = self.probe(rows.id(from), rows);
        debug_assert_eq!(self.slots[slot], from);
        self.slots[slot] = to;
    }

    fn add(&mut self, r: u32, rows: &Rows) {
        let mut i = self.home(rows.id(r));
        while self.slots[i] != EMPTY {
            i = (i + 1) & (self.slots.len() - 1);
        }
        self.slots[i] = r;
    }

    pub fn remove(&mut self, key: &str, rows: &Rows) -> Option<u32> {
        if self.slots.is_empty() {
            return None;
        }
        let mask = self.slots.len() - 1;
        let mut gap = self.probe(key, rows);
        let removed = self.slots[gap];
        if removed == EMPTY {
            return None;
        }
        let mut i = (gap + 1) & mask;
        // Move only keys whose probe sequence passed the hole, including
        // sequences that wrap around the end of the array.
        while self.slots[i] != EMPTY {
            let home = self.home(rows.id(self.slots[i]));
            if (gap.wrapping_sub(home) & mask) < (i.wrapping_sub(home) & mask) {
                self.slots[gap] = self.slots[i];
                gap = i;
            }
            i = (i + 1) & mask;
        }
        self.slots[gap] = EMPTY;
        Some(removed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Row;
    #[test]
    fn matching_fingerprints_never_merge_distinct_keys() {
        let mut primary = Primary::default();
        let mut rows = Rows::default();
        primary.reserve(3, &rows);
        for id in ["one", "two", "one"] {
            rows.items.push(Row::owned(id, "null").unwrap());
        }
        let hashes = [u32::MAX; 3];
        assert_eq!(primary.add_bulk(0, &rows, &hashes), None);
        assert_eq!(primary.add_bulk(1, &rows, &hashes), None);
        assert_eq!(primary.add_bulk(2, &rows, &hashes), Some(0));
    }
}
