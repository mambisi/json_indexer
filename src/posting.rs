//! Row sets adapt to key frequency. Small lists are inline. Sorted row IDs
//! stay compact for rare tags, while dense keys use a bit per row.
const INLINE: usize = 5;

enum Storage {
    Small([u32; INLINE]),
    Sorted(Vec<u32>),
    Bits(Vec<u64>),
}

pub(super) struct Posting {
    len: usize,
    data: Storage,
}

impl Default for Posting {
    fn default() -> Self {
        Self {
            len: 0,
            data: Storage::Small([0; INLINE]),
        }
    }
}

fn set(words: &mut [u64], row: u32) -> bool {
    let mask = 1 << (row % 64);
    let word = &mut words[row as usize / 64];
    let new = *word & mask == 0;
    *word |= mask;
    new
}

impl Posting {
    pub fn len(&self) -> usize {
        self.len
    }
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    pub fn contains(&self, row: u32) -> bool {
        match &self.data {
            Storage::Small(a) => a[..self.len].contains(&row),
            Storage::Sorted(ids) => ids.binary_search(&row).is_ok(),
            Storage::Bits(bits) => bits
                .get(row as usize / 64)
                .is_some_and(|word| word & (1 << (row % 64)) != 0),
        }
    }

    pub fn insert(&mut self, row: u32) {
        if let Storage::Small(a) = &mut self.data {
            let at = a[..self.len].partition_point(|&id| id < row);
            if at < self.len && a[at] == row {
                return;
            }
            if self.len < INLINE {
                a.copy_within(at..self.len, at + 1);
                a[at] = row;
                self.len += 1;
                return;
            }
            self.data = Storage::Sorted(a.to_vec());
        }
        let block = row as usize / 64;
        if let Storage::Bits(bits) = &mut self.data {
            if block < self.len.max(4) {
                if bits.len() <= block {
                    bits.resize(block + 1, 0);
                }
                self.len += usize::from(set(bits, row));
                return;
            }
            // A distant insertion would allocate many empty words.
            self.data = Storage::Sorted(self.iter().collect());
        }
        let Storage::Sorted(ids) = &mut self.data else {
            unreachable!()
        };
        if ids.last().is_none_or(|&last| last < row) {
            ids.push(row);
        } else if let Err(at) = ids.binary_search(&row) {
            ids.insert(at, row);
        } else {
            return;
        }
        self.len += 1;
        let words = *ids.last().unwrap() as usize / 64 + 1;
        if self.len >= 32 && words <= self.len / 2 {
            let mut bits = vec![0; words];
            for &id in ids.iter() {
                set(&mut bits, id);
            }
            self.data = Storage::Bits(bits);
        }
    }

    pub fn remove(&mut self, row: u32) {
        match &mut self.data {
            Storage::Small(a) => {
                let Some(i) = a[..self.len].iter().position(|&id| id == row) else {
                    return;
                };
                a.copy_within(i + 1..self.len, i);
            }
            Storage::Sorted(ids) => {
                let Ok(i) = ids.binary_search(&row) else {
                    return;
                };
                ids.remove(i);
            }
            Storage::Bits(bits) => {
                let Some(word) = bits.get_mut(row as usize / 64) else {
                    return;
                };
                let mask = 1 << (row % 64);
                if *word & mask == 0 {
                    return;
                }
                *word &= !mask;
            }
        }
        self.len -= 1;
        if self.len <= INLINE && !matches!(self.data, Storage::Small(_)) {
            let mut a = [0; INLINE];
            for (dst, id) in a.iter_mut().zip(self.iter()) {
                *dst = id;
            }
            self.data = Storage::Small(a);
        } else if let Storage::Bits(bits) = &self.data
            && bits.len() > self.len.saturating_mul(2)
        {
            self.data = Storage::Sorted(self.iter().collect());
        }
    }

    pub fn intersect(lists: &[&Self], mut visit: impl FnMut(u32) -> bool) -> bool {
        let (first, others) = lists.split_first().unwrap();
        first
            .iter()
            .all(|row| !others.iter().all(|list| list.contains(row)) || visit(row))
    }

    pub fn intersection_len(lists: &[&Self]) -> usize {
        // Dense tags can count an entire word without enumerating hits.
        if let Some(words) = lists
            .iter()
            .map(|list| match &list.data {
                Storage::Bits(bits) => Some(bits.as_slice()),
                _ => None,
            })
            .collect::<Option<Vec<_>>>()
        {
            let n = words.iter().map(|bits| bits.len()).min().unwrap();
            return (0..n)
                .map(|i| {
                    words
                        .iter()
                        .fold(u64::MAX, |m, bits| m & bits[i])
                        .count_ones() as usize
                })
                .sum();
        }
        let mut n = 0;
        Self::intersect(lists, |_| {
            n += 1;
            true
        });
        n
    }

    pub fn iter(&self) -> impl Iterator<Item = u32> + '_ {
        let (ids, words): (&[u32], &[u64]) = match &self.data {
            Storage::Small(a) => (&a[..self.len], &[]),
            Storage::Sorted(ids) => (ids, &[]),
            Storage::Bits(bits) => (&[], bits),
        };
        ids.iter()
            .copied()
            .chain(words.iter().enumerate().flat_map(|(i, &word)| {
                let mut bits = word;
                std::iter::from_fn(move || {
                    if bits == 0 {
                        return None;
                    }
                    let row = i as u32 * 64 + bits.trailing_zeros();
                    bits &= bits - 1;
                    Some(row)
                })
            }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn frequent_and_isolated_rows_can_move_between_representations() {
        let mut p = Posting::default();
        for r in (0..256).rev() {
            p.insert(r);
            p.insert(r);
        }
        assert!(matches!(p.data, Storage::Bits(_)));
        p.insert(1_000_000);
        assert!(matches!(p.data, Storage::Sorted(_)));
        assert_eq!(p.len(), 257);
        p.remove(1_000_000);
        p.insert(256);
        for r in 5..257 {
            p.remove(r);
            p.remove(r);
        }
        assert_eq!(p.iter().collect::<Vec<_>>(), [0, 1, 2, 3, 4]);
        assert!(matches!(p.data, Storage::Small(_)));
    }
}
