//! One lossy 64-bit trigram signature per row, transposed into 64-row
//! blocks. Each required bit eliminates a set of rows in one AND.
//! A candidate must still pass the original substring or glob predicate.
use crate::{Cell, Rows, Value};

// A frequent trigram is a poor discriminator. On long common prefixes
// many such trigrams would fill most of the signature for every row.
// Give them four shared bits, leaving sixty bits for less frequent ones.
// The mapping stays fixed across edits, and queries use that same mapping.
const BUCKETS: usize = 4096;

#[derive(Default, Clone, Copy)]
pub(crate) struct Grams {
    previous: [u32; 2],
    seen: u8,
}

impl Grams {
    #[inline]
    pub fn push(&mut self, ch: char) -> Option<usize> {
        let [a, b] = self.previous;
        self.previous = [b, ch as u32];
        if self.seen < 2 {
            self.seen += 1;
            return None;
        }
        let x = a
            .wrapping_mul(65599)
            .wrapping_add(b)
            .wrapping_mul(65599)
            .wrapping_add(ch as u32);
        Some((x.wrapping_mul(0x9e3779b9) >> 20) as usize)
    }

    pub fn split(&mut self) {
        self.seen = 0;
    }
}

fn trigrams(s: &str, emit: impl FnMut(usize)) {
    continue_grams(s, &mut Grams::default(), emit);
}

fn continue_grams(s: &str, grams: &mut Grams, mut emit: impl FnMut(usize)) {
    let mut push = |ch| {
        if let Some(bucket) = grams.push(ch) {
            emit(bucket)
        }
    };
    if s.is_ascii() {
        for b in s.bytes() {
            push(b.to_ascii_lowercase() as char);
        }
    } else {
        for ch in s.chars() {
            if ch.is_ascii() {
                push(ch.to_ascii_lowercase());
            } else {
                for folded in ch.to_lowercase() {
                    push(folded);
                }
            }
        }
    }
}

fn mapping(rows: &Rows, cells: &[Cell]) -> Option<Box<[u8]>> {
    if cells.len() < 1024 {
        return None;
    }
    let mut freq = [0u8; BUCKETS];
    let mut last = [0u8; BUCKETS];
    let mut samples = 0;
    for r in (0..cells.len()).step_by(cells.len().div_ceil(64)) {
        if let Some(Value::Text(s)) = cells[r].read(rows, r as u32) {
            samples += 1;
            trigrams(s, |b| {
                if last[b] != samples {
                    freq[b] += 1;
                    last[b] = samples;
                }
            });
        }
    }
    let hot = |n: u8| n >= samples.div_ceil(2);
    if samples < 8 || freq.iter().filter(|&&n| hot(n)).count() < 6 {
        return None;
    }
    Some(
        freq.iter()
            .enumerate()
            .map(|(i, &n)| {
                if hot(n) {
                    (i % 4) as u8
                } else {
                    4 + (i * 60 / BUCKETS) as u8
                }
            })
            .collect(),
    )
}

pub(crate) fn bit(map: Option<&[u8]>, bucket: usize) -> u64 {
    1 << map.map_or((bucket >> 6) as u8, |m| m[bucket])
}

pub(crate) fn signature(s: &str, map: Option<&[u8]>) -> u64 {
    let mut bits = 0;
    trigrams(s, |b| bits |= bit(map, b));
    bits
}

pub(crate) struct TextIndex {
    blocks: Vec<[u64; 64]>,
    pub map: Option<Box<[u8]>>,
}

impl TextIndex {
    pub fn build(rows: &Rows, cells: &[Cell]) -> Self {
        let map = mapping(rows, cells);
        let mapping = map.as_deref();
        let sample = crate::order::common_prefix(rows, cells);
        let prefix = sample
            .as_deref()
            .map(|bytes| match std::str::from_utf8(bytes) {
                Ok(text) => text,
                Err(e) => std::str::from_utf8(&bytes[..e.valid_up_to()]).unwrap(),
            })
            .filter(|s| s.len() >= 8);
        // Carry the last two folded characters across the sampled prefix
        // boundary. A prefix is reused only after a byte-for-byte match.
        let mut seed = Grams::default();
        let mut initial = 0;
        if let Some(p) = prefix {
            continue_grams(p, &mut seed, |b| initial |= bit(mapping, b));
        }
        let mut blocks = vec![[0u64; 64]; cells.len().div_ceil(64)];
        let fill = |start: usize, blocks: &mut [[u64; 64]]| {
            for (i, block) in blocks.iter_mut().enumerate() {
                let first = (start + i) * 64;
                for (j, cell) in cells[first..].iter().take(64).enumerate() {
                    let Some(Value::Text(s)) = cell.read(rows, (first + j) as u32) else {
                        continue;
                    };
                    let mut sig = if let Some(suffix) = prefix.and_then(|p| s.strip_prefix(p)) {
                        let mut bits = initial;
                        let mut state = seed;
                        continue_grams(suffix, &mut state, |b| bits |= bit(mapping, b));
                        bits
                    } else {
                        signature(s, mapping)
                    };
                    while sig != 0 {
                        block[sig.trailing_zeros() as usize] |= 1 << j;
                        sig &= sig - 1;
                    }
                }
            }
            Ok(())
        };
        let workers = if cells.len() < 8192 {
            1
        } else {
            std::thread::available_parallelism()
                .map_or(1, usize::from)
                .min(cells.len().div_ceil(4096))
                .min(8)
        };
        if crate::parallel::chunks(&mut blocks, workers, fill).is_err() {
            // Every write is idempotent, including partially built blocks.
            fill(0, &mut blocks).expect("serial signature build");
        }
        Self { blocks, map }
    }

    // A row slot is either new or has already been cleared by remove().
    pub fn insert(&mut self, r: u32, value: Option<Value<'_>>) {
        let Some(Value::Text(s)) = value else { return };
        let mut sig = signature(s, self.map.as_deref());
        if sig == 0 {
            return;
        }
        let block = r as usize / 64;
        if block >= self.blocks.len() {
            self.blocks.resize(block + 1, [0; 64]);
        }
        while sig != 0 {
            self.blocks[block][sig.trailing_zeros() as usize] |= 1 << (r % 64);
            sig &= sig - 1;
        }
    }

    pub fn remove(&mut self, r: u32) {
        if let Some(block) = self.blocks.get_mut(r as usize / 64) {
            for word in block {
                *word &= !(1 << (r % 64));
            }
        }
    }

    pub fn scan(&self, signature: u64, mut accept: impl FnMut(u32) -> bool) -> bool {
        debug_assert_ne!(signature, 0);
        for (i, block) in self.blocks.iter().enumerate() {
            let mut rows = u64::MAX;
            let mut bits = signature;
            while bits != 0 && rows != 0 {
                rows &= block[bits.trailing_zeros() as usize];
                bits &= bits - 1;
            }
            while rows != 0 {
                if !accept(i as u32 * 64 + rows.trailing_zeros()) {
                    return false;
                }
                rows &= rows - 1;
            }
        }
        true
    }
}
