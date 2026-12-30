//! Each u64 contains an order-preserving hint in the high 32 bits and a
//! dense row number in the low 32. The hint is never an equality test.
//! Null and booleans use 0, 1, 2. Numbers use the high 31 bits of a
//! sign-adjusted IEEE-754 value. Text sets bit 31 and uses leading UTF-8
//! bytes. With a sampled common prefix, the middle half of the text range
//! uses suffix bytes, leaving a quarter on each side for outliers.
//! Full values resolve collisions before comparing document IDs. Every
//! range bound, mutation and cursor seek uses this same ordering.

use super::{Cell, Error, Result, Rows, Value, value::first_word};
use std::cmp::Ordering;
use std::ops::{Deref, Range};
use std::sync::{Arc, OnceLock};

// Binary-search the last value of each page, then the selected page.
// A rank makes a pair of bounds sufficient for a count, even for wide ranges.
const PAGE: usize = 512;

struct Page {
    ids: Keys,
}

// A Fenwick tree stores page sizes. Its one-based node i covers the last
// lowbit(i) pages ending at i. Ordinary edits touch at most log2(pages)+1
// counters. Only changing the page layout requires rebuilding the tree.
#[derive(Default)]
struct PageSizes(Vec<usize>);

impl PageSizes {
    fn rebuild(&mut self, pages: &[Page]) {
        self.0.clear();
        if pages.len() <= 1 {
            return;
        }
        self.0.extend(pages.iter().map(|p| p.ids.len()));
        for i in 1..=pages.len() {
            let parent = i + (i & i.wrapping_neg());
            if parent <= pages.len() {
                self.0[parent - 1] += self.0[i - 1];
            }
        }
    }

    fn change(&mut self, page: usize, delta: isize) {
        let mut i = page + 1;
        while i <= self.0.len() {
            self.0[i - 1] = self.0[i - 1].checked_add_signed(delta).unwrap();
            i += i & i.wrapping_neg();
        }
    }

    fn start(&self, mut page: usize) -> usize {
        let mut rank = 0;
        while page != 0 {
            rank += self.0[page - 1];
            page &= page - 1;
        }
        rank
    }

    // Find a page and a local offset for a rank inside the run.
    fn seek(&self, mut rank: usize) -> (usize, usize) {
        let mut page = 0;
        let mut step = self.0.len().next_power_of_two();
        while step > 0 {
            let next = page + step;
            if next <= self.0.len() && self.0[next - 1] <= rank {
                page = next;
                rank -= self.0[next - 1];
            }
            step /= 2;
        }
        (page, rank)
    }
}

// When a bulk column becomes editable, pages initially share its allocation.
// An edit copies only the touched page. The last copy releases the old run.
enum Keys {
    Local(Vec<u64>),
    Shared { run: Arc<Vec<u64>>, start: usize },
}

impl Deref for Keys {
    type Target = [u64];

    #[inline]
    fn deref(&self) -> &[u64] {
        match self {
            Self::Local(keys) => keys,
            Self::Shared { run, start } => &run[*start..(*start + PAGE).min(run.len())],
        }
    }
}

impl Keys {
    fn edit(&mut self) -> &mut Vec<u64> {
        if let Self::Shared { .. } = self {
            let mut keys = Vec::with_capacity(self.len() + PAGE / 4);
            keys.extend_from_slice(self);
            *self = Self::Local(keys);
        }
        let Self::Local(keys) = self else {
            unreachable!()
        };
        keys
    }
}

// UTF-8 byte order agrees with string order. A compact radix directory
// narrows text searches and handles short prefix ranges directly.
const BUCKETS: usize = 256;
type Prefixes = [u32; BUCKETS + 1];

fn prefixes(keys: &[u64], text_count: usize) -> Option<Box<Prefixes>> {
    if text_count < BUCKETS * 4 {
        return None;
    }
    let base = keys.len() - text_count;
    let mut edges = Box::new([base as u32; BUCKETS + 1]);
    let mut bucket = 0;
    for (i, &key) in keys[base..].iter().enumerate() {
        let next = (key >> 55) as u8 as usize;
        while bucket < next {
            bucket += 1;
            edges[bucket] = (base + i) as u32;
        }
    }
    edges[bucket + 1..].fill(keys.len() as u32);
    Some(edges)
}

// Select enough high bits to cover the middle of the numeric distribution.
// Extreme values occupy the first or last bucket. This is only a search
// window, so even a heavily skewed distribution keeps exact comparisons.
struct NumericDirectory {
    origin: u32,
    shift: u32,
    edges: Prefixes,
}

impl NumericDirectory {
    fn new(keys: &[u64], start: usize, len: usize) -> Option<Box<Self>> {
        if len < 4096 {
            return None;
        }
        let numbers = &keys[start..start + len];
        let origin = (numbers[len / 4] >> 32) as u32;
        let high = (numbers[len - len / 16] >> 32) as u32;
        if high - origin < 32 {
            return None;
        }
        let shift = (high - origin).ilog2().saturating_sub(7);
        let mut table = Box::new(Self {
            origin,
            shift,
            edges: [start as u32; BUCKETS + 1],
        });
        let mut bucket = 0;
        for (i, &key) in numbers.iter().enumerate() {
            let at = table.bucket((key >> 32) as u32);
            while bucket < at {
                bucket += 1;
                table.edges[bucket] = (start + i) as u32;
            }
        }
        table.edges[bucket + 1..].fill((start + len) as u32);
        Some(table)
    }
    #[inline]
    fn bucket(&self, hint: u32) -> usize {
        ((hint.saturating_sub(self.origin) >> self.shift) as usize).min(BUCKETS - 1)
    }
}

#[derive(Default)]
pub(super) struct Order {
    pages: Vec<Page>,
    sizes: PageSizes,
    len: usize,
    kinds: [usize; 4],
    bulk: Option<Bulk>,
    prefix: Option<Box<[u8]>>,
    missing: OnceLock<crate::id_order::IdOrder>,
}

// The first edit discards these accelerators, avoiding linear maintenance.
struct Bulk {
    numeric: Option<Box<NumericDirectory>>,
    prefixes: Option<Box<Prefixes>>,
    ranks: Option<Ranks>,
}

pub(super) enum Ranks {
    Small(Vec<u16>),
    Large(Vec<u32>),
}

impl Ranks {
    fn new(ids: &[u64], rows: usize) -> Option<Self> {
        if ids.is_empty() || ids.len() < rows.div_ceil(2) {
            return None;
        }
        // The largest value is reserved for missing entries in either width.
        Some(if u16::try_from(ids.len()).is_ok() {
            let mut ranks = vec![u16::MAX; rows];
            for (rank, &entry) in ids.iter().enumerate() {
                ranks[entry as u32 as usize] = rank as u16;
            }
            Self::Small(ranks)
        } else {
            let mut ranks = vec![u32::MAX; rows];
            for (rank, &entry) in ids.iter().enumerate() {
                ranks[entry as u32 as usize] = rank as u32;
            }
            Self::Large(ranks)
        })
    }
}

#[inline]
fn value<'a>(rows: &'a Rows, cells: &'a [Cell], r: u32) -> Value<'a> {
    cells[r as usize].read(rows, r).unwrap()
}

fn compare(rows: &Rows, cells: &[Cell], a: u32, b: u32) -> Ordering {
    value(rows, cells, a)
        .compare(value(rows, cells, b))
        .then_with(|| rows.id(a).cmp(rows.id(b)))
}

// The caller only passes keys with a text hint. Compare UTF-8 bytes
// directly. Parser and snapshot validation checked every span already.
#[inline]
pub(super) fn text_bytes<'a>(rows: &'a Rows, cells: &'a [Cell], r: u32) -> &'a [u8] {
    match &cells[r as usize] {
        Cell::Text(span, _) => {
            let (bytes, base) = match &rows.items[r as usize] {
                super::Row::Bulk { raw, .. } | super::Row::DecodedKey { raw, .. } => {
                    (rows.source.as_bytes(), raw.start as usize)
                }
                super::Row::Edited { bytes, .. } => (bytes.as_bytes(), 0),
            };
            let start = base + span.start as usize;
            &bytes[start..start + span.len as usize]
        }
        Cell::Decoded(s) => s.as_bytes(),
        _ => unreachable!(),
    }
}

// A common leading string can consume the whole hint. Sample a fixed
// number of rows and use the common bytes of the middle half, if any.
// Sampling affects performance only. Every value, including later edits
// outside the sample, still has an order-preserving key.
pub(super) fn common_prefix(rows: &Rows, cells: &[Cell]) -> Option<Box<[u8]>> {
    if cells.len() < 128 {
        return None;
    }
    let mut sample = [&[][..]; 31];
    let mut count = 0;
    for (i, part) in cells.chunks(cells.len().div_ceil(sample.len())).enumerate() {
        let middle = part.len() / 2;
        if matches!(part[middle], Cell::Text(..) | Cell::Decoded(_)) {
            let r = i * cells.len().div_ceil(sample.len()) + middle;
            let bytes = text_bytes(rows, cells, r as u32);
            sample[count] = &bytes[..bytes.len().min(128)];
            count += 1;
        }
    }
    if count < 8 {
        return None;
    }
    let texts = &mut sample[..count];
    texts.sort_unstable();
    let a = texts[count / 4];
    let b = texts[count - 1 - count / 4];
    let len = a.iter().zip(b).take_while(|(x, y)| x == y).count();
    (len >= 4).then(|| Box::from(&a[..len]))
}

// Give strings with the sampled prefix the middle half of the text key
// space. Outliers use the lower or upper quarter. A prefix query's upper
// sentinel ends in 0xff, greater than every possible UTF-8 byte.
#[inline]
fn skew_hint(text: &[u8], common: &[u8], pad: u8) -> u32 {
    if let Some(suffix) = text.strip_prefix(common) {
        0xa000_0000 + (first_word(suffix, pad) >> 2)
    } else {
        let upper = text > common || (pad == 255 && common.starts_with(text));
        let base = if upper { 0xe000_0000 } else { 0x8000_0000 };
        base + (first_word(text, pad) >> 3)
    }
}

#[inline]
fn sort_key(rows: &Rows, cells: &[Cell], r: u32, prefix: Option<&[u8]>) -> Option<(u8, u32)> {
    let c = cells.get(r as usize)?;
    if let Some(common) = prefix
        && matches!(c, Cell::Text(..) | Cell::Decoded(_))
    {
        return Some((3, skew_hint(text_bytes(rows, cells, r), common, 0)));
    }
    c.sort_key(rows, r)
}

// A high-frequency value (null, a flag, a category) can have thousands
// of rows. Gather the leading bytes of each ID once, in row order.
fn sort_ids(run: &mut [u64], rows: &Rows, scratch: &mut Vec<(u64, u32)>) {
    if run.len() < 12 {
        run.sort_unstable_by_key(|&entry| rows.id(entry as u32));
        return;
    }
    let hint = run[0] & 0xffff_ffff_0000_0000;
    scratch.clear();
    scratch.extend(run.iter().map(|&entry| {
        let row = entry as u32;
        let id = rows.id(row).as_bytes();
        let n = id.len().min(8);
        let mut bytes = [0; 8];
        bytes[..n].copy_from_slice(&id[..n]);
        (u64::from_be_bytes(bytes), row)
    }));
    scratch.sort_unstable_by(|a, b| a.0.cmp(&b.0).then_with(|| rows.id(a.1).cmp(rows.id(b.1))));
    for (out, &(_, row)) in run.iter_mut().zip(scratch.iter()) {
        *out = hint | u64::from(row);
    }
}

// Resolve each tied string once. The next eight bytes decide most comparisons.
// Full text and the document ID break ties, so a cursor can seek inside a run.
// Start at byte 3 to include the low bit discarded from the first hint.
fn resolve_ties(ids: &mut [u64], rows: &Rows, cells: &[Cell]) {
    let mut extended = Vec::new();
    let mut id_keys = Vec::new();
    let cmp = |a: &u64, b: &u64| compare(rows, cells, *a as u32, *b as u32);
    for run in ids.chunk_by_mut(|a, b| a >> 32 == b >> 32) {
        if run.len() < 2 {
            continue;
        }
        if run.len() == 2 {
            if cmp(&run[0], &run[1]).is_gt() {
                run.swap(0, 1);
            }
            continue;
        }
        if run[0] >> 63 == 0 {
            let first = value(rows, cells, run[0] as u32);
            if run.len() >= 8
                && run[1..]
                    .iter()
                    .all(|&entry| value(rows, cells, entry as u32).compare(first).is_eq())
            {
                sort_ids(run, rows, &mut id_keys);
            } else {
                run.sort_unstable_by(cmp);
            }
            continue;
        }
        // A repeated string needs only an ID comparison.
        let first = text_bytes(rows, cells, run[0] as u32);
        if run[1..]
            .iter()
            .all(|&entry| text_bytes(rows, cells, entry as u32) == first)
        {
            sort_ids(run, rows, &mut id_keys);
            continue;
        }
        extended.clear();
        extended.extend(run.iter().map(|&entry| {
            let text = text_bytes(rows, cells, entry as u32);
            let tail = text.get(3..).unwrap_or_default();
            let n = tail.len().min(8);
            let mut prefix = [0; 8];
            prefix[..n].copy_from_slice(&tail[..n]);
            (u64::from_be_bytes(prefix), text, entry)
        }));
        extended.sort_unstable_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.cmp(b.1))
                .then_with(|| rows.id(a.2 as u32).cmp(rows.id(b.2 as u32)))
        });
        for (out, &(_, _, entry)) in run.iter_mut().zip(&extended) {
            *out = entry;
        }
    }
}

// The low word starts in ascending row order. Three stable digit passes
// on the high word preserve that order without ever sorting row numbers.
fn sort_words(keys: &mut Vec<u64>) {
    if keys.len() < 8192 {
        keys.sort_unstable();
        return;
    }
    const N: usize = 1 << 11;
    let mut offsets = [[0_u32; N]; 3];
    for &key in keys.iter() {
        offsets[0][(key >> 32) as usize & (N - 1)] += 1;
        offsets[1][(key >> 43) as usize & (N - 1)] += 1;
        offsets[2][(key >> 54) as usize] += 1;
    }
    let mut spare = vec![0; keys.len()];
    for (i, slots) in offsets.iter_mut().enumerate() {
        let mut sum = 0;
        for slot in slots.iter_mut() {
            let count = *slot;
            *slot = sum;
            sum += count;
        }
        let shift = 32 + i * 11;
        for &key in keys.iter() {
            let at = &mut slots[(key >> shift) as usize & (N - 1)];
            spare[*at as usize] = key;
            *at += 1;
        }
        std::mem::swap(keys, &mut spare);
    }
}

fn resolve_parallel(
    mut ids: &mut [u64],
    rows: &Rows,
    cells: &[Cell],
    workers: usize,
) -> Result<()> {
    // Split only at distinct hints. No merge is needed after the workers join.
    let stride = ids.len().div_ceil(workers).max(4096);
    if stride >= ids.len() {
        resolve_ties(ids, rows, cells);
        return Ok(());
    }
    std::thread::scope(move |s| {
        let mut jobs = Vec::new();
        while ids.len() > stride {
            let hint = ids[stride - 1] >> 32;
            let cut = stride + ids[stride..].partition_point(|x| *x >> 32 == hint);
            if cut == ids.len() {
                break;
            }
            let (part, rest) = ids.split_at_mut(cut);
            ids = rest;
            jobs.push(
                std::thread::Builder::new()
                    .spawn_scoped(s, move || resolve_ties(part, rows, cells))
                    .map_err(|_| Error::WorkerFailed)?,
            );
        }
        resolve_ties(ids, rows, cells);
        for job in jobs {
            job.join().map_err(|_| Error::WorkerFailed)?;
        }
        Ok(())
    })
}

impl Order {
    pub fn build(rows: &Rows, cells: &[Cell], workers: usize) -> Result<Self> {
        let mut ids = Vec::with_capacity(cells.len());
        let mut kinds = [0; 4];
        let prefix = common_prefix(rows, cells);
        for i in 0..cells.len() {
            if let Some((kind, hint)) = sort_key(rows, cells, i as u32, prefix.as_deref()) {
                kinds[kind as usize] += 1;
                ids.push((u64::from(hint) << 32) | i as u64);
            }
        }
        // Sort contiguous machine words, then resolve only ambiguous runs.
        sort_words(&mut ids);
        resolve_parallel(&mut ids, rows, cells, workers)?;
        Ok(Self::packed(ids, kinds, rows, cells, prefix))
    }

    pub fn restore(rows: &Rows, cells: &[Cell], sorted: &[u32], legacy: bool) -> Option<Self> {
        let present = cells.iter().filter(|x| x.scalar()).count();
        if present != sorted.len() {
            return None;
        }
        let mut keys = Vec::with_capacity(present);
        let mut kinds = [0; 4];
        let mut previous = None;
        let prefix = common_prefix(rows, cells);
        for &r in sorted {
            let (kind, key) = sort_key(rows, cells, r, prefix.as_deref())?;
            // The order must be strict on (value, ID). Together with the
            // number of present cells this rules out missing or repeated IDs.
            if let Some((hint, last)) = previous {
                if hint > key {
                    return None;
                }
                if hint == key {
                    let ordering = if legacy {
                        value(rows, cells, last)
                            .compare(value(rows, cells, r))
                            .then(last.cmp(&r))
                    } else if kind == 3 {
                        text_bytes(rows, cells, last)
                            .cmp(text_bytes(rows, cells, r))
                            .then_with(|| rows.id(last).cmp(rows.id(r)))
                    } else {
                        compare(rows, cells, last, r)
                    };
                    if !ordering.is_lt() {
                        return None;
                    }
                }
            }
            previous = Some((key, r));
            kinds[kind as usize] += 1;
            keys.push((u64::from(key) << 32) | u64::from(r));
        }
        if legacy {
            resolve_ties(&mut keys, rows, cells);
        }
        Some(Self::packed(keys, kinds, rows, cells, prefix))
    }

    fn packed(
        mut ids: Vec<u64>,
        kinds: [usize; 4],
        rows: &Rows,
        cells: &[Cell],
        prefix: Option<Box<[u8]>>,
    ) -> Self {
        let count = cells.len();
        // A sparse column is cheap to scan. An inverse permutation would
        // cost more than its sorted entries, so compare cells instead.
        let ranks = Ranks::new(&ids, count);
        let len = ids.len();
        if len < ids.capacity() / 2 {
            ids.shrink_to_fit();
        }
        let numeric = NumericDirectory::new(&ids, kinds[0] + kinds[1], kinds[2]);
        let prefixes = prefixes(&ids, kinds[3]);
        let pages = if len == 0 {
            Vec::new()
        } else {
            vec![Page {
                ids: Keys::Local(ids),
            }]
        };
        let order = Self {
            pages,
            sizes: PageSizes::default(),
            len,
            kinds,
            bulk: Some(Bulk {
                numeric,
                prefixes,
                ranks,
            }),
            prefix,
            missing: OnceLock::new(),
        };
        // A sparse column can reuse one ID order across every field. For
        // small gaps a field-specific list keeps seeks and top-k bounded.
        if len < count {
            order.gaps(rows, cells);
        }
        order
    }

    fn gaps<'a>(&'a self, rows: &'a Rows, cells: &[Cell]) -> &'a crate::id_order::IdOrder {
        if let Some(ids) = self.missing.get() {
            return ids;
        }
        if cells.len() - self.len > cells.len() / 4 {
            return rows.by_id();
        }
        self.missing.get_or_init(|| {
            let ids = cells
                .iter()
                .enumerate()
                .filter_map(|(i, v)| (!v.scalar()).then_some(i as u32))
                .collect();
            crate::id_order::IdOrder::build(rows, ids)
        })
    }

    pub fn missing<'a>(
        &'a self,
        rows: &'a Rows,
        cells: &'a [Cell],
        after: Option<&str>,
    ) -> impl Iterator<Item = u32> + use<'a> {
        (self.len < cells.len())
            .then(|| self.gaps(rows, cells).after(rows, after))
            .into_iter()
            .flatten()
            .filter(|&r| !cells[r as usize].scalar())
    }

    // Bulk construction keeps the original sorted allocation. Split it
    // into independent mutable pages only once, on the first write.
    fn begin_edits(&mut self) {
        if self.bulk.take().is_none() || self.len <= PAGE {
            return;
        }
        let Keys::Local(ids) = self.pages.pop().unwrap().ids else {
            unreachable!()
        };
        let run = Arc::new(ids);
        self.pages = (0..run.len())
            .step_by(PAGE)
            .map(|start| Page {
                ids: Keys::Shared {
                    run: run.clone(),
                    start,
                },
            })
            .collect();
        self.sizes.rebuild(&self.pages);
    }

    /// Test a second range without loading cells or walking its entries.
    #[inline]
    pub fn intersect(
        &self,
        range: Range<usize>,
        ranks: &Ranks,
        allowed: &Range<usize>,
        mut visit: impl FnMut(u32) -> bool,
    ) -> Option<bool> {
        let mut ids = self.contiguous()?[range].iter().map(|&entry| entry as u32);
        Some(match ranks {
            Ranks::Small(ranks) => {
                ids.all(|row| !allowed.contains(&(ranks[row as usize] as usize)) || visit(row))
            }
            Ranks::Large(ranks) => {
                ids.all(|row| !allowed.contains(&(ranks[row as usize] as usize)) || visit(row))
            }
        })
    }

    // Expose row IDs, never the bit layout, to the query layer.
    #[inline]
    pub fn contiguous_rows(
        &self,
        bounds: Range<usize>,
    ) -> Option<impl DoubleEndedIterator<Item = u32> + ExactSizeIterator + '_> {
        Some(self.contiguous()?[bounds].iter().map(|&entry| entry as u32))
    }

    pub fn is_contiguous(&self) -> bool {
        self.pages.len() == 1
    }

    pub fn descending_window(&self, k: usize) -> Option<impl Iterator<Item = u32> + '_> {
        let ids = self.contiguous()?;
        let start = ids.len().checked_sub(k)?;
        let window = &ids[start.saturating_sub(1)..];
        if window.windows(2).any(|p| p[0] >> 32 == p[1] >> 32) {
            return None;
        }
        Some(ids[start..].iter().rev().map(|&entry| entry as u32))
    }

    #[inline]
    fn contiguous(&self) -> Option<&[u64]> {
        match self.pages.as_slice() {
            [page] => Some(&page.ids),
            _ => None,
        }
    }

    #[inline]
    pub fn hint(&self, value: Value<'_>) -> u32 {
        if let (Value::Text(s), Some(prefix)) = (value, self.prefix.as_deref()) {
            skew_hint(s.as_bytes(), prefix, 0)
        } else {
            value.hint()
        }
    }

    pub fn prefix_end(&self, s: &str) -> u32 {
        if let Some(prefix) = self.prefix.as_deref() {
            skew_hint(s.as_bytes(), prefix, 255)
        } else {
            super::value::text_hint(s, 255)
        }
    }

    pub fn first_byte(&self, byte: u8) -> Option<Range<usize>> {
        // Empty strings and leading NUL share a padded hint.
        if byte == 0 || self.prefix.is_some() {
            return None;
        }
        let edges = self.bulk.as_ref()?.prefixes.as_ref()?;
        let start = byte as usize;
        Some(edges[start] as usize..edges[start + 1] as usize)
    }

    pub fn ranks(&self) -> Option<&Ranks> {
        self.bulk.as_ref()?.ranks.as_ref()
    }

    pub fn len(&self) -> usize {
        self.len
    }

    fn locate(&self, hint: u32, tie: impl Fn(u32) -> bool) -> (usize, usize) {
        let before = |entry: u64| {
            let key = (entry >> 32) as u32;
            key < hint || (key == hint && tie(entry as u32))
        };
        let i = self
            .pages
            .partition_point(|p| before(*p.ids.last().unwrap()));
        let j = self
            .pages
            .get(i)
            .map_or(0, |p| p.ids.partition_point(|&r| before(r)));
        (i, j)
    }

    pub fn kind_range(&self, kind: u8) -> Range<usize> {
        let start = self.kinds[..kind as usize].iter().sum::<usize>();
        start..start + self.kinds[kind as usize]
    }

    // Search for the hint with integer comparisons. Consult the full value
    // only when the insertion point is inside a group sharing this hint.
    #[inline]
    pub fn bound(&self, hint: u32, before: impl Fn(u32) -> bool) -> usize {
        let threshold = u64::from(hint) << 32;
        if let Some(keys) = self.contiguous() {
            let (start, end) = if hint >> 31 != 0
                && let Some(edges) = self.bulk.as_ref().and_then(|b| b.prefixes.as_ref())
            {
                let b = (hint >> 23) as u8 as usize;
                (edges[b] as usize, edges[b + 1] as usize)
            } else if (3..0x8000_0000).contains(&hint)
                && let Some(numeric) = self.bulk.as_ref().and_then(|b| b.numeric.as_ref())
            {
                let b = numeric.bucket(hint);
                (numeric.edges[b] as usize, numeric.edges[b + 1] as usize)
            } else {
                (0, keys.len())
            };
            let at = start + keys[start..end].partition_point(|&key| key < threshold);
            let tied_before = |&key: &u64| (key >> 32) == u64::from(hint) && before(key as u32);
            if at < end && tied_before(&keys[at]) {
                return at + 1 + keys[at + 1..end].partition_point(tied_before);
            }
            return at;
        }
        let i = self
            .pages
            .partition_point(|p| *p.ids.last().unwrap() < threshold);
        let Some(p) = self.pages.get(i) else {
            return self.len;
        };
        let j = p.ids.partition_point(|&key| key < threshold);
        let entry = p.ids[j];
        if entry >> 32 != u64::from(hint) || !before(entry as u32) {
            return self.sizes.start(i) + j;
        }
        // The first tied entry is strictly before the boundary. Finish
        // this page locally unless the tied group spills into another page.
        let tied_before = |&key: &u64| (key >> 32) == u64::from(hint) && before(key as u32);
        if i + 1 == self.pages.len() || !tied_before(p.ids.last().unwrap()) {
            return self.sizes.start(i) + j + 1 + p.ids[j + 1..].partition_point(tied_before);
        }
        let (i, j) = self.locate(hint, before);
        self.pages
            .get(i)
            .map_or(self.len, |_| self.sizes.start(i) + j)
    }

    // Most selective lookups end near their lower bound. Check a short
    // contiguous run before doing a second binary search for broad matches.
    pub fn interval(
        &self,
        start: usize,
        end_hint: u32,
        before: impl Fn(u32) -> bool,
    ) -> Range<usize> {
        if let Some(keys) = self.contiguous() {
            for (offset, &key) in keys[start..].iter().take(5).enumerate() {
                let hint = (key >> 32) as u32;
                if hint > end_hint || (hint == end_hint && !before(key as u32)) {
                    return start..start + offset;
                }
            }
            if self.len - start <= 5 {
                return start..self.len;
            }
        }
        start..self.bound(end_hint, before)
    }

    pub fn range(&self, bounds: Range<usize>) -> impl DoubleEndedIterator<Item = u32> + '_ {
        self.entries(bounds).map(|key| key as u32)
    }

    // Ascending rank interval remaining in the tie containing this
    // descending offset. The caller can walk the interval without seeking.
    pub fn reverse_run(
        &self,
        rows: &Rows,
        cells: &[Cell],
        range: &Range<usize>,
        offset: usize,
    ) -> Range<usize> {
        let rank = range.end - offset - 1;
        let key = self.at(rank);
        let hint = (key >> 32) as u32;
        if (rank == range.start || self.at(rank - 1) >> 32 != key >> 32)
            && (rank + 1 == range.end || self.at(rank + 1) >> 32 != key >> 32)
        {
            return rank..rank + 1;
        }
        let v = value(rows, cells, key as u32);
        let start = self
            .bound(hint, |r| value(rows, cells, r).compare(v).is_lt())
            .max(range.start);
        let end = self
            .bound(hint, |r| value(rows, cells, r).compare(v).is_le())
            .min(range.end);
        start + (end - rank - 1)..end
    }

    pub fn at(&self, rank: usize) -> u64 {
        if let Some(keys) = self.contiguous() {
            return keys[rank];
        }
        let (page, offset) = self.sizes.seek(rank);
        self.pages[page].ids[offset]
    }

    // Traverse value groups backwards but always read IDs forwards. A
    // binary search for a tied group's start avoids buffering long runs.
    pub fn descending<'a>(
        &'a self,
        rows: &'a Rows,
        cells: &'a [Cell],
        mut bounds: Range<usize>,
    ) -> impl Iterator<Item = u32> + 'a {
        let mut group = 0..0;
        std::iter::from_fn(move || {
            if let Some(i) = group.next() {
                return Some(self.at(i) as u32);
            }
            let last = bounds.next_back()?;
            let entry = self.at(last);
            if bounds.is_empty() || self.at(last - 1) >> 32 != entry >> 32 {
                return Some(entry as u32);
            }
            let v = value(rows, cells, entry as u32);
            let start = self
                .bound((entry >> 32) as u32, |r| {
                    value(rows, cells, r).compare(v).is_lt()
                })
                .max(bounds.start);
            bounds.end = start;
            group = start + 1..last + 1;
            Some(self.at(start) as u32)
        })
    }

    pub fn entries(&self, bounds: Range<usize>) -> impl DoubleEndedIterator<Item = u64> + '_ {
        let ((first, lo), (last, hi)) = if bounds.is_empty() || self.pages.len() <= 1 {
            ((0, bounds.start), (0, bounds.end))
        } else {
            let (last, offset) = self.sizes.seek(bounds.end - 1);
            (self.sizes.seek(bounds.start), (last, offset + 1))
        };
        let pages = if bounds.is_empty() {
            0..0
        } else {
            first..last + 1
        };
        pages.flat_map(move |i| {
            let ids = &self.pages[i].ids;
            let start = if i == first { lo } else { 0 };
            let end = if i == last { hi } else { ids.len() };
            ids[start..end].iter().copied()
        })
    }

    pub fn insert(&mut self, rows: &Rows, cells: &[Cell], r: u32) {
        self.begin_edits();
        let Some(v) = cells[r as usize].read(rows, r) else {
            if let Some(gaps) = self.missing.get_mut() {
                gaps.insert(rows, r);
            }
            return;
        };
        let hint = self.hint(v);
        let (mut i, mut j) = self.locate(hint, |a| compare(rows, cells, a, r).is_lt());
        let old_pages = self.pages.len();
        if i == self.pages.len() {
            if i == 0 || self.pages[i - 1].ids.len() >= PAGE {
                self.pages.push(Page {
                    ids: Keys::Local(Vec::new()),
                });
            } else {
                i -= 1;
                j = self.pages[i].ids.len();
            }
        }
        self.pages[i]
            .ids
            .edit()
            .insert(j, (u64::from(hint) << 32) | u64::from(r));
        self.kinds[v.kind() as usize] += 1;
        self.len += 1;
        if self.pages[i].ids.len() >= PAGE * 2 {
            let ids = self.pages[i].ids.edit().split_off(PAGE);
            self.pages.insert(
                i + 1,
                Page {
                    ids: Keys::Local(ids),
                },
            );
        }
        if old_pages == self.pages.len() {
            self.sizes.change(i, 1);
        } else {
            self.sizes.rebuild(&self.pages);
        }
    }

    pub fn remove(&mut self, rows: &Rows, cells: &[Cell], r: u32) {
        self.begin_edits();
        let Some(v) = cells[r as usize].read(rows, r) else {
            if let Some(gaps) = self.missing.get_mut() {
                gaps.remove(rows, r);
            }
            return;
        };
        let (i, j) = self.locate(self.hint(v), |a| compare(rows, cells, a, r).is_lt());
        let removed = self.pages[i].ids.edit().remove(j);
        debug_assert_eq!(removed as u32, r);
        self.kinds[v.kind() as usize] -= 1;
        self.len -= 1;
        if self.pages[i].ids.is_empty() {
            self.pages.remove(i);
        } else if i + 1 < self.pages.len()
            && self.pages[i].ids.len() + self.pages[i + 1].ids.len() <= PAGE
        {
            let next = self.pages.remove(i + 1);
            self.pages[i].ids.edit().extend_from_slice(&next.ids);
        } else {
            self.sizes.change(i, -1);
            return;
        }
        self.sizes.rebuild(&self.pages);
    }
}
