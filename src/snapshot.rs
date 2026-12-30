//! JIC4 layout, in file order. Integers and float bits are little-endian.
//! The UTF-8 arena concatenates each document and its primary key. The
//! directory starts with a u32 path count, length-prefixed paths, u32 row
//! count and one pair of u32 lengths (document, ID) per row. Each column
//! supplies a tagged cell per row followed by the count and sorted scalar
//! row numbers as u16 for at most 65,536 rows and u32 otherwise. Tags 11
//! and 12 hold document-relative object and array spans. Legacy tags 9
//! and 10 are upgraded from the source document.
//!
//! Named composite definitions, when present, follow the scalar orders.
//! They store names and field ordinals, never duplicate document data.
//! The last 16 bytes contain the directory offset (0..4), checksum (4..12)
//! and four-byte magic (12..16). The checksum includes the offset and
//! folds in the format tag. It checks accidental damage to a trusted cache.

mod codec;
use super::{
    Cell, Column, Error, Error::InvalidSnapshot, Index, Order, Primary, Result, Row, Rows, Span,
    check_workers,
};
use codec::{Reader, cell_size, write_cell, write_size, write_text};

// A contiguous UTF-8 arena followed by schema, live row boundaries, cells
// and sorted row numbers. The footer locates the directory. All integers
// are little-endian. JIC3 distinguishes containers from missing
// fields. The two older versions use the same arena layout.
const MAGIC: &[u8; 4] = b"JIC4";
const V3: &[u8; 4] = b"JIC3";
const V2: &[u8; 4] = b"JIC2";
const LEGACY: &[u8; 4] = b"JIC1";
// Cover the format marker so accidental version-bit flips are detected.
const FORMAT_TAG: u64 = u32::from_le_bytes(*MAGIC) as u64;
const FACTOR: u64 = 0x9e3779b185ebca87;

fn fold_words(mut acc: u64, bytes: &[u8]) -> u64 {
    let mut words = bytes.chunks_exact(8);
    for chunk in &mut words {
        acc = (acc ^ u64::from_le_bytes(chunk.try_into().unwrap())).wrapping_mul(FACTOR);
    }
    for &byte in words.remainder() {
        acc = (acc ^ u64::from(byte)).wrapping_mul(FACTOR);
    }
    acc
}

fn checksum(bytes: &[u8]) -> u64 {
    checksum_parts(bytes, &[])
}

// The large-file loader keeps the arena and the directory in different
// allocations. Only the single 32-byte group crossing that boundary needs
// copying. Both paths checksum exactly the same bytes in the same lanes.
fn checksum_parts(first: &[u8], second: &[u8]) -> u64 {
    fn absorb(lanes: &mut [u64; 4], bytes: &[u8]) {
        for group in bytes.chunks_exact(32) {
            for (i, lane) in lanes.iter_mut().enumerate() {
                let word = u64::from_le_bytes(group[8 * i..8 * i + 8].try_into().unwrap());
                *lane = (*lane ^ word).wrapping_mul(FACTOR);
            }
        }
    }
    let mut lanes = [0; 4];
    absorb(&mut lanes, first);
    let mut bridge = [0; 32];
    let rem = first.len() % 32;
    let tail = if rem == 0 {
        absorb(&mut lanes, second);
        second.chunks_exact(32).remainder()
    } else {
        let n = (32 - rem).min(second.len());
        bridge[..rem].copy_from_slice(&first[first.len() - rem..]);
        bridge[rem..rem + n].copy_from_slice(&second[..n]);
        if rem + n < 32 {
            &bridge[..rem + n]
        } else {
            absorb(&mut lanes, &bridge);
            absorb(&mut lanes, &second[n..]);
            second[n..].chunks_exact(32).remainder()
        }
    };
    let mut acc = (first.len() + second.len()) as u64;
    for lane in lanes {
        acc = (acc ^ lane).wrapping_mul(FACTOR);
    }
    fold_words(acc, tail) ^ FORMAT_TAG
}

fn section(s: &str, span: Span) -> Result<&str> {
    let end = span.start.checked_add(span.len).ok_or(InvalidSnapshot)?;
    s.get(span.start as usize..end as usize)
        .ok_or(InvalidSnapshot)
}

struct Directory {
    index: Index,
    orders: Vec<Vec<u32>>,
}

fn data_error(e: Error) -> std::io::Error {
    match e {
        Error::WorkerFailed => std::io::Error::other(e),
        _ => std::io::Error::new(std::io::ErrorKind::InvalidData, e),
    }
}

// Read one file handle throughout. The footer tells us where to split I/O
// without changing the on-disk format. No data becomes visible until both
// the structural checks and the checksum have succeeded.
#[cfg(unix)]
fn open_parallel(file: &std::fs::File, len: usize, workers: usize) -> std::io::Result<Index> {
    use std::{io, os::unix::fs::FileExt, thread};
    let mut footer = [0; 16];
    file.read_exact_at(&mut footer, (len - 16) as u64)?;
    if &footer[12..] == LEGACY || &footer[12..] == V2 || &footer[12..] == V3 {
        let mut bytes = vec![0; len];
        file.read_exact_at(&mut bytes, 0)?;
        return Index::from_snapshot_with_workers(bytes, workers).map_err(data_error);
    }
    let arena = u32::from_le_bytes(footer[..4].try_into().unwrap()) as usize;
    let expected = u64::from_le_bytes(footer[4..12].try_into().unwrap());
    if &footer[12..] != MAGIC || arena > len - 16 {
        return Err(data_error(InvalidSnapshot));
    }
    let mut data = vec![0; arena];
    let mut directory = vec![0; len - 12 - arena];
    let stride = arena
        .div_ceil((workers - 1).min(8).min(arena.div_ceil(2 << 20).max(1)))
        .max(1);
    let Directory { mut index, orders } = thread::scope(|scope| -> io::Result<Directory> {
        let mut jobs = Vec::new();
        for (i, buf) in data.chunks_mut(stride).enumerate() {
            jobs.push(
                thread::Builder::new()
                    .spawn_scoped(scope, move || file.read_exact_at(buf, (i * stride) as u64))?,
            );
        }
        let length = directory.len() - 4;
        file.read_exact_at(&mut directory[..length], arena as u64)?;
        directory[length..].copy_from_slice(&footer[..4]);
        let decoded = Index::decode_directory(&directory[..length], arena, true);
        for job in jobs {
            job.join().map_err(|_| data_error(Error::WorkerFailed))??;
        }
        decoded.map_err(data_error)
    })?;
    index.rows.source = String::from_utf8(data)
        .map_err(|_| data_error(InvalidSnapshot))?
        .into_boxed_str()
        .into();
    let rows = &index.rows;
    let columns = &mut index.columns;
    let primary = &mut index.primary;
    thread::scope(|scope| -> Result<()> {
        let job = thread::Builder::new()
            .spawn_scoped(scope, || checksum_parts(rows.source.as_bytes(), &directory))
            .map_err(|_| Error::WorkerFailed)?;
        let result = restore(rows, primary, columns, &orders, workers - 1, false, None);
        if job.join().map_err(|_| Error::WorkerFailed)? != expected {
            return Err(InvalidSnapshot);
        }
        result
    })
    .map_err(data_error)?;
    index.rebuild_composites();
    Ok(index)
}

// A shared snapshot writes shards consecutively. Only the sorted row
// numbers require merging. Keep one head per shard, with no cloned cells.
#[derive(Clone, Copy)]
struct Head<'a> {
    key: crate::Value<'a>,
    id: &'a str,
    global: u32,
}
fn write_order(out: &mut Vec<u8>, parts: &[&Index], offsets: &[u32], col: usize, narrow: bool) {
    let mut store = |r: u32| {
        if narrow {
            out.extend_from_slice(&(r as u16).to_le_bytes());
        } else {
            out.extend_from_slice(&r.to_le_bytes());
        }
    };
    if let [index] = parts {
        let order = &index.columns[col].order;
        for r in order.range(0..order.len()) {
            store(r);
        }
        return;
    }
    let streams: Vec<_> = parts
        .iter()
        .enumerate()
        .map(|(shard, index)| {
            let c = &index.columns[col];
            c.order.range(0..c.order.len()).map(move |row| Head {
                key: c.value(&index.rows, row),
                id: index.rows.id(row),
                global: offsets[shard] + row,
            })
        })
        .collect();
    crate::merge::merge(
        |a: &Head<'_>, b: &Head<'_>| a.key.compare(b.key).then_with(|| a.id.cmp(b.id)),
        streams,
        |head| {
            store(head.global);
            true
        },
    );
}

pub(super) fn encode(parts: &[&Index]) -> Result<Vec<u8>> {
    let names = &parts[0].schema.names;
    let mut offsets = Vec::with_capacity(parts.len());
    let mut count = 0u32;
    let mut arena = 0u32;
    let mut size = 24u64;
    let mut ordered = 0u64;
    for part in parts {
        offsets.push(count);
        count = count
            .checked_add(part.len() as u32)
            .ok_or(Error::TooLarge)?;
        arena = arena
            .checked_add(part.rows.arena_size()? as u32)
            .ok_or(Error::TooLarge)?;
        for col in &part.columns {
            ordered += col.order.len() as u64;
            size += col.cells.iter().map(cell_size).sum::<u64>();
        }
    }
    let narrow = count <= 65536;
    size += ordered * if narrow { 2 } else { 4 };
    size += u64::from(arena) + 8 * u64::from(count);
    size += names.iter().map(|path| 8 + path.len() as u64).sum::<u64>();
    let mut out = Vec::new();
    out.try_reserve_exact(usize::try_from(size).map_err(|_| Error::TooLarge)?)
        .map_err(|_| Error::TooLarge)?;
    for part in parts {
        for row in &part.rows.items {
            out.extend_from_slice(row.raw(&part.rows.source).as_bytes());
            out.extend_from_slice(row.id(&part.rows.source).as_bytes());
        }
    }
    write_size(&mut out, names.len())?;
    for path in names {
        write_text(&mut out, path)?;
    }
    out.extend_from_slice(&count.to_le_bytes());
    for row in parts.iter().flat_map(|part| &part.rows.items) {
        let (raw, id) = row.lengths();
        write_size(&mut out, raw)?;
        write_size(&mut out, id)?;
    }
    for i in 0..names.len() {
        let mut present = 0;
        for part in parts {
            let col = &part.columns[i];
            for cell in &col.cells {
                write_cell(&mut out, cell)?;
            }
            present += col.order.len();
        }
        write_size(&mut out, present)?;
        write_order(&mut out, parts, &offsets, i, narrow);
    }
    if !parts[0].composites.is_empty() {
        out.extend_from_slice(b"KEYS");
        write_size(&mut out, parts[0].composites.len())?;
        for c in &parts[0].composites {
            write_text(&mut out, &c.name)?;
            write_size(&mut out, c.fields.len())?;
            for &field in &c.fields {
                write_size(&mut out, field)?;
            }
        }
        size = out.len() as u64 + 16;
    }
    out.extend_from_slice(&arena.to_le_bytes());
    out.extend_from_slice(&checksum(&out).to_le_bytes());
    out.extend_from_slice(MAGIC);
    debug_assert_eq!(out.len() as u64, size);
    Ok(out)
}

impl Index {
    /// Serialize only live documents, their keys and the searchable columns.
    /// The result is a versioned binary cache that can be written with std::fs::write.
    pub fn snapshot(&self) -> Result<Vec<u8>> {
        encode(&[self])
    }

    /// Read and restore a trusted local snapshot with at most `workers` threads.
    /// On Unix, large files are read in parallel using positional reads.
    /// Invalid snapshots return [Error::InvalidSnapshot].
    pub fn open_snapshot(path: impl AsRef<std::path::Path>, workers: usize) -> Result<Self> {
        check_workers(workers)?;
        let mut file = std::fs::File::open(path)?;
        let len = usize::try_from(file.metadata()?.len())
            .ok()
            .filter(|&n| n <= isize::MAX as usize)
            .ok_or(Error::TooLarge)?;
        #[cfg(unix)]
        if workers > 1 && len >= 2 << 20 {
            return open_parallel(&file, len, workers).map_err(Error::from);
        }
        let mut data = Vec::with_capacity(len);
        std::io::Read::read_to_end(&mut file, &mut data)?;
        Self::from_snapshot_with_workers(data, workers)
    }

    /// Restore a trusted local snapshot. Indexed arrays rebuild their postings from saved spans.
    /// Checks the format, checksum, string boundaries, IDs and column order.
    /// For external data use Index::from_json, which validates JSON semantics.
    pub fn from_snapshot(bytes: Vec<u8>) -> Result<Self> {
        Self::from_snapshot_with_workers(bytes, 1)
    }

    /// Restore a snapshot with bounded parallelism. Check the directory and
    /// checksum concurrently, then validate each column and the ID table.
    /// The returned index owns its data and is immediately ready for writes.
    pub fn from_snapshot_with_workers(mut bytes: Vec<u8>, workers: usize) -> Result<Self> {
        check_workers(workers)?;
        let (body, version) = bytes.split_at(bytes.len().checked_sub(4).ok_or(InvalidSnapshot)?);
        let end = body.len().checked_sub(12).ok_or(InvalidSnapshot)?;
        let mut footer = Reader(&body[end..]);
        let arena = footer.word()? as usize;
        let expected = footer.wide()?;
        if arena > end || (version != MAGIC && version != LEGACY && version != V2 && version != V3)
        {
            return Err(InvalidSnapshot);
        }
        let checked = &body[..end + 4];
        let verify = || {
            let actual = if version == V2 {
                checksum(checked) ^ FORMAT_TAG
            } else if version == V3 {
                checksum(checked) ^ FORMAT_TAG ^ u32::from_le_bytes(*V3) as u64
            } else if version != LEGACY {
                checksum(checked)
            } else {
                fold_words(checked.len() as u64, checked)
            };
            if expected == actual {
                Ok(())
            } else {
                Err(InvalidSnapshot)
            }
        };
        let decode = || Self::decode_directory(&body[arena..end], arena, version == MAGIC);
        let Directory { mut index, orders } = if workers > 1 && arena >= 256 * 1024 {
            std::thread::scope(|scope| {
                let job = std::thread::Builder::new()
                    .spawn_scoped(scope, verify)
                    .map_err(|_| Error::WorkerFailed)?;
                let directory = decode();
                job.join().map_err(|_| Error::WorkerFailed)??;
                directory
            })?
        } else {
            verify()?;
            decode()?
        };
        let legacy_spans = version == V3;
        let upgrade = version == LEGACY || version == V2;
        bytes.truncate(arena);
        index.rows.source = String::from_utf8(bytes)
            .map_err(|_| InvalidSnapshot)?
            .into_boxed_str()
            .into();

        restore(
            &index.rows,
            &mut index.primary,
            &mut index.columns,
            &orders,
            workers,
            upgrade,
            legacy_spans.then_some(index.schema.as_ref()),
        )?;
        if upgrade {
            // Previous formats recorded every container as Missing.
            for r in 0..index.len() {
                if index
                    .columns
                    .iter()
                    .any(|c| matches!(c.cells[r], Cell::Missing))
                {
                    let cells = index
                        .schema
                        .document(index.rows.raw(r as u32))
                        .map_err(|_| InvalidSnapshot)?;
                    for (col, cell) in index.columns.iter_mut().zip(cells) {
                        if matches!(col.cells[r], Cell::Missing)
                            && matches!(cell, Cell::Object(_) | Cell::Pending(_))
                        {
                            col.cells[r] = cell;
                        }
                    }
                }
            }
            for col in &mut index.columns {
                col.rebuild_containers(&index.rows);
            }
        }
        index.rebuild_composites();
        Ok(index)
    }

    fn decode_directory(bytes: &[u8], arena: usize, compact: bool) -> Result<Directory> {
        let mut reader = Reader(bytes);

        let fields = reader.word()? as usize;
        if fields > reader.0.len() / 4 {
            return Err(InvalidSnapshot);
        }
        let paths = (0..fields)
            .map(|_| reader.text())
            .collect::<Result<Vec<_>>>()?;
        let mut index = Self::new(paths)?;
        let n = reader.word()? as usize;
        if n > arena || n > reader.0.len() / 8 {
            return Err(InvalidSnapshot);
        }
        let mut items = Vec::with_capacity(n);
        let mut offset = 0u32;
        for _ in 0..n {
            let raw = Span {
                start: offset,
                len: reader.word()?,
            };
            if raw.len == 0 {
                return Err(InvalidSnapshot);
            }
            offset = offset.checked_add(raw.len).ok_or(InvalidSnapshot)?;
            let key = Span {
                start: offset,
                len: reader.word()?,
            };
            offset = offset.checked_add(key.len).ok_or(InvalidSnapshot)?;
            items.push(Row::Bulk { raw, key });
        }
        if offset as usize != arena {
            return Err(InvalidSnapshot);
        }
        let mut orders = Vec::with_capacity(fields);
        for col in &mut index.columns {
            if n > reader.0.len() {
                return Err(InvalidSnapshot);
            }
            col.cells.reserve_exact(n);
            for _ in 0..n {
                col.cells.push(reader.cell()?);
            }
            let present = reader.word()? as usize;
            if present > n {
                return Err(InvalidSnapshot);
            }
            let ids = if compact && n <= 65536 {
                reader
                    .take(present.checked_mul(2).ok_or(InvalidSnapshot)?)?
                    .chunks_exact(2)
                    .map(|w| u16::from_le_bytes(w.try_into().unwrap()) as u32)
                    .collect()
            } else {
                reader
                    .take(present.checked_mul(4).ok_or(InvalidSnapshot)?)?
                    .chunks_exact(4)
                    .map(|w| u32::from_le_bytes(w.try_into().unwrap()))
                    .collect()
            };
            orders.push(ids);
        }
        if !reader.0.is_empty() {
            if reader.take(4)? != b"KEYS" {
                return Err(InvalidSnapshot);
            }
            let count = reader.word()? as usize;
            if count == 0 || count > reader.0.len() / 16 {
                return Err(InvalidSnapshot);
            }
            for _ in 0..count {
                let name = reader.text()?;
                let arity = reader.word()? as usize;
                if arity > fields || arity > reader.0.len() / 4 {
                    return Err(InvalidSnapshot);
                }
                let paths = (0..arity)
                    .map(|_| {
                        index
                            .schema
                            .names
                            .get(reader.word()? as usize)
                            .ok_or(InvalidSnapshot)
                    })
                    .collect::<Result<Vec<_>>>()?;
                if index.composites.iter().any(|c| c.name == name) {
                    return Err(InvalidSnapshot);
                }
                let c = crate::composite::Composite::define(&index.schema, name, paths)
                    .map_err(|_| InvalidSnapshot)?;
                index.composites.push(c);
            }
        }
        if !reader.0.is_empty() {
            return Err(InvalidSnapshot);
        }
        index.primary.reserve(n, &index.rows);
        index.rows.items = items;
        Ok(Directory { index, orders })
    }
}

fn restore(
    rows: &Rows,
    primary: &mut Primary,
    columns: &mut [Column],
    orders: &[Vec<u32>],
    workers: usize,
    legacy: bool,
    old_schema: Option<&crate::Schema>,
) -> Result<()> {
    // Establish valid UTF-8 boundaries before any thread accesses a row.
    for row in &rows.items {
        let Row::Bulk { raw, key } = row else {
            unreachable!()
        };
        section(&rows.source, *raw)?;
        section(&rows.source, *key)?;
    }
    if let Some(schema) = old_schema {
        // JIC3 represented a container without recording its byte span.
        // Recover every affected field in one selective parse per row.
        for r in 0..rows.items.len() {
            let legacy =
                |cell: &Cell| matches!(cell,Cell::Array(span)|Cell::Object(span) if span.len==0);
            if !columns.iter().any(|c| legacy(&c.cells[r])) {
                continue;
            }
            let doc = schema
                .document(rows.raw(r as u32))
                .map_err(|_| InvalidSnapshot)?;
            for (column, restored) in columns.iter_mut().zip(doc) {
                let cell = &mut column.cells[r];
                if !legacy(cell) {
                    continue;
                }
                if !matches!(
                    (&*cell, &restored),
                    (Cell::Array(_), Cell::Pending(_)) | (Cell::Object(_), Cell::Object(_))
                ) {
                    return Err(InvalidSnapshot);
                }
                *cell = restored;
            }
        }
    }
    if workers == 1 || columns.is_empty() || rows.items.len() < 1024 {
        restore_primary(primary, rows)?;
        restore_columns(columns, orders, rows, legacy)?;
    } else {
        std::thread::scope(|scope| -> Result<()> {
            let ids = std::thread::Builder::new()
                .spawn_scoped(scope, || restore_primary(primary, rows))
                .map_err(|_| Error::WorkerFailed)?;
            let result = crate::parallel::chunks(columns, workers - 1, |start, cols| {
                restore_columns(cols, &orders[start..], rows, legacy)
            });
            ids.join().map_err(|_| Error::WorkerFailed)??;
            result
        })?;
    }
    Ok(())
}

fn restore_primary(primary: &mut Primary, rows: &Rows) -> Result<()> {
    let n = rows.items.len() as u32;
    let hashes: Vec<_> = (0..n).map(|r| primary.fingerprint(rows.id(r))).collect();
    for r in 0..n {
        if primary.add_bulk(r, rows, &hashes).is_some() {
            return Err(InvalidSnapshot);
        }
    }
    Ok(())
}

fn restore_columns(
    columns: &mut [Column],
    orders: &[Vec<u32>],
    rows: &Rows,
    legacy: bool,
) -> Result<()> {
    for (col, sorted) in columns.iter_mut().zip(orders) {
        for (i, c) in col.cells.iter_mut().enumerate() {
            let json = rows.raw(i as u32);
            match c {
                Cell::Text(span, prefix) => {
                    *prefix = super::value::text_hint(section(json, *span)?, 0)
                }
                Cell::Object(span) => {
                    let text = section(json, *span)?;
                    if !text.starts_with('{') || !text.ends_with('}') {
                        return Err(InvalidSnapshot);
                    }
                }
                Cell::Array(span) => {
                    let items =
                        crate::parse::array_items(json, *span).map_err(|_| InvalidSnapshot)?;
                    *c = Cell::Pending(Box::new(crate::value::Array { raw: *span, items }));
                }
                _ => {}
            }
        }
        col.order = Order::restore(rows, &col.cells, sorted, legacy).ok_or(InvalidSnapshot)?;
        col.rebuild_containers(rows);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Op, Value};

    #[test]
    fn separate_directory_and_arena_have_the_same_checksum_at_every_boundary() {
        let bytes: Vec<_> = (0..160).map(|i| (i * 37) as u8).collect();
        for n in 0..=bytes.len() {
            let hash = checksum(&bytes[..n]);
            for i in 0..=n {
                assert_eq!(checksum_parts(&bytes[..i], &bytes[i..n]), hash);
            }
        }
    }

    #[test]
    fn version_one_snapshots_still_validate_before_loading() {
        let mut bytes = b"37old".to_vec();
        write_size(&mut bytes, 1).unwrap();
        write_text(&mut bytes, "*").unwrap();
        for n in [1, 2, 3] {
            write_size(&mut bytes, n).unwrap();
        }
        bytes.push(4);
        bytes.extend_from_slice(&37i64.to_le_bytes());
        for n in [1, 0, 5] {
            write_size(&mut bytes, n).unwrap();
        }
        let end = bytes.len();
        bytes.extend_from_slice(&[0; 12]);
        let old = fold_words(end as u64, &bytes[..end]);
        bytes[end..end + 8].copy_from_slice(&old.to_le_bytes());
        bytes[end + 8..].copy_from_slice(LEGACY);
        let reopened = Index::from_snapshot(bytes.clone()).unwrap();
        assert_eq!(reopened.get("old").unwrap().json, "37");
        bytes[1] ^= 1;
        assert!(Index::from_snapshot(bytes).is_err());
    }

    #[test]
    fn version_two_recovers_missing_container_slots_and_reorders_ties() {
        // A genuine old directory has no tags for containers. It records
        // equal values by row number, even when IDs are in reverse order.
        let mut bytes = Vec::new();
        let docs = [
            (r#"{"x":1,"tags":["b"]}"#, "z"),
            (r#"{"x":1,"tags":{}}"#, "a"),
        ];
        for (doc, id) in docs {
            bytes.extend_from_slice(doc.as_bytes());
            bytes.extend_from_slice(id.as_bytes());
        }
        let arena = bytes.len();
        write_size(&mut bytes, 2).unwrap();
        write_text(&mut bytes, "x").unwrap();
        write_text(&mut bytes, "tags").unwrap();
        write_size(&mut bytes, 2).unwrap();
        for (doc, id) in docs {
            write_size(&mut bytes, doc.len()).unwrap();
            write_size(&mut bytes, id.len()).unwrap();
        }
        for _ in 0..2 {
            write_cell(&mut bytes, &Cell::Int(1)).unwrap();
        }
        for n in [2, 0, 1] {
            write_size(&mut bytes, n).unwrap();
        }
        bytes.extend_from_slice(&[0, 0]);
        write_size(&mut bytes, 0).unwrap();
        write_size(&mut bytes, arena).unwrap();
        bytes.extend_from_slice(&(checksum(&bytes) ^ FORMAT_TAG).to_le_bytes());
        bytes.extend_from_slice(V2);
        let index = Index::from_snapshot(bytes).unwrap();
        assert_eq!(index.query().exists("tags").unwrap().count(), 2);
        assert_eq!(
            index.query().array_contains("tags", "b").unwrap().count(),
            1
        );
        assert_eq!(
            index
                .query()
                .order_by("x", crate::Direction::Asc)
                .unwrap()
                .collect()[0]
                .id,
            "a"
        );
        Index::from_snapshot(index.snapshot().unwrap()).unwrap();
    }

    #[test]
    fn version_three_recovers_the_original_container_slices() {
        let raw = r#"{"tags":["a",true],"meta":{"x":2}}"#;
        let mut bytes = raw.as_bytes().to_vec();
        bytes.push(b'x');
        let arena = bytes.len();
        write_size(&mut bytes, 2).unwrap();
        write_text(&mut bytes, "tags").unwrap();
        write_text(&mut bytes, "meta").unwrap();
        for n in [1, raw.len(), 1] {
            write_size(&mut bytes, n).unwrap();
        }
        bytes.push(10);
        write_size(&mut bytes, 2).unwrap();
        bytes.push(7);
        write_size(&mut bytes, raw.find(r#""a""#).unwrap() + 1).unwrap();
        write_size(&mut bytes, 1).unwrap();
        bytes.push(3);
        write_size(&mut bytes, 0).unwrap();
        bytes.push(9);
        write_size(&mut bytes, 0).unwrap();
        write_size(&mut bytes, arena).unwrap();
        let check = checksum(&bytes) ^ FORMAT_TAG ^ u32::from_le_bytes(*V3) as u64;
        bytes.extend_from_slice(&check.to_le_bytes());
        bytes.extend_from_slice(V3);
        let index = Index::from_snapshot(bytes).unwrap();
        assert_eq!(
            index.query().array_contains("tags", true).unwrap().count(),
            1
        );
        assert_eq!(
            index.query().project(["meta"]).unwrap()[0].values[0],
            crate::ProjectedValue::Object(r#"{"x":2}"#)
        );
    }

    #[test]
    fn loaded_indexes_remain_mutable_and_keep_raw_documents() {
        let input = r#"[{"i":1,"x":"\ud83d\ude03","k":1.25},{"i":2,"k":-4},{"i":"a","x":false},{"i":4,"x":null}]"#;
        let mut i = Index::from_json(["x", "k"], "i", input.into(), 2).unwrap();
        i.remove("2");
        i.insert("escaped\n🔑", r#"{"x":"Y","k":18446744073709551615}"#)
            .unwrap();
        let data = i.snapshot().unwrap();
        let mut copy = Index::from_snapshot(data.clone()).unwrap();
        assert_eq!(copy.snapshot().unwrap(), data);
        assert_eq!(copy.query().filter("k", Op::Gt, 0).unwrap().count(), 2);
        assert_eq!(
            copy.query()
                .filter("x", Op::Eq, Value::Null)
                .unwrap()
                .count(),
            1
        );
        assert_eq!(
            copy.query().filter("x", Op::Eq, "😃").unwrap().collect()[0].id,
            "1"
        );
        assert!(copy.remove("escaped\n🔑"));
        assert!(!copy.insert("1", r#"{"x":true}"#).unwrap());
        assert_eq!(copy.query().filter("k", Op::Gt, 0).unwrap().count(), 0);
        let empty = Index::new(["*"]).unwrap();
        assert!(
            Index::from_snapshot(empty.snapshot().unwrap())
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn truncated_damaged_and_structurally_invalid_snapshots_fail_cleanly() {
        let data = Index::from_json(["x"], "i", r#"[{"i":1,"x":"é"},{"i":2,"x":"Z"}]"#.into(), 1)
            .unwrap()
            .snapshot()
            .unwrap();
        for n in 0..data.len() {
            assert!(Index::from_snapshot(data[..n].to_vec()).is_err());
            let mut damaged = data.clone();
            damaged[n] ^= 1;
            assert!(Index::from_snapshot(damaged).is_err());
        }
        let end = data.len() - 12;
        let mut damaged = data;
        damaged[end - 8..end - 4].copy_from_slice(&u32::MAX.to_le_bytes());
        let check = checksum(&damaged[..end]);
        damaged[end..end + 8].copy_from_slice(&check.to_le_bytes());
        assert!(Index::from_snapshot(damaged).is_err());
    }
}
