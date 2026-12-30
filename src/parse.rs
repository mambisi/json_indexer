use super::{Cell, Error, Result, Row, Span};
use std::ops::Range;

const DEPTH: usize = 128;

#[derive(Default)]
struct Node {
    slot: Option<usize>,
    children: Vec<(String, Node)>,
    positions: Vec<(usize, usize)>,
}

impl Node {
    fn add(&mut self, path: &str, slot: usize) -> Result<()> {
        let mut node = self;
        if path != "*" {
            for (depth, part) in path.split('.').enumerate() {
                if part.is_empty() || depth >= DEPTH {
                    return Err(Error::InvalidPath(path.into()));
                }
                let i = node
                    .children
                    .iter()
                    .position(|(k, _)| k == part)
                    .unwrap_or_else(|| {
                        node.children.push((part.to_owned(), Node::default()));
                        node.children.len() - 1
                    });
                node = &mut node.children[i].1;
            }
        }
        if node.slot.replace(slot).is_some() {
            return Err(Error::InvalidPath(path.into()));
        }
        Ok(())
    }

    // Compile canonical array positions once. A numeric object member
    // remains addressable by name, including non-canonical names like "01".
    fn compile(&mut self) {
        if self.children.len() > 8 {
            self.children.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        }
        for (i, (key, node)) in self.children.iter_mut().enumerate() {
            if (key == "0" || key.as_bytes()[0].is_ascii_digit() && !key.starts_with('0'))
                && let Ok(pos) = key.parse::<usize>()
            {
                self.positions.push((pos, i));
            }
            node.compile();
        }
        self.positions.sort_unstable();
    }

    fn child(&self, name: &[u8]) -> Option<&Node> {
        if self.children.len() > 8 {
            let at = self
                .children
                .binary_search_by(|(key, _)| key.as_bytes().cmp(name))
                .ok()?;
            return Some(&self.children[at].1);
        }
        self.children
            .iter()
            .find(|(k, _)| k.as_bytes() == name)
            .map(|(_, n)| n)
    }

    // Repeated member names replace their entire old subtree.
    fn clear(&self, cells: &mut [Cell]) {
        if let Some(slot) = self.slot {
            cells[slot] = Cell::Missing;
        }
        for (_, child) in &self.children {
            child.clear(cells);
        }
    }
}

pub(super) struct Schema {
    pub names: Vec<String>,
    root: Node,
}

impl Schema {
    pub fn new(paths: impl IntoIterator<Item = impl AsRef<str>>) -> Result<Self> {
        let mut root = Node::default();
        let mut names = Vec::new();
        for path in paths {
            let name = path.as_ref();
            root.add(name, names.len())?;
            names.push(name.to_owned());
        }
        root.compile();
        Ok(Self { names, root })
    }

    #[inline]
    pub fn field(&self, path: &str) -> Result<usize> {
        if self.names.len() > 16 {
            let node = if path == "*" {
                Some(&self.root)
            } else {
                path.split('.')
                    .try_fold(&self.root, |node, key| node.child(key.as_bytes()))
            };
            return node
                .and_then(|n| n.slot)
                .ok_or_else(|| Error::UnknownField(path.to_owned()));
        }
        self.names
            .iter()
            .position(|p| p == path)
            .ok_or_else(|| Error::UnknownField(path.to_owned()))
    }

    pub fn document(&self, json: &str) -> Result<Vec<Cell>> {
        let mut cells = blank(self.names.len());
        self.extract(json, &mut cells, true)?;
        Ok(cells)
    }

    pub fn project(&self, json: &str, cells: &mut Vec<Cell>) -> Result<()> {
        cells.clear();
        cells.resize_with(self.names.len(), Cell::default);
        self.extract(json, cells, false)
    }

    fn extract(&self, json: &str, cells: &mut [Cell], members: bool) -> Result<()> {
        if json.len() > u32::MAX as usize {
            return Err(Error::TooLarge);
        }
        let mut p = Parser::new(json, 0..json.len());
        p.members = members;
        p.value(Some(&self.root), cells, 0, None)?;
        p.ws();
        if p.pos != json.len() {
            return p.error("Trailing bytes after document");
        }
        Ok(())
    }

    pub fn array(
        &self,
        input: &str,
        id: &str,
        workers: usize,
        primary: &super::Primary,
    ) -> Result<Vec<Chunk>> {
        if input.len() > u32::MAX as usize {
            return Err(Error::TooLarge);
        }
        let mut paths: Vec<&str> = self.names.iter().map(String::as_str).collect();
        let id_slot = self.field(id).unwrap_or_else(|_| {
            paths.push(id);
            self.names.len()
        });
        let schema = Schema::new(paths)?;
        let ranges = split_array(input, workers)?;
        let parse =
            |range| Parser::new(input, range).chunk(&schema, id_slot, self.names.len(), primary);
        if ranges.len() <= 1 {
            return ranges.into_iter().map(parse).collect();
        }
        let full = ranges.first().unwrap().start..ranges.last().unwrap().end;
        let result = std::thread::scope(|s| {
            let mut jobs = Vec::new();
            let mut ranges = ranges.into_iter();
            let first = ranges.next().unwrap();
            for range in ranges {
                jobs.push(
                    std::thread::Builder::new()
                        .spawn_scoped(s, move || parse(range))
                        .map_err(|_| Error::WorkerFailed)?,
                );
            }
            let mut chunks = Vec::with_capacity(jobs.len() + 1);
            chunks.push(parse(first)?);
            for job in jobs {
                chunks.push(job.join().map_err(|_| Error::WorkerFailed)??);
            }
            Ok(chunks)
        });
        // A tentative cut inside a nested value will fail validation. Retry
        // unsplit for the correct result and the original source location.
        match result {
            Err(Error::Json { .. }) => parse(full).map(|part| vec![part]),
            other => other,
        }
    }
}

pub(super) struct Chunk {
    pub raw_bytes: usize,
    pub rows: Vec<Row>,
    pub hashes: Vec<u32>,
    pub columns: Vec<Vec<Cell>>,
}

fn blank(count: usize) -> Vec<Cell> {
    std::iter::repeat_with(Cell::default).take(count).collect()
}

fn space(b: u8) -> bool {
    matches!(b, b' ' | b'\t' | b'\r' | b'\n')
}

// At a top-level comma, the next few records cannot close more containers
// than they open. A surplus close reveals a nested separator. The bounded
// lookahead only chooses cuts. Parsing still validates every byte.
fn enclosing_close(b: &[u8], start: usize) -> Option<usize> {
    let b = &b[..b.len().min(start.saturating_add(4096))];
    let mut i = start;
    let mut depth = 0;
    while i < b.len() {
        match b[i] {
            b'{' | b'[' => depth += 1,
            b'}' | b']' if depth == 0 => return Some(i),
            b'}' | b']' => depth -= 1,
            b'"' => loop {
                i = special(b, i + 1);
                match b.get(i)? {
                    b'"' => break,
                    b'\\' => i += 1,
                    _ => return None,
                }
            },
            _ => {}
        }
        i += 1;
    }
    None
}

// Guess record boundaries near equal byte offsets. Each worker must parse
// its entire nonempty slice as a comma-separated sequence of JSON values.
// Joining validated sequences at the original commas recovers the array.
// No guess can bypass validation, even for nested or escaped delimiters.
fn split_array(input: &str, workers: usize) -> Result<Vec<Range<usize>>> {
    let b = input.as_bytes();
    let open = b.iter().position(|&x| !space(x)).unwrap_or(b.len());
    if b.get(open) != Some(&b'[') {
        return Err(Error::Json {
            offset: open,
            reason: "Expected a JSON array",
        });
    }
    let end = b.iter().rposition(|&x| !space(x)).unwrap();
    if b[end] != b']' {
        return Err(Error::Json {
            offset: end,
            reason: "Expected closing bracket",
        });
    }
    let mut start = open + 1;
    if b[start..end].iter().all(|&x| space(x)) {
        return Ok(Vec::new());
    }
    let mut ranges = Vec::new();
    if workers > 1 {
        let step = (end - start).div_ceil(workers);
        let mut target = start + step;
        while target < end && ranges.len() + 1 < workers {
            let mut i = target;
            while i < end {
                if b[i] == b',' {
                    let mut before = i;
                    while before > start && space(b[before - 1]) {
                        before -= 1;
                    }
                    if before > start && matches!(b[before - 1], b'}' | b']') {
                        let mut after = i + 1;
                        while after < end && space(b[after]) {
                            after += 1;
                        }
                        if after < end && matches!(b[after], b'{' | b'[') {
                            if let Some(close) = enclosing_close(&b[..end], after) {
                                i = close + 1;
                                continue;
                            }
                            break;
                        }
                    }
                }
                i += 1;
            }
            if i >= end {
                break;
            }
            ranges.push(start..i);
            start = i + 1;
            target = start + step;
        }
    }
    ranges.push(start..end);
    Ok(ranges)
}

// Eight bytes at a time, without unaligned loads or reading past the slice.
// A high bit flags a control byte, quote or backslash somewhere in the word.
#[inline]
fn special(b: &[u8], mut i: usize) -> usize {
    const ONES: u64 = 0x0101010101010101;
    const HIGH: u64 = ONES * 128;
    while i + 8 <= b.len() {
        let word = u64::from_le_bytes(b[i..i + 8].try_into().unwrap());
        let q = word ^ (ONES * u64::from(b'"'));
        let s = word ^ (ONES * u64::from(b'\\'));
        let flags =
            (word.wrapping_sub(ONES * 32) | q.wrapping_sub(ONES) | s.wrapping_sub(ONES)) & !word;
        // A borrow can flag a later byte, never one before the first match.
        if flags & HIGH != 0 {
            return i + (flags & HIGH).trailing_zeros() as usize / 8;
        }
        i += 8;
    }
    while i < b.len() && b[i] >= 32 && b[i] != b'"' && b[i] != b'\\' {
        i += 1;
    }
    i
}

// Removal and re-linking after a move touch only the old array slice.
// Keep offsets relative to the owning document even for nested arrays.
pub(crate) fn array_items(json: &str, raw: Span) -> Result<Vec<Cell>> {
    let start = raw.start as usize;
    let end = start + raw.len as usize;
    if json.get(start..end).is_none() || json.as_bytes().get(start) != Some(&b'[') {
        return Err(Error::InvalidSnapshot);
    }
    let mut p = Parser::new(json, start..end);
    let node = Node {
        slot: Some(0),
        ..Node::default()
    };
    let mut cells = [Cell::Missing];
    p.value(Some(&node), &mut cells, 0, None)?;
    let [Cell::Pending(array)] = cells else {
        return Err(Error::InvalidSnapshot);
    };
    if p.pos != end {
        return Err(Error::InvalidSnapshot);
    }
    Ok(array.items)
}

struct Parser<'a> {
    input: &'a str,
    bytes: &'a [u8],
    pos: usize,
    base: usize,
    id_slot: Option<usize>,
    numeric_key: Option<Span>,
    members: bool,
}

impl<'a> Parser<'a> {
    fn new(input: &'a str, range: Range<usize>) -> Self {
        Self {
            input,
            bytes: &input.as_bytes()[..range.end],
            pos: range.start,
            base: 0,
            id_slot: None,
            numeric_key: None,
            members: true,
        }
    }

    fn error<T>(&self, reason: &'static str) -> Result<T> {
        Err(Error::Json {
            offset: self.pos,
            reason,
        })
    }

    fn chunk(
        mut self,
        schema: &Schema,
        id: usize,
        count: usize,
        primary: &super::Primary,
    ) -> Result<Chunk> {
        let start = self.pos;
        self.id_slot = Some(id);
        let mut cells = blank(schema.names.len());
        let mut raw_bytes = 0;
        let mut rows = Vec::new();
        let mut hashes = Vec::new();
        let mut columns: Vec<Vec<Cell>> = (0..count).map(|_| Vec::new()).collect();
        loop {
            self.ws();
            self.base = self.pos;
            self.value(Some(&schema.root), &mut cells, 0, None)?;
            let raw = Span::new(self.base, self.pos - self.base);
            raw_bytes += raw.len as usize;
            let row = match &cells[id] {
                Cell::Text(span, _) => Row::Bulk {
                    raw,
                    key: Span::new(self.base + span.start as usize, span.len as usize),
                },
                Cell::Decoded(_) if id >= count => {
                    let Cell::Decoded(id) = std::mem::take(&mut cells[id]) else {
                        unreachable!()
                    };
                    Row::DecodedKey { raw, id }
                }
                Cell::Decoded(key) => Row::DecodedKey {
                    raw,
                    id: key.clone(),
                },
                Cell::Int(_) | Cell::UInt(_) => Row::Bulk {
                    raw,
                    key: self.numeric_key.unwrap(),
                },
                _ => {
                    return Err(Error::Json {
                        offset: self.base,
                        reason: "Expected a string or integer document ID",
                    });
                }
            };
            hashes.push(primary.fingerprint(row.id(self.input)));
            rows.push(row);
            if rows.len() == 64 {
                // Approximate remaining document count using this worker's
                // first records. Bound any speculative allocation.
                let remaining = self.bytes.len() - self.pos;
                let extra = remaining.saturating_mul(68) / (self.pos - start);
                let row_bytes = size_of::<Row>() + size_of::<u32>() + count * size_of::<Cell>();
                let extra = extra.min(4 * 1024 * 1024 / row_bytes);
                rows.reserve_exact(extra);
                hashes.reserve_exact(extra);
                for col in &mut columns {
                    col.reserve_exact(extra + 1);
                }
            }
            for (col, cell) in columns.iter_mut().zip(&mut cells) {
                col.push(std::mem::take(cell));
            }
            if id >= count {
                cells[id] = Cell::Missing;
            }
            self.ws();
            if self.pos == self.bytes.len() {
                break;
            }
            if !self.take(b',') {
                return self.error("Expected comma between documents");
            }
        }
        Ok(Chunk {
            raw_bytes,
            rows,
            columns,
            hashes,
        })
    }

    #[inline]
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }
    #[inline]
    fn take(&mut self, b: u8) -> bool {
        if self.peek() == Some(b) {
            self.pos += 1;
            true
        } else {
            false
        }
    }
    #[inline]
    fn ws(&mut self) {
        while self.peek().is_some_and(space) {
            self.pos += 1;
        }
    }

    fn value(
        &mut self,
        node: Option<&Node>,
        cells: &mut [Cell],
        depth: usize,
        capture: Option<&mut Vec<Cell>>,
    ) -> Result<()> {
        if depth > DEPTH {
            return self.error("JSON nesting exceeds 128");
        }
        self.ws();
        let start = self.pos;
        let slot = node.and_then(|n| n.slot);
        let children = node.filter(|n| !n.children.is_empty());
        let cell = match self.peek() {
            Some(b'{') => {
                self.pos += 1;
                self.ws();
                if !self.take(b'}') {
                    loop {
                        if !self.take(b'"') {
                            return self.error("Expected object key");
                        }
                        let (key, decoded) = self.string(children.is_some())?;
                        let child = children.and_then(|n| {
                            let name =
                                decoded.as_ref().map(String::as_bytes).unwrap_or_else(|| {
                                    let start = key.start as usize;
                                    &self.bytes[start..start + key.len as usize]
                                });
                            n.child(name)
                        });
                        if let Some(n) = child
                            && !n.children.is_empty()
                        {
                            n.clear(cells);
                        }
                        self.ws();
                        if !self.take(b':') {
                            return self.error("Expected colon after key");
                        }
                        // Most object members are scalar strings. Consume them
                        // here to avoid another recursive frame. At the depth
                        // limit the general path must reject every child.
                        if depth < DEPTH && self.take(b'"') {
                            self.text(child.and_then(|n| n.slot), cells)?;
                        } else {
                            self.value(child, cells, depth + 1, None)?;
                        }
                        self.ws();
                        if self.take(b'}') {
                            break;
                        }
                        if !self.take(b',') {
                            return self.error("Expected comma or closing brace");
                        }
                        self.ws();
                    }
                }
                Cell::Object(Span::new(start - self.base, self.pos - start))
            }
            Some(b'[') => {
                let mut members = (self.members && slot.is_some()).then(Vec::new);
                self.pos += 1;
                self.ws();
                if !self.take(b']') {
                    let mut i = 0;
                    let mut positions = children
                        .into_iter()
                        .flat_map(|node| {
                            node.positions
                                .iter()
                                .map(|&(pos, at)| (pos, &node.children[at].1))
                        })
                        .peekable();
                    loop {
                        let child = positions.next_if(|&(pos, _)| pos == i).map(|(_, n)| n);
                        self.value(child, cells, depth + 1, members.as_mut())?;
                        i += 1;
                        self.ws();
                        if self.take(b']') {
                            break;
                        }
                        if !self.take(b',') {
                            return self.error("Expected comma or closing bracket");
                        }
                    }
                }
                match members {
                    Some(items) => Cell::Pending(Box::new(super::value::Array {
                        raw: Span::new(start - self.base, self.pos - start),
                        items,
                    })),
                    None if slot.is_some() => {
                        Cell::Array(Span::new(start - self.base, self.pos - start))
                    }
                    None => Cell::Missing,
                }
            }
            Some(b'"') => {
                self.pos += 1;
                self.text_cell(slot.is_some() || capture.is_some())?
            }
            Some(b'-' | b'0'..=b'9') => {
                let start = self.pos;
                let number = self.number(slot.is_some() || capture.is_some())?;
                if slot.is_some() && slot == self.id_slot {
                    let skip = usize::from(&self.input[start..self.pos] == "-0");
                    self.numeric_key = Some(Span::new(start + skip, self.pos - start - skip));
                }
                number
            }
            Some(b't') => {
                self.literal(b"true")?;
                Cell::Bool(true)
            }
            Some(b'f') => {
                self.literal(b"false")?;
                Cell::Bool(false)
            }
            Some(b'n') => {
                self.literal(b"null")?;
                Cell::Null
            }
            _ => return self.error("Expected a JSON value"),
        };
        // An indexed array owns just its direct scalar members. Indexed
        // positions such as tags.0 can independently use the same value.
        if let Some(out) = capture
            && cell.scalar()
        {
            if let Some(i) = slot {
                cells[i] = cell.clone();
            }
            out.push(cell);
        } else if let Some(i) = slot {
            cells[i] = cell;
        }
        Ok(())
    }

    #[inline]
    fn text(&mut self, slot: Option<usize>, cells: &mut [Cell]) -> Result<()> {
        let text = self.text_cell(slot.is_some())?;
        if let Some(i) = slot {
            cells[i] = text;
        }
        Ok(())
    }

    #[inline]
    fn text_cell(&mut self, wanted: bool) -> Result<Cell> {
        let (s, decoded) = self.string(wanted)?;
        if !wanted {
            return Ok(Cell::Missing);
        }
        if let Some(text) = decoded {
            return Ok(Cell::Decoded(Box::new(text)));
        }
        let start = s.start as usize;
        let prefix = super::value::first_word(&self.bytes[start..self.pos - 1], 0);
        Ok(Cell::Text(
            Span::new(start - self.base, s.len as usize),
            (prefix >> 1) | (1 << 31),
        ))
    }

    fn literal(&mut self, expected: &[u8]) -> Result<()> {
        if !self.bytes[self.pos..].starts_with(expected) {
            return self.error("Invalid JSON literal");
        }
        self.pos += expected.len();
        Ok(())
    }

    fn digits(&mut self) -> Result<()> {
        let start = self.pos;
        while matches!(self.peek(), Some(b'0'..=b'9')) {
            self.pos += 1;
        }
        if self.pos == start {
            return self.error("Expected digit");
        }
        Ok(())
    }

    fn number(&mut self, wanted: bool) -> Result<Cell> {
        let start = self.pos;
        self.take(b'-');
        if !self.take(b'0') {
            self.digits()?;
        }
        let mut decimal = self.take(b'.');
        if decimal {
            self.digits()?;
        }
        if self.take(b'e') || self.take(b'E') {
            decimal = true;
            if !self.take(b'-') {
                self.take(b'+');
            }
            self.digits()?;
        }
        if !wanted {
            return Ok(Cell::Missing);
        }
        let text = &self.input[start..self.pos];
        if decimal {
            if let Ok(n) = text.parse::<f64>()
                && n.is_finite()
            {
                return Ok(Cell::Float(n));
            }
        } else if let Ok(n) = text.parse::<i64>() {
            return Ok(Cell::Int(n));
        } else if let Ok(n) = text.parse::<u64>() {
            return Ok(Cell::UInt(n));
        }
        self.error("Indexed number out of range")
    }

    #[inline]
    fn string(&mut self, decode: bool) -> Result<(Span, Option<String>)> {
        let start = self.pos;
        let end = special(self.bytes, start);
        if self.bytes.get(end) == Some(&b'"') {
            self.pos = end + 1;
            return Ok((Span::new(start, end - start), None));
        }
        self.pos = end;
        self.escaped(start, decode)
    }

    fn escaped(&mut self, start: usize, decode: bool) -> Result<(Span, Option<String>)> {
        let mut segment = start;
        let mut decoded: Option<String> = None;
        loop {
            if let Some(s) = &mut decoded {
                s.push_str(&self.input[segment..self.pos]);
            }
            if self.take(b'"') {
                return Ok((Span::new(start, self.pos - start - 1), decoded));
            }
            if !self.take(b'\\') {
                return self.error("Unterminated string or unescaped control byte");
            }
            let escape = self.pos - 1;
            let ch = match self.peek() {
                Some(c @ (b'"' | b'\\' | b'/')) => {
                    self.pos += 1;
                    char::from(c)
                }
                Some(b'b') => {
                    self.pos += 1;
                    '\x08'
                }
                Some(b'f') => {
                    self.pos += 1;
                    '\x0c'
                }
                Some(b'n') => {
                    self.pos += 1;
                    '\n'
                }
                Some(b'r') => {
                    self.pos += 1;
                    '\r'
                }
                Some(b't') => {
                    self.pos += 1;
                    '\t'
                }
                Some(b'u') => {
                    self.pos += 1;
                    let mut n = self.hex()?;
                    if (0xd800..=0xdbff).contains(&n) {
                        if !self.take(b'\\') || !self.take(b'u') {
                            return self.error("Expected low surrogate");
                        }
                        let low = self.hex()?;
                        if !(0xdc00..=0xdfff).contains(&low) {
                            return self.error("Invalid low surrogate");
                        }
                        n = 0x10000 + ((n - 0xd800) << 10) + (low - 0xdc00);
                    }
                    match char::from_u32(n) {
                        Some(c) => c,
                        None => return self.error("Unpaired surrogate"),
                    }
                }
                _ => return self.error("Invalid escape"),
            };
            if decode {
                let s = decoded.get_or_insert_with(|| self.input[start..escape].to_owned());
                s.push(ch);
            }
            segment = self.pos;
            self.pos = special(self.bytes, self.pos);
        }
    }

    fn hex(&mut self) -> Result<u32> {
        let mut n = 0;
        for _ in 0..4 {
            let Some(d) = self.peek().and_then(|b| char::from(b).to_digit(16)) else {
                return self.error("Invalid Unicode escape");
            };
            n = n * 16 + d;
            self.pos += 1;
        }
        Ok(n)
    }
}

#[cfg(test)]
mod tests {
    use super::special;

    #[test]
    fn nested_record_separators_still_allow_parallel_parsing() {
        let doc = r#"{"id":7,"nested":[{"s":"\" ] }"}, {"n":2},{"n":3}]}"#;
        let input = format!("[{}]", vec![doc; 113].join(","));
        let schema = super::Schema::new(["nested.2.n"]).unwrap();
        let chunks = schema
            .array(&input, "id", 8, &super::super::Primary::default())
            .unwrap();
        assert_eq!(chunks.len(), 8);
        assert_eq!(chunks.iter().map(|c| c.rows.len()).sum::<usize>(), 113);
        let invalid = input.replacen(r#""n":2"#, r#""n":2,"#, 1);
        for workers in [1, 8] {
            assert!(
                schema
                    .array(&invalid, "id", workers, &super::super::Primary::default())
                    .is_err()
            );
        }
    }

    #[test]
    fn word_scanner_matches_a_byte_at_a_time_even_across_borrows() {
        let mut seed = 0x9382716_u64;
        for len in 0..96 {
            for _ in 0..1000 {
                let mut bytes = [0u8; 96];
                for b in &mut bytes[..len] {
                    seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
                    *b = (seed >> 32) as u8;
                }
                let s = &bytes[..len];
                let pos = s
                    .iter()
                    .position(|&b| b < 32 || b == b'"' || b == b'\\')
                    .unwrap_or(s.len());
                assert_eq!(special(s, 0), pos);
            }
        }
        for pos in 0..24 {
            for b in 0..=u8::MAX {
                let mut bytes = [b' '; 32];
                bytes[pos] = b;
                let expected = if b < 32 || b == b'"' || b == b'\\' {
                    pos
                } else {
                    32
                };
                assert_eq!(special(&bytes, 0), expected);
            }
        }
    }
}
