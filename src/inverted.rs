//! Positional text index, built only for queried columns. A posting packs
//! (row number, token ordinal) into one word. Both components are bounded
//! by the checked document and row limits.
use crate::{Cell, Column, Error, Index, Result, Rows, Value, table::Table, value::Key};
use std::ops::Range;

/// Which tokens a full-text query requires.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum MatchMode {
    /// Require every distinct query token in any order.
    All,
    /// Require at least one query token.
    Any,
    /// Require consecutive tokens in query order, including repetitions.
    Phrase,
}

fn tokenize(text: &str, mut emit: impl FnMut(&str)) {
    let mut buffer = String::new();
    for token in text
        .split(|c: char| !c.is_alphanumeric())
        .filter(|s| !s.is_empty())
    {
        if token
            .bytes()
            .all(|b| b.is_ascii() && !b.is_ascii_uppercase())
        {
            emit(token);
        } else {
            buffer.clear();
            buffer.extend(token.chars().flat_map(char::to_lowercase));
            emit(&buffer);
        }
    }
}

pub(crate) struct Words {
    pub terms: Vec<String>,
    mode: MatchMode,
}

impl Words {
    pub fn new(text: &str, mode: MatchMode) -> Result<Self> {
        let mut terms = Vec::new();
        tokenize(text, |t| terms.push(t.to_owned()));
        if terms.is_empty() {
            return Err(Error::InvalidQuery(
                "Full-text search needs at least one word",
            ));
        }
        if mode != MatchMode::Phrase {
            terms.sort_unstable();
            terms.dedup();
        }
        Ok(Self { terms, mode })
    }
}

#[derive(Default)]
pub(crate) struct Term {
    positions: Vec<u64>,
    docs: usize,
}

impl Term {
    fn insert(&mut self, row: u32, ordinal: u32) {
        let key = ((row as u64) << 32) | u64::from(ordinal);
        let at = if self.positions.last().is_none_or(|&v| v < key) {
            self.positions.len()
        } else {
            self.positions.partition_point(|&v| v < key)
        };
        // New positions for a given row arrive in ascending order, after
        // removal of all its old positions.
        if at == 0 || self.positions[at - 1] >> 32 != row as u64 {
            self.docs += 1;
        }
        self.positions.insert(at, key);
    }
    fn range(&self, row: u32) -> Range<usize> {
        let start = self
            .positions
            .partition_point(|&v| v >> 32 < u64::from(row));
        let end = start + self.positions[start..].partition_point(|&v| v >> 32 == u64::from(row));
        start..end
    }
    pub(crate) fn frequency(&self, row: u32) -> usize {
        let start = self.positions.partition_point(|&v| v >> 32 < row as u64);
        let rest = &self.positions[start..];
        if rest.first().is_none_or(|&v| v >> 32 != row as u64) {
            return 0;
        }
        // Most terms occur just once in a short document.
        if rest.get(1).is_none_or(|&v| v >> 32 != row as u64) {
            return 1;
        }
        2 + rest[2..].partition_point(|&v| v >> 32 == row as u64)
    }
    fn remove(&mut self, row: u32) {
        let range = self.range(row);
        if !range.is_empty() {
            self.positions.drain(range);
            self.docs -= 1;
        }
    }
    fn contains(&self, row: u32) -> bool {
        self.positions
            .binary_search_by_key(&row, |&v| (v >> 32) as u32)
            .is_ok()
    }
    fn rows(&self) -> impl Iterator<Item = u32> + '_ {
        let mut last = None;
        self.positions.iter().filter_map(move |&v| {
            let row = (v >> 32) as u32;
            (last.replace(row) != Some(row)).then_some(row)
        })
    }
}

#[derive(Default)]
pub(crate) struct Inverted {
    terms: Table<Key, Term>,
    lengths: Vec<u32>,
    pub docs: usize,
    pub total: u64,
}

impl Column {
    pub fn inverted(&self, rows: &Rows) -> &Inverted {
        self.words
            .get_or_init(|| Box::new(Inverted::build(rows, &self.cells)))
    }
}

impl Inverted {
    fn build(rows: &Rows, cells: &[Cell]) -> Self {
        let mut index = Self::default();
        for (r, cell) in cells.iter().enumerate() {
            index.insert(r as u32, cell.read(rows, r as u32));
        }
        index
    }

    pub fn insert(&mut self, row: u32, value: Option<Value<'_>>) {
        let Some(Value::Text(s)) = value else {
            return;
        };
        let mut n = 0;
        tokenize(s, |t| {
            self.terms
                .get_or_insert(Some(Value::Text(t)), || Key::Text(t.into()))
                .insert(row, n);
            n += 1;
        });
        if self.lengths.len() <= row as usize {
            self.lengths.resize(row as usize + 1, 0);
        }
        self.lengths[row as usize] = n;
        self.total += n as u64;
        self.docs += 1;
    }

    pub fn remove(&mut self, row: u32, value: Option<Value<'_>>) {
        let Some(Value::Text(s)) = value else {
            return;
        };
        self.total -= u64::from(std::mem::take(&mut self.lengths[row as usize]));
        self.docs -= 1;
        tokenize(s, |t| {
            self.terms.edit(Some(Value::Text(t)), |term| {
                term.remove(row);
                term.docs == 0
            });
        });
    }

    pub fn len(&self, row: u32) -> u32 {
        self.lengths[row as usize]
    }
    pub(crate) fn term(&self, word: &str) -> Option<&Term> {
        self.terms.get(Some(Value::Text(word)))
    }
    pub fn upper_bound(&self, words: &Words) -> usize {
        let counts = words.terms.iter().map(|w| self.df(w));
        match words.mode {
            MatchMode::Any => counts.fold(0, usize::saturating_add).min(self.docs),
            MatchMode::All | MatchMode::Phrase => counts.min().unwrap_or(0),
        }
    }

    pub fn df(&self, word: &str) -> usize {
        self.term(word).map_or(0, |t| t.docs)
    }

    fn phrase(&self, words: &Words, row: u32) -> bool {
        let Some(first) = self.term(&words.terms[0]) else {
            return false;
        };
        first.positions[first.range(row)].iter().any(|&start| {
            words.terms.iter().enumerate().skip(1).all(|(i, word)| {
                let Some(at) = start.checked_add(i as u64) else {
                    return false;
                };
                at >> 32 == row as u64
                    && self
                        .term(word)
                        .is_some_and(|t| t.positions.binary_search(&at).is_ok())
            })
        })
    }

    pub fn matches(&self, words: &Words, row: u32) -> bool {
        let found = |t: &String| self.term(t).is_some_and(|term| term.contains(row));
        match words.mode {
            MatchMode::Any => words.terms.iter().any(found),
            MatchMode::All => words.terms.iter().all(found),
            MatchMode::Phrase => self.phrase(words, row),
        }
    }

    pub fn visit(&self, words: &Words, mut send: impl FnMut(u32) -> bool) -> bool {
        if words.terms.len() == 1 {
            return self
                .term(&words.terms[0])
                .is_none_or(|t| t.rows().all(send));
        }
        if words.mode == MatchMode::Any {
            let mut seen = vec![0u64; self.lengths.len().div_ceil(64)];
            for term in words.terms.iter().filter_map(|s| self.term(s)) {
                for row in term.rows() {
                    let bits = &mut seen[row as usize / 64];
                    let bit = 1u64 << (row % 64);
                    if *bits & bit == 0 {
                        *bits |= bit;
                        if !send(row) {
                            return false;
                        }
                    }
                }
            }
            return true;
        }
        let Some(terms) = words
            .terms
            .iter()
            .map(|t| self.term(t))
            .collect::<Option<Vec<_>>>()
        else {
            return true;
        };
        if words.mode == MatchMode::Phrase {
            return visit_phrase(&terms, send);
        }
        let rare = terms.iter().min_by_key(|t| t.docs).unwrap();
        rare.rows().all(|row| {
            !terms
                .iter()
                .all(|&t| std::ptr::eq(t, *rare) || t.contains(row))
                || send(row)
        })
    }
}

// Anchor at the least frequent token. Subtract the query offset within
// the document only. Neither side of a phrase can cross a row boundary.
fn visit_phrase(terms: &[&Term], mut send: impl FnMut(u32) -> bool) -> bool {
    let (offset, anchor) = terms
        .iter()
        .enumerate()
        .min_by_key(|(_, t)| t.positions.len())
        .unwrap();
    let mut last_hit = None;
    for &pos in &anchor.positions {
        let row = (pos >> 32) as u32;
        if last_hit == Some(row) || (pos as u32 as usize) < offset {
            continue;
        }
        let start = pos - offset as u64;
        if terms.iter().enumerate().all(|(i, term)| {
            i == offset
                || start.checked_add(i as u64).is_some_and(|at| {
                    at >> 32 == row as u64 && term.positions.binary_search(&at).is_ok()
                })
        }) {
            last_hit = Some(row);
            if !send(row) {
                return false;
            }
        }
    }
    true
}

impl Index {
    /// Build a positional index ahead of the first full-text query.
    pub fn prepare_full_text(&self, path: &str) -> Result<()> {
        self.columns[self.schema.field(path)?].inverted(&self.rows);
        Ok(())
    }
}
