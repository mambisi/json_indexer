//! Low-cardinality group keys. Assign a short code to each equal run of
//! the scalar order once, then aggregate by array lookup on later queries.
//! Codes point at representative rows, so strings never need to be copied.
use super::{Candidate, Index, Value};
use crate::Cell;
const SKIP: u16 = u16::MAX;
const MAX_GROUPS: usize = 4096;

pub(crate) struct Dictionary {
    codes: Vec<u16>,
    groups: Vec<(u32, usize)>,
}

impl Dictionary {
    pub fn build(index: &Index, col: usize) -> Option<Self> {
        let column = &index.columns[col];
        let limit = (index.len() / 4).clamp(16, MAX_GROUPS);
        let mut codes = vec![SKIP; index.len()];
        let mut groups = Vec::new();
        let missing = index.len() - column.order.len() - column.container_count();
        if missing != 0 {
            for (r, cell) in column.cells.iter().enumerate() {
                if matches!(cell, Cell::Missing) {
                    if groups.is_empty() {
                        groups.push((r as u32, missing));
                    }
                    codes[r] = 0;
                }
            }
        }
        let mut previous: Option<Value<'_>> = None;
        for r in column.order.range(0..column.order.len()) {
            let key = column.value(&index.rows, r);
            if previous.is_none_or(|v| !v.compare(key).is_eq()) {
                if groups.len() >= limit {
                    return None;
                }
                previous = Some(key);
                groups.push((r, 0));
            }
            codes[r as usize] = (groups.len() - 1) as u16;
            groups.last_mut().unwrap().1 += 1;
        }
        Some(Self { codes, groups })
    }

    pub fn len(&self) -> usize {
        self.groups.len()
    }
    pub fn entries(&self) -> impl Iterator<Item = (u32, usize)> + '_ {
        self.groups.iter().copied()
    }
    pub(super) fn code(&self, c: Candidate<'_>) -> Option<usize> {
        let code = self.codes[c.row as usize];
        (code != SKIP).then_some(code as usize)
    }
}
