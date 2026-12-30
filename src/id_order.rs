//! Paged row numbers sorted by document ID. A sparse field can borrow one
//! shared order over all rows. Near-complete fields keep only their gaps.
use crate::Rows;

const PAGE: usize = 512;

#[derive(Default)]
pub(super) struct IdOrder {
    pages: Vec<Vec<u32>>,
}

impl IdOrder {
    pub fn build(rows: &Rows, mut ids: Vec<u32>) -> Self {
        ids.sort_unstable_by_key(|&r| rows.id(r));
        let pages = if ids.is_empty() {
            Vec::new()
        } else if ids.len() <= PAGE {
            vec![ids]
        } else {
            ids.chunks(PAGE).map(<[u32]>::to_vec).collect()
        };
        Self { pages }
    }

    pub fn at(&self, mut rank: usize) -> u32 {
        for page in &self.pages {
            if rank < page.len() {
                return page[rank];
            }
            rank -= page.len();
        }
        unreachable!("rank is bounded by the ID count")
    }

    fn seek(&self, before: impl Fn(u32) -> bool) -> (usize, usize) {
        let page = self.pages.partition_point(|p| before(*p.last().unwrap()));
        let start = self
            .pages
            .get(page)
            .map_or(0, |p| p.partition_point(|&r| before(r)));
        (page, start)
    }

    pub fn after<'a>(
        &'a self,
        rows: &Rows,
        id: Option<&str>,
    ) -> impl Iterator<Item = u32> + use<'a> {
        let (page, start) = id.map_or((0, 0), |id| self.seek(|r| rows.id(r) <= id));
        self.pages[page..]
            .iter()
            .enumerate()
            .flat_map(move |(i, p)| {
                let from = if i == 0 { start } else { 0 };
                p[from..].iter().copied()
            })
    }

    pub fn insert(&mut self, rows: &Rows, r: u32) {
        let id = rows.id(r);
        let (i, j) = self.seek(|other| rows.id(other) < id);
        if i == self.pages.len() {
            if let Some(last) = self.pages.last_mut()
                && last.len() < PAGE
            {
                last.push(r);
            } else {
                self.pages.push(vec![r]);
            }
            return;
        }
        let page = &mut self.pages[i];
        page.insert(j, r);
        if page.len() == 2 * PAGE {
            let tail = page.split_off(PAGE);
            self.pages.insert(i + 1, tail);
        }
    }

    pub fn remove(&mut self, rows: &Rows, r: u32) {
        let id = rows.id(r);
        let (i, j) = self.seek(|other| rows.id(other) < id);
        let old = self.pages[i].remove(j);
        debug_assert_eq!(old, r);
        if self.pages[i].is_empty() {
            self.pages.remove(i);
        } else if i + 1 < self.pages.len() && self.pages[i].len() + self.pages[i + 1].len() <= PAGE
        {
            let next = self.pages.remove(i + 1);
            self.pages[i].extend(next);
        }
    }
}
