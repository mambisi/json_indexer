//! Each column owns its scalar order, container postings and lazy text index.
//! Writes unlink the old row before changing any offsets or moving the last row.
use crate::{Cell, Order, Result, Rows, Value, value::Key};
use crate::{posting::Posting, table::Table};

#[derive(Default)]
pub(crate) struct Column {
    pub cells: Vec<Cell>,
    pub order: Order,
    containers: Option<Box<Containers>>,
    pub stats: std::sync::OnceLock<Box<crate::query::Accumulator<'static>>>,
    pub missing_ranks: std::sync::OnceLock<Box<[u32]>>,
    pub groups: std::sync::OnceLock<Option<crate::query::Dictionary>>,
    pub words: std::sync::OnceLock<Box<crate::inverted::Inverted>>,
    pub text: std::sync::OnceLock<crate::text::TextIndex>,
}

// Scalar-only columns pay one pointer. Postings store each row once even
// when an array repeats the same value or includes both 1 and 1.0.
#[derive(Default)]
struct Containers {
    objects: Posting,
    arrays: Posting,
    members: Table<Key, Posting>,
}

impl Column {
    #[inline]
    pub fn value<'a>(&'a self, rows: &'a Rows, r: u32) -> Value<'a> {
        self.cells[r as usize].read(rows, r).unwrap()
    }

    pub fn build(&mut self, rows: &Rows, workers: usize) -> Result<()> {
        self.invalidate_reductions();
        self.words.take();
        self.text.take();
        self.order = Order::build(rows, &self.cells, workers)?;
        self.rebuild_containers(rows);
        Ok(())
    }

    pub fn rebuild_containers(&mut self, rows: &Rows) {
        self.containers = None;
        if self.order.len() < self.cells.len() {
            for r in 0..self.cells.len() as u32 {
                self.link_container(rows, r);
            }
        }
    }

    pub fn container_count(&self) -> usize {
        self.containers
            .as_ref()
            .map_or(0, |c| c.arrays.len() + c.objects.len())
    }

    pub fn containers(&self) -> impl Iterator<Item = u32> + '_ {
        self.containers
            .iter()
            .flat_map(|c| c.arrays.iter().chain(c.objects.iter()))
    }

    pub fn arrays(&self) -> Option<&Posting> {
        self.containers.as_ref().map(|c| &c.arrays)
    }

    pub fn posting(&self, key: &Key) -> Option<&Posting> {
        self.containers.as_ref()?.members.get(Some(key.value()))
    }

    fn link_container(&mut self, rows: &Rows, r: u32) {
        let cell = &mut self.cells[r as usize];
        match cell {
            Cell::Object(_) => {
                self.containers
                    .get_or_insert_with(Default::default)
                    .objects
                    .insert(r);
            }
            Cell::Pending(_) | Cell::Array(_) => {
                let items = match cell {
                    Cell::Pending(a) => {
                        let items = std::mem::take(&mut a.items);
                        *cell = Cell::Array(a.raw);
                        items
                    }
                    Cell::Array(span) => {
                        crate::parse::array_items(rows.raw(r), *span).expect("validated array")
                    }
                    _ => unreachable!(),
                };
                let c = self.containers.get_or_insert_with(Default::default);
                c.arrays.insert(r);
                for item in &items {
                    let value = item.read(rows, r).unwrap();
                    c.members
                        .get_or_insert(Some(value), || Key::own(value))
                        .insert(r);
                }
            }
            _ => {}
        }
    }

    // A replacement may move byte offsets without changing an indexed
    // value. Its new spans still have to replace the old spans.
    pub fn unchanged(&self, r: u32, old: &str, new: &str, next: &Cell) -> bool {
        match (&self.cells[r as usize], next) {
            (Cell::Missing, Cell::Missing)
            | (Cell::Object(_), Cell::Object(_))
            | (Cell::Null, Cell::Null) => true,
            (Cell::Bool(a), Cell::Bool(b)) => a == b,
            (Cell::Int(a), Cell::Int(b)) => a == b,
            (Cell::UInt(a), Cell::UInt(b)) => a == b,
            (Cell::Float(a), Cell::Float(b)) => a.to_bits() == b.to_bits(),
            (Cell::Text(a, p), Cell::Text(b, q)) => p == q && a.get(old) == b.get(new),
            (Cell::Decoded(a), Cell::Decoded(b)) => a == b,
            (Cell::Array(a), Cell::Pending(b)) => a.get(old) == b.raw.get(new),
            _ => false,
        }
    }

    fn invalidate_reductions(&mut self) {
        self.missing_ranks.take();
        self.stats.take();
        self.groups.take();
    }

    pub fn insert(&mut self, rows: &Rows, r: u32) {
        self.invalidate_reductions();
        if let Some(inv) = self.words.get_mut() {
            inv.insert(r, self.cells[r as usize].read(rows, r));
        }
        self.order.insert(rows, &self.cells, r);
        if let Some(text) = self.text.get_mut() {
            text.insert(r, self.cells[r as usize].read(rows, r));
        }
        self.link_container(rows, r);
    }

    pub fn remove(&mut self, rows: &Rows, r: u32) {
        self.invalidate_reductions();
        if let Some(inv) = self.words.get_mut() {
            inv.remove(r, self.cells[r as usize].read(rows, r));
        }
        self.order.remove(rows, &self.cells, r);
        if let Some(text) = self.text.get_mut() {
            text.remove(r);
        }
        let Some(c) = &mut self.containers else {
            return;
        };
        match &self.cells[r as usize] {
            Cell::Object(_) => {
                c.objects.remove(r);
            }
            Cell::Array(a) => {
                c.arrays.remove(r);
                for item in crate::parse::array_items(rows.raw(r), *a).expect("validated array") {
                    c.members.edit(item.read(rows, r), |ids| {
                        ids.remove(r);
                        ids.is_empty()
                    });
                }
            }
            _ => {}
        }
        if c.objects.is_empty() && c.arrays.is_empty() {
            self.containers = None;
        }
    }
}
