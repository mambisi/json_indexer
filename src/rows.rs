//! A bulk row uses offsets into a shared arena. Edits own their bytes.
use crate::{Error, Hit, Result, Span, id_order};

#[derive(Clone)]
pub(super) enum Row {
    Bulk {
        raw: Span,
        key: Span,
    },
    #[allow(
        clippy::box_collection,
        reason = "Share the parser's decoded string representation and keep every row at 24 bytes"
    )]
    DecodedKey {
        raw: Span,
        id: Box<String>,
    },
    Edited {
        bytes: Box<str>,
        boundary: u32,
    },
}

impl Row {
    pub(super) fn owned(id: &str, json: &str) -> Result<Self> {
        let size = id.len().checked_add(json.len()).ok_or(Error::TooLarge)?;
        if size > u32::MAX as usize {
            return Err(Error::TooLarge);
        }
        let mut bytes = String::with_capacity(size);
        bytes.push_str(json);
        bytes.push_str(id);
        Ok(Self::Edited {
            bytes: bytes.into_boxed_str(),
            boundary: json.len() as u32,
        })
    }

    // IDs may already reside inside the raw JSON. Count external keys
    // only when the arena stores them separately after the document.
    pub(super) fn bulk_bytes(&self) -> usize {
        match self {
            Self::Edited { .. } => 0,
            Self::DecodedKey { raw, .. } => raw.len as usize,
            Self::Bulk { raw, key } => {
                raw.len as usize
                    + if key.start >= raw.start + raw.len {
                        key.len as usize
                    } else {
                        0
                    }
            }
        }
    }

    pub(super) fn lengths(&self) -> (usize, usize) {
        match self {
            Self::Bulk { raw, key } => (raw.len as usize, key.len as usize),
            Self::DecodedKey { raw, id } => (raw.len as usize, id.len()),
            Self::Edited { bytes, boundary } => {
                (*boundary as usize, bytes.len() - *boundary as usize)
            }
        }
    }

    #[inline]
    pub(super) fn raw<'a>(&'a self, source: &'a str) -> &'a str {
        match self {
            Self::Bulk { raw, .. } | Self::DecodedKey { raw, .. } => raw.get(source),
            Self::Edited { bytes, boundary } => &bytes[..*boundary as usize],
        }
    }

    #[inline]
    pub(super) fn id<'a>(&'a self, source: &'a str) -> &'a str {
        match self {
            Self::Bulk { key, .. } => key.get(source),
            Self::DecodedKey { id, .. } => id,
            Self::Edited { bytes, boundary } => &bytes[*boundary as usize..],
        }
    }
}

#[derive(Default)]
pub(super) struct Rows {
    pub(super) source: std::sync::Arc<Box<str>>,
    pub(super) items: Vec<Row>,
    pub(super) retired: usize,
    pub(super) ordered_ids: std::sync::OnceLock<id_order::IdOrder>,
}

impl Rows {
    pub(super) fn by_id(&self) -> &id_order::IdOrder {
        self.ordered_ids
            .get_or_init(|| id_order::IdOrder::build(self, (0..self.items.len() as u32).collect()))
    }

    pub(super) fn edit_id(&mut self, r: u32, insert: bool) {
        if let Some(mut sorted) = self.ordered_ids.take() {
            if insert {
                sorted.insert(self, r);
            } else {
                sorted.remove(self, r);
            }
            self.ordered_ids = std::sync::OnceLock::from(sorted);
        }
    }

    // A replacement may be the last reference to a large part of the
    // input array. Rebase only the remaining bulk spans after half the
    // bytes are dead. Column offsets are relative to the raw document.
    pub(super) fn retire(&mut self, old: Row) {
        self.discard(old.bulk_bytes());
    }

    pub(super) fn discard(&mut self, bytes: usize) {
        self.retired += bytes;
        if self.retired >= self.source.len().div_ceil(2) && self.source.len() >= 64 * 1024 {
            self.rebase();
        }
    }

    pub(super) fn rebase(&mut self) {
        let mut next = String::with_capacity(self.items.iter().map(Row::bulk_bytes).sum());
        for row in &mut self.items {
            let start = next.len() as u32;
            match row {
                Row::Edited { .. } => continue,
                Row::DecodedKey { raw, .. } => {
                    next.push_str(raw.get(&self.source));
                    raw.start = start;
                }
                Row::Bulk { raw, key } => {
                    next.push_str(raw.get(&self.source));
                    if key.start >= raw.start + raw.len {
                        let at = next.len() as u32;
                        next.push_str(key.get(&self.source));
                        key.start = at;
                    } else {
                        key.start = start + (key.start - raw.start);
                    }
                    raw.start = start;
                }
            }
        }
        self.source = next.into_boxed_str().into();
        self.retired = 0;
    }

    pub(super) fn arena_size(&self) -> Result<usize> {
        let bytes = self.items.iter().try_fold(0usize, |n, row| {
            let (raw, key) = row.lengths();
            n.checked_add(raw)?.checked_add(key)
        });
        bytes
            .filter(|&n| n <= u32::MAX as usize)
            .ok_or(Error::TooLarge)
    }

    pub(super) fn id(&self, r: u32) -> &str {
        self.items[r as usize].id(&self.source)
    }
    pub(super) fn raw(&self, r: u32) -> &str {
        self.items[r as usize].raw(&self.source)
    }
    #[inline]
    pub(super) fn hit(&self, r: u32) -> Hit<'_> {
        match &self.items[r as usize] {
            Row::Bulk { raw, key } => Hit {
                id: key.get(&self.source),
                json: raw.get(&self.source),
            },
            Row::DecodedKey { raw, id } => Hit {
                id,
                json: raw.get(&self.source),
            },
            Row::Edited { bytes, boundary } => {
                let (json, id) = bytes.split_at(*boundary as usize);
                Hit { id, json }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::{Index, Result};
    use std::fmt::Write;

    #[test]
    fn one_large_duplicate_or_unused_padding_does_not_pin_the_arena() -> Result<()> {
        let bulk = " ".repeat(128 * 1024);
        for prefix in [bulk.clone(), format!(r#"{{"id":"a","blob":"{bulk}"}}, "#)] {
            let input = format!(r#"[{prefix}{{"id":"a","v":"yes"}},{{"id":"b"}},{{"id":"c"}}]"#);
            let mut index = Index::from_json(["v"], "id", input, 1)?;
            assert!(index.rows.source.len() < 100);
            assert_eq!(index.len(), 3);
            assert_eq!(index.get("a").unwrap().json, r#"{"id":"a","v":"yes"}"#);
            assert!(index.remove("a"));
            assert_eq!(index.query().exists("v")?.count(), 0);
        }
        Ok(())
    }

    #[test]
    fn large_inputs_release_dead_bytes_before_explicit_compaction() -> Result<()> {
        let mut input = String::from("[");
        let text = "λ".repeat(1024);
        for i in 0..120 {
            if i > 0 {
                input.push(',');
            }
            let escaped = if i % 3 == 0 { r#"\u006b"# } else { "k" };
            write!(
                input,
                r#"{{"id":"{escaped}{i}","v":"{text}","arr":[1,"ab"]}}"#
            )
            .unwrap();
        }
        input.push(']');
        let len = input.len();
        let mut index = Index::from_json(["v", "arr"], "id", input, 1)?;
        for i in 0..100 {
            let key = format!("k{i}");
            if i % 2 == 0 {
                index.remove(&key);
            } else {
                index.insert(&key, "{}")?;
            }
        }
        assert!(index.rows.source.len() < len / 3);
        assert!(index.get("k117").unwrap().json.contains(&text));
        assert_eq!(index.query().array_contains("arr", "ab")?.count(), 20);
        let mut restored = Index::from_snapshot(index.snapshot()?)?;
        for i in 100..118 {
            assert!(restored.remove(&format!("k{i}")));
        }
        assert_eq!(restored.query().array_contains("arr", 1)?.count(), 2);
        assert_eq!(restored.get("k119"), index.get("k119"));
        Ok(())
    }
}
