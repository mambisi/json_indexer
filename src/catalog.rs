//! Named multi-index catalog ([`IndexCatalog`]) managing static [`Index`] and
//! live concurrent [`ConcurrentIndex`] collections under explicit names.
//!
//! Uses [`crate::ds::FlatMap`] (hand-rolled open-addressed hash map) and persists/restores
//! directories of verified `.jidx` SSTable files via [`IndexCatalog::save_dir`]
//! and [`IndexCatalog::open_dir`].

use std::fs;
use std::path::Path;

use crate::ds::FlatMap;
use crate::error::{Error, Result};
use crate::{ConcurrentIndex, Index};

/// Manifest file written inside a catalog directory to preserve index kinds.
const MANIFEST_FILE: &str = "catalog.manifest";

/// Entry stored inside an [`IndexCatalog`].
enum CatalogEntry {
    Static(Index),
    Concurrent(Box<ConcurrentIndex>),
}

/// Named multi-index store holding static [`Index`] and live [`ConcurrentIndex`]
/// collections.
///
/// Each index is registered under a unique validated name (non-empty, ASCII
/// alphanumeric plus `-`, `_`, `.`, with no path separators or `..` segments)
/// so catalogs can be persisted to and restored from a directory cleanly.
#[derive(Default)]
pub struct IndexCatalog {
    entries: FlatMap<String, CatalogEntry>,
}

impl std::fmt::Debug for IndexCatalog {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexCatalog")
            .field("len", &self.entries.len())
            .field("names", &self.names())
            .finish()
    }
}

impl IndexCatalog {
    /// Creates an empty [`IndexCatalog`].
    #[inline]
    pub fn new() -> Self {
        Self::default()
    }

    /// Validates a catalog index name so it is safe as both a lookup key and a
    /// portable filename stem.
    fn validate_name(name: &str) -> Result<()> {
        if name.is_empty()
            || name == "."
            || name == ".."
            || name.contains("..")
            || name.contains('/')
            || name.contains('\\')
            || name.contains('\0')
            || !name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-' | b'.'))
        {
            return Err(Error::InvalidSchema(format!(
                "invalid catalog index name {name:?}: must be non-empty ASCII [A-Za-z0-9._-] without path traversal"
            )));
        }
        Ok(())
    }

    /// Registers a static [`Index`] under `name`, returning the previously
    /// stored static [`Index`] if one existed under the same name.
    ///
    /// # Errors
    /// Returns [`Error::InvalidSchema`] if `name` is invalid.
    pub fn insert_index(
        &mut self,
        name: impl Into<String>,
        index: Index,
    ) -> Result<Option<Index>> {
        let name = name.into();
        Self::validate_name(&name)?;
        match self.entries.insert(name, CatalogEntry::Static(index)) {
            Some(CatalogEntry::Static(prev)) => Ok(Some(prev)),
            _ => Ok(None),
        }
    }

    /// Registers a live [`ConcurrentIndex`] under `name`, returning the
    /// previously stored [`ConcurrentIndex`] if one existed under the same name.
    ///
    /// # Errors
    /// Returns [`Error::InvalidSchema`] if `name` is invalid.
    pub fn insert_concurrent(
        &mut self,
        name: impl Into<String>,
        index: ConcurrentIndex,
    ) -> Result<Option<ConcurrentIndex>> {
        let name = name.into();
        Self::validate_name(&name)?;
        match self
            .entries
            .insert(name, CatalogEntry::Concurrent(Box::new(index)))
        {
            Some(CatalogEntry::Concurrent(prev)) => Ok(Some(*prev)),
            _ => Ok(None),
        }
    }

    /// Returns a shared reference to the static [`Index`] named `name`, if present.
    #[inline]
    pub fn get_index(&self, name: &str) -> Option<&Index> {
        match self.entries.get(name) {
            Some(CatalogEntry::Static(idx)) => Some(idx),
            _ => None,
        }
    }

    /// Returns a shared reference to the live [`ConcurrentIndex`] named `name`, if present.
    #[inline]
    pub fn get_concurrent(&self, name: &str) -> Option<&ConcurrentIndex> {
        match self.entries.get(name) {
            Some(CatalogEntry::Concurrent(idx)) => Some(idx),
            _ => None,
        }
    }

    /// Removes the index named `name` (static or concurrent), returning `true`
    /// if an entry was removed.
    #[inline]
    pub fn remove(&mut self, name: &str) -> bool {
        self.entries.remove(name).is_some()
    }

    /// Returns `true` if any index (static or concurrent) is registered under `name`.
    #[inline]
    pub fn contains(&self, name: &str) -> bool {
        self.entries.contains_key(name)
    }

    /// Returns the total number of registered indexes (static + concurrent).
    #[inline]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Returns `true` if the catalog holds no indexes.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Returns all registered index names in ascending lexicographical order.
    pub fn names(&self) -> Vec<&str> {
        let mut out: Vec<&str> = self.entries.iter().map(|(k, _)| k.as_str()).collect();
        out.sort_unstable();
        out
    }

    /// Returns all static [`Index`] names in ascending lexicographical order.
    pub fn index_names(&self) -> Vec<&str> {
        let mut out: Vec<&str> = self
            .entries
            .iter()
            .filter_map(|(k, v)| match v {
                CatalogEntry::Static(_) => Some(k.as_str()),
                CatalogEntry::Concurrent(_) => None,
            })
            .collect();
        out.sort_unstable();
        out
    }

    /// Returns all live [`ConcurrentIndex`] names in ascending lexicographical order.
    pub fn concurrent_names(&self) -> Vec<&str> {
        let mut out: Vec<&str> = self
            .entries
            .iter()
            .filter_map(|(k, v)| match v {
                CatalogEntry::Static(_) => None,
                CatalogEntry::Concurrent(_) => Some(k.as_str()),
            })
            .collect();
        out.sort_unstable();
        out
    }

    /// Persists every registered index in this catalog as a checksummed
    /// `<name>.jidx` file inside `dir`, along with a `catalog.manifest` file
    /// recording each entry's kind (`static` vs `concurrent`).
    ///
    /// # Errors
    /// Returns [`Error::Io`] or serialization errors if any write fails.
    pub fn save_dir(&self, dir: impl AsRef<Path>) -> Result<()> {
        let dir = dir.as_ref();
        fs::create_dir_all(dir)?;

        let mut names = self.names();
        names.sort_unstable();

        let mut manifest = String::new();
        for name in names {
            let file_path = dir.join(format!("{name}.jidx"));
            match self.entries.get(name) {
                Some(CatalogEntry::Static(idx)) => {
                    idx.save(&file_path)?;
                    manifest.push_str("static\t");
                    manifest.push_str(name);
                    manifest.push('\n');
                }
                Some(CatalogEntry::Concurrent(conc)) => {
                    let snap = conc.snapshot().to_index()?;
                    snap.save(&file_path)?;
                    manifest.push_str("concurrent\t");
                    manifest.push_str(name);
                    manifest.push('\n');
                }
                None => {}
            }
        }
        fs::write(dir.join(MANIFEST_FILE), manifest.as_bytes())?;
        Ok(())
    }

    /// Loads an [`IndexCatalog`] previously saved with [`IndexCatalog::save_dir`].
    ///
    /// Every `.jidx` file undergoes full 64-bit integrity checksum and UTF-8
    /// validation on load. If `catalog.manifest` is absent, all `*.jidx` files
    /// in `dir` are loaded as static [`Index`] instances.
    ///
    /// # Errors
    /// Returns [`Error::Io`], [`Error::CorruptedChecksum`], [`Error::InvalidFormat`],
    /// or [`Error::InvalidSchema`].
    pub fn open_dir(dir: impl AsRef<Path>) -> Result<Self> {
        let dir = dir.as_ref();
        let mut catalog = Self::new();
        let manifest_path = dir.join(MANIFEST_FILE);

        if manifest_path.exists() {
            let text = fs::read_to_string(&manifest_path)?;
            for line in text.lines() {
                if line.trim().is_empty() {
                    continue;
                }
                let Some((kind, name)) = line.split_once('\t') else {
                    return Err(Error::InvalidFormat(format!(
                        "malformed catalog.manifest line: {line:?}"
                    )));
                };
                Self::validate_name(name)?;
                let idx = Index::open(dir.join(format!("{name}.jidx")))?;
                match kind {
                    "static" => {
                        catalog.insert_index(name, idx)?;
                    }
                    "concurrent" => {
                        catalog.insert_concurrent(name, ConcurrentIndex::from_index(idx))?;
                    }
                    other => {
                        return Err(Error::InvalidFormat(format!(
                            "unknown catalog entry kind {other:?}"
                        )));
                    }
                }
            }
            return Ok(catalog);
        }

        for entry in fs::read_dir(dir)? {
            let entry = entry?;
            let path = entry.path();
            if path.extension().and_then(|s| s.to_str()) == Some("jidx")
                && let Some(stem) = path.file_stem().and_then(|s| s.to_str())
            {
                Self::validate_name(stem)?;
                let idx = Index::open(&path)?;
                catalog.insert_index(stem, idx)?;
            }
        }
        Ok(catalog)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn catalog_manages_static_and_concurrent_indexes_and_persists_dir() {
        let movies = Index::builder()
            .fields(["id", "title"])
            .from_json(r#"[{"id":"1","title":"Jumanji"},{"id":"2","title":"Shazam!"}]"#)
            .unwrap();
        let events = ConcurrentIndex::builder()
            .fields(["region", "latency"])
            .build()
            .unwrap();
        events
            .insert_str(r#"{"region":"us","latency":12}"#)
            .unwrap();

        let mut cat = IndexCatalog::new();
        assert!(cat.is_empty());
        assert!(matches!(
            cat.insert_index("../escape", movies.clone()),
            Err(Error::InvalidSchema(_))
        ));
        assert!(matches!(
            cat.insert_index("", movies.clone()),
            Err(Error::InvalidSchema(_))
        ));

        cat.insert_index("movies", movies).unwrap();
        cat.insert_concurrent("events", events).unwrap();
        assert_eq!(cat.len(), 2);
        assert_eq!(cat.names(), vec!["events", "movies"]);
        assert_eq!(cat.index_names(), vec!["movies"]);
        assert_eq!(cat.concurrent_names(), vec!["events"]);
        assert_eq!(cat.get_index("movies").unwrap().doc_count(), 2);
        assert_eq!(cat.get_concurrent("events").unwrap().doc_count(), 1);

        let dir = std::env::temp_dir().join(format!(
            "json_indexer_v2_catalog_test_{}",
            std::process::id()
        ));
        let _ = fs::remove_dir_all(&dir);
        cat.save_dir(&dir).unwrap();

        let loaded = IndexCatalog::open_dir(&dir).unwrap();
        assert_eq!(loaded.names(), vec!["events", "movies"]);
        assert_eq!(
            loaded.get_index("movies").unwrap().eq("title", "Jumanji").count(),
            1
        );
        assert_eq!(
            loaded
                .get_concurrent("events")
                .unwrap()
                .eq("region", "us")
                .count(),
            1
        );

        let _ = fs::remove_dir_all(&dir);
    }
}
