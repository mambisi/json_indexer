//! Lock-free paged document store, paged atomic bitmaps (tombstones + 3-state
//! presence), and per-field typed SkipList columns with atomic `Int -> Float`
//! promotion and multi-valued array indexing.

use std::iter::FusedIterator;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};

use crate::error::{Error, Result};
use crate::extract::{ExtractedValue, ScalarValue};
use crate::format::{FieldType, encode_f64};
use crate::num::{NumberKey, TotalNumber};

use super::skiplist::{
    SKIPLIST_MAX_NODES, SKIPLIST_MAX_PAGES, SKIPLIST_PAGE_BITS, SKIPLIST_PAGE_MASK,
    SKIPLIST_PAGE_SIZE, SkipList, SkipListIter, SkipNode, StringKey, alloc_boxed_array,
};

/// Number of `AtomicU64` words per bitmap page (`1024 * 64 = 65,536` docs/page).
const BITMAP_WORDS_PER_PAGE: usize = 1024;

/// Number of document bits covered by one bitmap page (`65,536`).
const BITMAP_DOCS_PER_PAGE: usize = BITMAP_WORDS_PER_PAGE * 64;

/// Maximum number of bitmap pages (`32 * 65,536 = 2,097,152` docs, matching [`SKIPLIST_MAX_NODES`]).
const BITMAP_MAX_PAGES: usize = SKIPLIST_MAX_NODES / BITMAP_DOCS_PER_PAGE;

/// Active field-type tags stored atomically inside each [`FieldColumn`].
pub(crate) const KIND_UNTYPED: u8 = 0;
pub(crate) const KIND_INT: u8 = 1;
pub(crate) const KIND_FLOAT: u8 = 2;
pub(crate) const KIND_STRING: u8 = 3;
pub(crate) const KIND_BOOL: u8 = 4;

// ============================================================================
// Lock-Free Paged Document Store & Paged Atomic Bitmap
// ============================================================================

type DocPage = Box<[OnceLock<Box<str>>; SKIPLIST_PAGE_SIZE]>;

/// Lock-free-readable paged raw JSON document store.
///
/// Stores pre-validated UTF-8 JSON documents as `Box<str>` inside fixed-size
/// [`OnceLock`] pages that never relocate, enabling concurrent readers to borrow
/// `&str` or `&[u8]` directly with zero locking and zero repeated UTF-8 checks.
#[derive(Debug)]
pub(crate) struct PagedDocStore {
    pages: Box<[OnceLock<DocPage>; SKIPLIST_MAX_PAGES]>,
}

impl PagedDocStore {
    pub(crate) fn new() -> Self {
        Self {
            pages: alloc_boxed_array(OnceLock::new),
        }
    }

    pub(crate) fn insert(&self, local_id: u32, doc_str: &str) {
        let slot = local_id as usize;
        let page_idx = slot >> SKIPLIST_PAGE_BITS;
        let in_page = slot & SKIPLIST_PAGE_MASK;
        let page = self.pages[page_idx].get_or_init(|| alloc_boxed_array(OnceLock::new));
        let _ = page[in_page].set(Box::<str>::from(doc_str));
    }

    #[inline]
    pub(crate) fn get_str(&self, local_id: u32) -> Option<&str> {
        let slot = local_id as usize;
        let page_idx = slot >> SKIPLIST_PAGE_BITS;
        let in_page = slot & SKIPLIST_PAGE_MASK;
        let page = self.pages.get(page_idx)?.get()?;
        page[in_page].get().map(Box::as_ref)
    }

    #[inline]
    pub(crate) fn get(&self, local_id: u32) -> Option<&[u8]> {
        self.get_str(local_id).map(str::as_bytes)
    }
}

/// Lock-free paged atomic 1-bit-per-document bitmap (`AtomicU64` words).
///
/// Reused for MVCC tombstones, per-field explicit-`null` tracking, and per-field
/// present-non-null tracking (including empty arrays `[]`). Pages allocate lazily
/// on the first `set()` in each 65,536-doc block, and [`Self::has_any`] provides
/// an $O(1)$ empty-bitmap fast path.
#[derive(Debug)]
pub(crate) struct PagedAtomicBitmap {
    any_set: AtomicBool,
    pages: [OnceLock<Box<[AtomicU64; BITMAP_WORDS_PER_PAGE]>>; BITMAP_MAX_PAGES],
}

impl PagedAtomicBitmap {
    pub(crate) fn new() -> Self {
        Self {
            any_set: AtomicBool::new(false),
            pages: [const { OnceLock::new() }; BITMAP_MAX_PAGES],
        }
    }

    /// Atomically sets bit `local_id`, returning `true` iff it transitioned `0 -> 1`.
    #[inline]
    pub(crate) fn set(&self, local_id: u32) -> bool {
        let id = local_id as usize;
        let page_idx = id / BITMAP_DOCS_PER_PAGE;
        let Some(page_cell) = self.pages.get(page_idx) else {
            return false;
        };
        let within_page = id % BITMAP_DOCS_PER_PAGE;
        let word_idx = within_page >> 6;
        let bit_mask = 1u64 << (within_page & 63);
        let page = page_cell.get_or_init(|| alloc_boxed_array(|| AtomicU64::new(0)));
        let prev = page[word_idx].fetch_or(bit_mask, Ordering::AcqRel);
        if (prev & bit_mask) == 0 {
            self.any_set.store(true, Ordering::Release);
            true
        } else {
            false
        }
    }

    /// Lock-free test returning `true` if bit `local_id` is set.
    #[inline]
    pub(crate) fn is_set(&self, local_id: u32) -> bool {
        if !self.any_set.load(Ordering::Acquire) {
            return false;
        }
        let id = local_id as usize;
        let page_idx = id / BITMAP_DOCS_PER_PAGE;
        let Some(page) = self.pages.get(page_idx).and_then(OnceLock::get) else {
            return false;
        };
        let within_page = id % BITMAP_DOCS_PER_PAGE;
        let word_idx = within_page >> 6;
        let bit_mask = 1u64 << (within_page & 63);
        (page[word_idx].load(Ordering::Acquire) & bit_mask) != 0
    }

    /// Returns `true` if at least one bit has ever been set in this bitmap.
    #[inline]
    pub(crate) fn has_any(&self) -> bool {
        self.any_set.load(Ordering::Acquire)
    }
}

// ============================================================================
// Public Field Metadata & Borrowed Keys
// ============================================================================

/// Configuration for a single indexed JSON field path in a [`super::MemTable`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MemTableFieldSpec {
    /// Dot-separated JSON field path (e.g. `"title"`, `"release_date"`, `"user.city"`).
    pub path: String,
    /// Optional explicit [`FieldType`]; `None` enables automatic type inference
    /// with lock-free `Int -> Float` promotion.
    pub explicit_type: Option<FieldType>,
}

impl MemTableFieldSpec {
    /// Creates a field specification with automatic type inference.
    pub fn auto(path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            explicit_type: None,
        }
    }

    /// Creates a field specification pinned to an explicit [`FieldType`].
    ///
    /// If `field_type` is [`FieldType::Float`], extracted integers are promoted
    /// to `f64` automatically.
    pub fn typed(path: impl Into<String>, field_type: FieldType) -> Self {
        Self {
            path: path.into(),
            explicit_type: Some(field_type),
        }
    }
}

/// Borrowed scalar key yielded by [`super::MemTable::iter_field_entries`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FieldKey<'a> {
    /// 64-bit signed integer key.
    Int(i64),
    /// Order-preserving IEEE-754 float key encoded via [`encode_f64`].
    Float(u64),
    /// Boolean key (`false` < `true`).
    Bool(bool),
    /// Borrowed UTF-8 string key.
    Str(&'a str),
}

// ============================================================================
// Per-Field Column (Lock-Free Int -> Float Promotion + 3-State + Multi-Value)
// ============================================================================

/// Per-field lock-free SkipList container with explicit 3-state presence bitmaps,
/// multi-valued array flag, and atomic `Int -> Float` promotion.
#[derive(Debug)]
pub(crate) struct FieldColumn {
    pub(crate) path: String,
    pub(crate) explicit_type: Option<FieldType>,
    pub(crate) kind: AtomicU8,
    pub(crate) is_multivalue: AtomicBool,
    pub(crate) int_list: OnceLock<Box<SkipList<i64>>>,
    pub(crate) float_list: OnceLock<Box<SkipList<TotalNumber>>>,
    pub(crate) string_list: OnceLock<Box<SkipList<StringKey>>>,
    pub(crate) bool_list: OnceLock<Box<SkipList<u8>>>,
    pub(crate) null_bitmap: PagedAtomicBitmap,
    pub(crate) present_bitmap: PagedAtomicBitmap,
}

impl FieldColumn {
    pub(crate) fn new(spec: MemTableFieldSpec) -> Self {
        let col = Self {
            path: spec.path,
            explicit_type: spec.explicit_type,
            kind: AtomicU8::new(KIND_UNTYPED),
            is_multivalue: AtomicBool::new(false),
            int_list: OnceLock::new(),
            float_list: OnceLock::new(),
            string_list: OnceLock::new(),
            bool_list: OnceLock::new(),
            null_bitmap: PagedAtomicBitmap::new(),
            present_bitmap: PagedAtomicBitmap::new(),
        };
        if let Some(ty) = col.explicit_type {
            match ty {
                FieldType::Int => {
                    let _ = col.int_list.set(Box::new(SkipList::new()));
                    col.kind.store(KIND_INT, Ordering::Release);
                }
                FieldType::Float => {
                    let _ = col.float_list.set(Box::new(SkipList::new()));
                    col.kind.store(KIND_FLOAT, Ordering::Release);
                }
                FieldType::String => {
                    let _ = col.string_list.set(Box::new(SkipList::new()));
                    col.kind.store(KIND_STRING, Ordering::Release);
                }
                FieldType::Bool => {
                    let _ = col.bool_list.set(Box::new(SkipList::new()));
                    col.kind.store(KIND_BOOL, Ordering::Release);
                }
            }
        }
        col
    }

    #[inline]
    pub(crate) fn current_type(&self) -> Option<FieldType> {
        match self.kind.load(Ordering::Acquire) {
            KIND_INT => Some(FieldType::Int),
            KIND_FLOAT => Some(FieldType::Float),
            KIND_STRING => Some(FieldType::String),
            KIND_BOOL => Some(FieldType::Bool),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn is_multivalue(&self) -> bool {
        self.is_multivalue.load(Ordering::Acquire)
    }

    /// Pure schema-compatibility check for a single scalar value.
    fn validate_scalar_kind(&self, current_kind: u8, doc_id: u32, found_kind: u8) -> Result<u8> {
        match found_kind {
            KIND_INT => match current_kind {
                KIND_UNTYPED | KIND_INT => Ok(KIND_INT),
                KIND_FLOAT => Ok(KIND_FLOAT),
                KIND_BOOL => Err(type_mismatch(&self.path, doc_id, "Bool", "Int")),
                KIND_STRING => Err(type_mismatch(&self.path, doc_id, "String", "Int")),
                _ => Ok(current_kind),
            },
            KIND_FLOAT => match current_kind {
                KIND_UNTYPED | KIND_FLOAT => Ok(KIND_FLOAT),
                KIND_INT if self.explicit_type != Some(FieldType::Int) => Ok(KIND_FLOAT),
                KIND_INT => Err(type_mismatch(&self.path, doc_id, "Int", "Float")),
                KIND_BOOL => Err(type_mismatch(&self.path, doc_id, "Bool", "Float")),
                KIND_STRING => Err(type_mismatch(&self.path, doc_id, "String", "Float")),
                _ => Ok(current_kind),
            },
            KIND_BOOL => match current_kind {
                KIND_UNTYPED | KIND_BOOL => Ok(KIND_BOOL),
                KIND_INT => Err(type_mismatch(&self.path, doc_id, "Int", "Bool")),
                KIND_FLOAT => Err(type_mismatch(&self.path, doc_id, "Float", "Bool")),
                KIND_STRING => Err(type_mismatch(&self.path, doc_id, "String", "Bool")),
                _ => Ok(current_kind),
            },
            KIND_STRING => match current_kind {
                KIND_UNTYPED | KIND_STRING => Ok(KIND_STRING),
                KIND_INT => Err(type_mismatch(&self.path, doc_id, "Int", "String")),
                KIND_FLOAT => Err(type_mismatch(&self.path, doc_id, "Float", "String")),
                KIND_BOOL => Err(type_mismatch(&self.path, doc_id, "Bool", "String")),
                _ => Ok(current_kind),
            },
            _ => Ok(current_kind),
        }
    }

    /// Pure check validating `value` (scalar, `Null`, or `Array`) against `current_kind`
    /// and returning the resulting type tag after any inference or `Int -> Float` promotion.
    pub(crate) fn validate_and_advance_kind(
        &self,
        current_kind: u8,
        doc_id: u32,
        value: &ExtractedValue<'_>,
    ) -> Result<u8> {
        match value {
            ExtractedValue::Null => Ok(current_kind),
            ExtractedValue::Int(_) => self.validate_scalar_kind(current_kind, doc_id, KIND_INT),
            ExtractedValue::Float(_) => self.validate_scalar_kind(current_kind, doc_id, KIND_FLOAT),
            ExtractedValue::Bool(_) => self.validate_scalar_kind(current_kind, doc_id, KIND_BOOL),
            ExtractedValue::Str(_) => self.validate_scalar_kind(current_kind, doc_id, KIND_STRING),
            ExtractedValue::Array(elems) => {
                let mut sim = current_kind;
                for elem in elems {
                    let elem_kind = match elem {
                        ScalarValue::Int(_) => KIND_INT,
                        ScalarValue::Float(_) => KIND_FLOAT,
                        ScalarValue::Bool(_) => KIND_BOOL,
                        ScalarValue::Str(_) => KIND_STRING,
                    };
                    sim = self.validate_scalar_kind(sim, doc_id, elem_kind)?;
                }
                Ok(sim)
            }
        }
    }

    #[inline]
    pub(crate) fn validate_value(&self, doc_id: u32, value: &ExtractedValue<'_>) -> Result<()> {
        let kind = self.kind.load(Ordering::Relaxed);
        self.validate_and_advance_kind(kind, doc_id, value)
            .map(|_| ())
    }

    /// Inserts a single pre-validated scalar into the column's SkipList.
    fn insert_scalar(&self, doc_id: u32, scalar: ScalarValue<'_>) -> Result<usize> {
        let kind = self.kind.load(Ordering::Relaxed);
        match scalar {
            ScalarValue::Int(i) => match kind {
                KIND_UNTYPED => {
                    let list = self.int_list.get_or_init(|| Box::new(SkipList::new()));
                    let added = usize::from(list.insert(i, doc_id)?)
                        * std::mem::size_of::<SkipNode<i64>>();
                    self.kind.store(KIND_INT, Ordering::Release);
                    Ok(added)
                }
                KIND_INT => {
                    let list = self.int_list.get().expect("int_list initialized");
                    Ok(usize::from(list.insert(i, doc_id)?) * std::mem::size_of::<SkipNode<i64>>())
                }
                KIND_FLOAT => {
                    let list = self.float_list.get().expect("float_list initialized");
                    Ok(usize::from(list.insert(TotalNumber(NumberKey::Int(i)), doc_id)?)
                        * std::mem::size_of::<SkipNode<TotalNumber>>())
                }
                _ => Err(type_mismatch(&self.path, doc_id, "non-Int", "Int")),
            },
            ScalarValue::Float(f) => match kind {
                KIND_UNTYPED => {
                    let list = self.float_list.get_or_init(|| Box::new(SkipList::new()));
                    let added = usize::from(list.insert(TotalNumber(NumberKey::Float(f)), doc_id)?)
                        * std::mem::size_of::<SkipNode<TotalNumber>>();
                    self.kind.store(KIND_FLOAT, Ordering::Release);
                    Ok(added)
                }
                KIND_FLOAT => {
                    let list = self.float_list.get().expect("float_list initialized");
                    Ok(
                        usize::from(list.insert(TotalNumber(NumberKey::Float(f)), doc_id)?)
                            * std::mem::size_of::<SkipNode<TotalNumber>>(),
                    )
                }
                KIND_INT => {
                    // Lossless lock-free Int -> MixedNumber promotion: backfill every prior
                    // integer as exact `NumberKey::Int(iv)` (zero precision loss above 2^53
                    // and zero mutation of pinned-snapshot query results!), insert the new
                    // float, then atomically flip `kind`.
                    let int_list = self.int_list.get().expect("int_list initialized");
                    let float_list = self.float_list.get_or_init(|| Box::new(SkipList::new()));
                    let mut backfilled = 0usize;
                    for (&iv, existing_id) in int_list.iter() {
                        if float_list.insert(TotalNumber(NumberKey::Int(iv)), existing_id)? {
                            backfilled += 1;
                        }
                    }
                    let inserted =
                        usize::from(float_list.insert(TotalNumber(NumberKey::Float(f)), doc_id)?);
                    self.kind.store(KIND_FLOAT, Ordering::Release);
                    Ok((backfilled + inserted) * std::mem::size_of::<SkipNode<TotalNumber>>())
                }
                _ => Err(type_mismatch(&self.path, doc_id, "non-Float", "Float")),
            },
            ScalarValue::Bool(b) => match kind {
                KIND_UNTYPED => {
                    let list = self.bool_list.get_or_init(|| Box::new(SkipList::new()));
                    let added = usize::from(list.insert(u8::from(b), doc_id)?)
                        * std::mem::size_of::<SkipNode<u8>>();
                    self.kind.store(KIND_BOOL, Ordering::Release);
                    Ok(added)
                }
                KIND_BOOL => {
                    let list = self.bool_list.get().expect("bool_list initialized");
                    Ok(usize::from(list.insert(u8::from(b), doc_id)?)
                        * std::mem::size_of::<SkipNode<u8>>())
                }
                _ => Err(type_mismatch(&self.path, doc_id, "non-Bool", "Bool")),
            },
            ScalarValue::Str(s) => {
                let s_ref = s.as_ref();
                let node_bytes = std::mem::size_of::<SkipNode<StringKey>>() + s_ref.len();
                match kind {
                    KIND_UNTYPED => {
                        let list = self.string_list.get_or_init(|| Box::new(SkipList::new()));
                        let added = usize::from(list.insert(StringKey::new(s_ref), doc_id)?)
                            * node_bytes;
                        self.kind.store(KIND_STRING, Ordering::Release);
                        Ok(added)
                    }
                    KIND_STRING => {
                        let list = self.string_list.get().expect("string_list initialized");
                        Ok(usize::from(list.insert(StringKey::new(s_ref), doc_id)?) * node_bytes)
                    }
                    _ => Err(type_mismatch(&self.path, doc_id, "non-String", "String")),
                }
            }
        }
    }

    /// Commits a pre-validated [`ExtractedValue`] (scalar, `Null`, or `Array`),
    /// updating 3-state presence bitmaps before publishing SkipList entries.
    pub(crate) fn insert_validated(
        &self,
        doc_id: u32,
        value: ExtractedValue<'_>,
    ) -> Result<usize> {
        match value {
            ExtractedValue::Null => {
                self.null_bitmap.set(doc_id);
                Ok(0)
            }
            ExtractedValue::Int(i) => {
                self.present_bitmap.set(doc_id);
                self.insert_scalar(doc_id, ScalarValue::Int(i))
            }
            ExtractedValue::Float(f) => {
                self.present_bitmap.set(doc_id);
                self.insert_scalar(doc_id, ScalarValue::Float(f))
            }
            ExtractedValue::Bool(b) => {
                self.present_bitmap.set(doc_id);
                self.insert_scalar(doc_id, ScalarValue::Bool(b))
            }
            ExtractedValue::Str(s) => {
                self.present_bitmap.set(doc_id);
                self.insert_scalar(doc_id, ScalarValue::Str(s))
            }
            ExtractedValue::Array(elems) => {
                self.is_multivalue.store(true, Ordering::Release);
                self.present_bitmap.set(doc_id);
                let mut added = 0usize;
                for elem in elems {
                    added += self.insert_scalar(doc_id, elem)?;
                }
                Ok(added)
            }
        }
    }
}

pub(crate) fn type_mismatch(field: &str, doc_id: u32, expected: &str, found: &str) -> Error {
    Error::TypeMismatch {
        field: field.to_string(),
        doc_id: Some(u64::from(doc_id)),
        expected: expected.to_string(),
        found: found.to_string(),
    }
}

// ============================================================================
// Sorted Field Iterators
// ============================================================================

#[derive(Debug, Clone)]
pub(crate) enum FieldEntryIterInner<'a> {
    Empty,
    Int(SkipListIter<'a, i64>),
    Float(SkipListIter<'a, TotalNumber>),
    Bool(SkipListIter<'a, u8>),
    String(SkipListIter<'a, StringKey>),
}

/// Lock-free ascending iterator over `(FieldKey<'a>, local_id)` pairs for a
/// single [`super::MemTable`] field, automatically skipping tombstoned documents.
#[derive(Debug, Clone)]
pub struct FieldEntryIter<'a> {
    pub(crate) tombstones: &'a PagedAtomicBitmap,
    pub(crate) inner: FieldEntryIterInner<'a>,
}

impl<'a> FieldEntryIter<'a> {
    pub(crate) fn empty(tombstones: &'a PagedAtomicBitmap) -> Self {
        Self {
            tombstones,
            inner: FieldEntryIterInner::Empty,
        }
    }
}

impl<'a> Iterator for FieldEntryIter<'a> {
    type Item = (FieldKey<'a>, u32);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let next_pair = match &mut self.inner {
                FieldEntryIterInner::Empty => return None,
                FieldEntryIterInner::Int(it) => it.next().map(|(&k, id)| (FieldKey::Int(k), id)),
                FieldEntryIterInner::Float(it) => it.next().map(|(&k, id)| {
                    let fk = match k.0 {
                        NumberKey::Int(i) => FieldKey::Int(i),
                        NumberKey::Float(f) => FieldKey::Float(encode_f64(f)),
                    };
                    (fk, id)
                }),
                FieldEntryIterInner::Bool(it) => {
                    it.next().map(|(&k, id)| (FieldKey::Bool(k != 0), id))
                }
                FieldEntryIterInner::String(it) => {
                    it.next().map(|(k, id)| (FieldKey::Str(k.as_str()), id))
                }
            }?;

            if !self.tombstones.is_set(next_pair.1) {
                return Some(next_pair);
            }
        }
    }
}

impl FusedIterator for FieldEntryIter<'_> {}

/// Lock-free ascending iterator over live `local_id`s for a single [`super::MemTable`]
/// field in sorted key order (for `ORDER BY`), automatically skipping tombstones.
#[cfg(test)]
#[derive(Debug, Clone)]
pub struct FieldDocIdIter<'a> {
    pub(crate) inner: FieldEntryIter<'a>,
}

#[cfg(test)]
impl Iterator for FieldDocIdIter<'_> {
    type Item = u32;

    #[inline]
    fn next(&mut self) -> Option<u32> {
        self.inner.next().map(|(_, id)| id)
    }
}

#[cfg(test)]
impl FusedIterator for FieldDocIdIter<'_> {}
