//! Compiled dot-path prefix tree ([`PathTrie`]) and extracted value types.

use std::borrow::Cow;

use crate::error::{Error, Result};

/// Validates a dot-separated field path, rejecting empty paths or any empty segment
/// (such as `""`, `".a"`, `"a."`, `"a..b"`, or `".a..b."`) with [`Error::InvalidSchema`].
pub fn validate_field_path(path: &str) -> Result<()> {
    if path.is_empty() || path.split('.').any(str::is_empty) {
        return Err(Error::InvalidSchema(format!(
            "invalid field path '{path}': path and dot-separated segments must be non-empty"
        )));
    }
    Ok(())
}

/// Compiled **prefix tree (trie)** of dot-separated JSON field paths (e.g. `"title"`,
/// `"user.address.city"`).
///
/// Each edge in the trie represents one JSON object key segment between `.` delimiters. Shared
/// prefixes share a single interior node, and all key bytes live in a single contiguous
/// `key_arena` buffer for cache locality.
///
/// `PathTrie` is immutable and `Send + Sync`, so it can be constructed once and shared across
/// worker threads via `std::thread::scope`.
#[derive(Debug, Clone)]
pub struct PathTrie {
    pub(super) nodes: Vec<TrieNode>,
    /// Contiguous UTF-8 storage for all child key segments across the trie.
    key_arena: Vec<u8>,
    /// Original dot-separated path string for each output slot (for diagnostic errors).
    paths: Vec<String>,
    /// `true` when every registered path is a distinct top-level key (no `.` segments and no
    /// duplicate paths), enabling the non-recursive flat object extraction fast path.
    pub(super) is_flat_unique: bool,
}

#[derive(Debug, Clone, Default)]
pub(super) struct TrieNode {
    pub(super) leaves: Vec<usize>,
    len_mask: u64,
    has_long_key: bool,
    pub(super) children: Vec<TrieChild>,
}

#[derive(Debug, Clone, Copy)]
pub(super) struct TrieChild {
    key_off: usize,
    key_len: usize,
    pub(super) node_idx: usize,
    flat_slot: usize,
}

impl PathTrie {
    /// Validates every path with [`validate_field_path`] and compiles a [`PathTrie`].
    #[allow(dead_code)]
    pub fn try_new<S: AsRef<str>>(paths: &[S]) -> Result<Self> {
        for p in paths {
            validate_field_path(p.as_ref())?;
        }
        Ok(Self::new(paths))
    }

    /// Compiles a slice of dot-separated field paths into an immutable [`PathTrie`].
    ///
    /// The path at position `i` writes its extracted value into `out[i]` when passed to
    /// [`super::extract_fields`] or [`super::scan_and_extract_stream`].
    pub fn new<S: AsRef<str>>(paths: &[S]) -> Self {
        let mut nodes = vec![TrieNode::default()];
        let mut key_arena = Vec::new();
        let mut owned_paths = Vec::with_capacity(paths.len());

        for (field_idx, path) in paths.iter().enumerate() {
            let p = path.as_ref();
            owned_paths.push(p.to_string());
            let mut cur = 0usize;
            for segment in p.split('.') {
                let seg_bytes = segment.as_bytes();
                let next_idx = if let Some(existing) = nodes[cur]
                    .children
                    .iter()
                    .find(|c| &key_arena[c.key_off..c.key_off + c.key_len] == seg_bytes)
                    .map(|c| c.node_idx)
                {
                    existing
                } else {
                    let new_idx = nodes.len();
                    nodes.push(TrieNode::default());
                    let key_off = key_arena.len();
                    key_arena.extend_from_slice(seg_bytes);
                    let cur_node = &mut nodes[cur];
                    if seg_bytes.len() < 64 {
                        cur_node.len_mask |= 1u64 << seg_bytes.len();
                    } else {
                        cur_node.has_long_key = true;
                    }
                    cur_node.children.push(TrieChild {
                        key_off,
                        key_len: seg_bytes.len(),
                        node_idx: new_idx,
                        flat_slot: usize::MAX,
                    });
                    new_idx
                };
                cur = next_idx;
            }
            nodes[cur].leaves.push(field_idx);
        }

        let is_flat_unique = !paths.is_empty()
            && nodes.len() == 1 + nodes[0].children.len()
            && nodes[1..]
                .iter()
                .all(|n| n.children.is_empty() && n.leaves.len() == 1);

        if is_flat_unique {
            let root_children_len = nodes[0].children.len();
            for i in 0..root_children_len {
                let child_node = nodes[0].children[i].node_idx;
                let slot = nodes[child_node].leaves[0];
                nodes[0].children[i].flat_slot = slot;
            }
        }

        for node in &mut nodes {
            node.children.sort_by(|a, b| {
                let ka = &key_arena[a.key_off..a.key_off + a.key_len];
                let kb = &key_arena[b.key_off..b.key_off + b.key_len];
                ka.cmp(kb)
            });
        }

        Self {
            nodes,
            key_arena,
            paths: owned_paths,
            is_flat_unique,
        }
    }

    /// Returns the number of indexed field paths stored in this trie.
    #[inline]
    pub fn field_count(&self) -> usize {
        self.paths.len()
    }

    /// Returns the registered dot-path string for output slot `idx`, if in bounds.
    #[inline]
    pub fn field_name(&self, idx: usize) -> Option<&str> {
        self.paths.get(idx).map(String::as_str)
    }

    #[inline(always)]
    pub(super) fn find_child(&self, node: &TrieNode, key: &[u8]) -> Option<usize> {
        let len = key.len();
        if len < 64 {
            if (node.len_mask & (1u64 << len)) == 0 {
                return None;
            }
        } else if !node.has_long_key {
            return None;
        }

        let arena = self.key_arena.as_slice();
        if node.children.len() <= 16 {
            for child in &node.children {
                if child.key_len == len && &arena[child.key_off..child.key_off + len] == key {
                    return Some(child.node_idx);
                }
            }
            None
        } else {
            node.children
                .binary_search_by(|c| arena[c.key_off..c.key_off + c.key_len].cmp(key))
                .ok()
                .map(|i| node.children[i].node_idx)
        }
    }

    #[inline(always)]
    pub(super) fn find_flat_slot(&self, root: &TrieNode, key: &[u8]) -> Option<usize> {
        let len = key.len();
        if len < 64 {
            if (root.len_mask & (1u64 << len)) == 0 {
                return None;
            }
        } else if !root.has_long_key {
            return None;
        }

        let arena = self.key_arena.as_slice();
        if root.children.len() <= 16 {
            for child in &root.children {
                if child.key_len == len && &arena[child.key_off..child.key_off + len] == key {
                    return Some(child.flat_slot);
                }
            }
            None
        } else {
            root.children
                .binary_search_by(|c| arena[c.key_off..c.key_off + c.key_len].cmp(key))
                .ok()
                .map(|i| root.children[i].flat_slot)
        }
    }
}

/// A non-null scalar JSON value extracted as an element of [`ExtractedValue::Array`].
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue<'a> {
    /// 64-bit signed integer.
    Int(i64),
    /// IEEE-754 double-precision float.
    Float(f64),
    /// UTF-8 string, zero-copy borrowed when unescaped or owned when escape-decoded.
    Str(Cow<'a, str>),
    /// JSON boolean (`true` or `false`).
    Bool(bool),
}

/// A JSON value extracted for an indexed field path.
///
/// Preserves the explicit 3-state presence model:
/// - Key absent -> `None` in output slice (`IS_MISSING`).
/// - Key present with `null` -> `Some(ExtractedValue::Null)` (`IS_NULL`).
/// - Key present with a scalar or array (including empty `[]`) -> `Some(Int | Float | Str | Bool | Array)` (`EXISTS`).
#[derive(Debug, Clone, PartialEq)]
pub enum ExtractedValue<'a> {
    /// 64-bit signed integer.
    Int(i64),
    /// IEEE-754 double-precision float (decimals, exponents, or `i64` overflow).
    Float(f64),
    /// UTF-8 string, borrowed zero-copy when unescaped or owned when unescaped on demand.
    Str(Cow<'a, str>),
    /// JSON boolean (`true` or `false`).
    Bool(bool),
    /// Explicit JSON `null`.
    Null,
    /// Multi-valued JSON array of non-null scalar elements (empty `Vec` for `[]` or `[null]`).
    Array(Vec<ScalarValue<'a>>),
}
