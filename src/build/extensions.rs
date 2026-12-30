//! Builders for optional `JIDX0005` extensions: composite multi-column indexes
//! ([`CompositeSpec`] -> [`CompositeColumn`]) and embedded full-text inverted
//! indexes ([`FullTextWriter`]).
//!
//! Runs only when composite indexes or full-text fields are configured on
//! [`crate::IndexBuilder`], adding zero overhead to standard single-field builds.

use std::cmp::Ordering;

use crate::ds::{FlatMap, FlatSet};
use crate::error::{Error, Result};
use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields, validate_field_path};
use crate::format::{CompositeColumn, CompositeOwnedVal, CompositeVal, FieldType};
use crate::fulltext::FullTextWriter;

/// Configuration for a named multi-column composite index registered on
/// [`crate::IndexBuilder`].
#[derive(Debug, Clone)]
pub(crate) struct CompositeSpec {
    pub(crate) name: String,
    pub(crate) fields: Vec<String>,
}

/// Owned sorted data backing one [`CompositeColumn`] during `JIDX0005` serialization.
pub(crate) struct BuiltComposite {
    pub(crate) name: String,
    pub(crate) fields: Vec<String>,
    pub(crate) field_types: Vec<FieldType>,
    pub(crate) values: Vec<CompositeOwnedVal>,
    pub(crate) doc_ids: Vec<u32>,
}

impl BuiltComposite {
    /// Borrows a [`CompositeColumn`] view referencing `field_refs` and `val_refs`.
    pub(crate) fn as_column<'a>(
        &'a self,
        field_refs: &'a [&'a str],
        val_refs: &'a [CompositeVal<'a>],
    ) -> CompositeColumn<'a> {
        CompositeColumn {
            name: self.name.as_str(),
            fields: field_refs,
            field_types: &self.field_types,
            values: val_refs,
            doc_ids: &self.doc_ids,
        }
    }
}

/// Validates composite index specifications and full-text field paths.
pub(crate) fn validate_extension_specs(
    composites: &[CompositeSpec],
    fulltext_fields: &[String],
) -> Result<()> {
    let mut comp_names = FlatSet::with_capacity(composites.len());
    for comp in composites {
        if comp.name.is_empty() {
            return Err(Error::InvalidSchema(
                "composite index name cannot be empty".to_string(),
            ));
        }
        if !comp_names.insert(comp.name.as_str()) {
            return Err(Error::InvalidSchema(format!(
                "duplicate composite index name {:?}",
                comp.name
            )));
        }
        if comp.fields.len() < 2 {
            return Err(Error::InvalidSchema(format!(
                "composite index {:?} requires at least 2 fields",
                comp.name
            )));
        }
        let mut col_seen = FlatSet::with_capacity(comp.fields.len());
        for f in &comp.fields {
            validate_field_path(f)?;
            if !col_seen.insert(f.as_str()) {
                return Err(Error::InvalidSchema(format!(
                    "composite index {:?} contains duplicate column {:?}",
                    comp.name, f
                )));
            }
        }
    }

    let mut ft_seen = FlatSet::with_capacity(fulltext_fields.len());
    for f in fulltext_fields {
        validate_field_path(f)?;
        if !ft_seen.insert(f.as_str()) {
            return Err(Error::InvalidSchema(format!(
                "duplicate full-text field path {f:?}"
            )));
        }
    }
    Ok(())
}

/// Built composite columns and serialized `JFTX0001` full-text blobs.
pub(crate) type BuiltExtensions = (Vec<BuiltComposite>, Vec<(String, Vec<u8>)>);

/// Builds all configured composite tables and full-text inverted index blobs
/// from raw document slices (`doc_slices`).
pub(crate) fn build_extensions_from_docs<'a, 's, F>(
    doc_count: u32,
    mut doc_at: F,
    composites: &'s [CompositeSpec],
    fulltext_fields: &'s [String],
) -> Result<BuiltExtensions>
where
    F: FnMut(u32) -> &'a [u8],
{
    if composites.is_empty() && fulltext_fields.is_empty() {
        return Ok((Vec::new(), Vec::new()));
    }

    // Deduplicate all field paths needed across composites + full-text fields.
    let mut path_to_slot: FlatMap<&'s str, usize> =
        FlatMap::with_capacity(composites.len() * 2 + fulltext_fields.len());
    let mut unique_paths: Vec<&'s str> = Vec::new();
    let mut register = |p: &'s str| -> usize {
        if let Some(&slot) = path_to_slot.get(p) {
            slot
        } else {
            let slot = unique_paths.len();
            unique_paths.push(p);
            path_to_slot.insert(p, slot);
            slot
        }
    };

    let comp_slots: Vec<Vec<usize>> = composites
        .iter()
        .map(|c| c.fields.iter().map(|f| register(f.as_str())).collect())
        .collect();
    let ft_slots: Vec<usize> = fulltext_fields
        .iter()
        .map(|f| register(f.as_str()))
        .collect();

    let trie = PathTrie::try_new(&unique_paths)?;
    let mut scratch: Vec<Option<ExtractedValue<'a>>> = vec![None; unique_paths.len()];

    // Per-composite accumulated rows + inferred column types.
    let mut comp_rows: Vec<Vec<(Vec<CompositeOwnedVal>, u32)>> =
        composites.iter().map(|_| Vec::new()).collect();
    let mut comp_types: Vec<Vec<Option<FieldType>>> = composites
        .iter()
        .map(|c| vec![None; c.fields.len()])
        .collect();

    // Per-fulltext field writers.
    let mut ft_writers: Vec<FullTextWriter> = fulltext_fields
        .iter()
        .map(|_| FullTextWriter::with_doc_count(doc_count))
        .collect();

    for doc_id in 0..doc_count {
        scratch.fill(None);
        let raw = doc_at(doc_id);
        extract_fields(raw, &trie, &mut scratch)?;

        // Feed full-text writers.
        for (fi, &slot) in ft_slots.iter().enumerate() {
            match &scratch[slot] {
                Some(ExtractedValue::Str(s)) => {
                    ft_writers[fi].add_doc(doc_id, s.as_ref());
                }
                Some(ExtractedValue::Array(items)) => {
                    let mut joined = String::new();
                    for item in items {
                        if let ScalarValue::Str(s) = item {
                            if !joined.is_empty() {
                                joined.push(' ');
                            }
                            joined.push_str(s.as_ref());
                        }
                    }
                    if !joined.is_empty() {
                        ft_writers[fi].add_doc(doc_id, &joined);
                    }
                }
                _ => {}
            }
        }

        // Feed composite rows (a doc is indexed in a composite table when all
        // constituent columns are present non-null scalars).
        for (ci, slots) in comp_slots.iter().enumerate() {
            let mut row_vals: Vec<CompositeOwnedVal> = Vec::with_capacity(slots.len());
            let mut complete = true;
            for (col_idx, &slot) in slots.iter().enumerate() {
                let Some(val) = &scratch[slot] else {
                    complete = false;
                    break;
                };
                let (cv, ty) = match val {
                    ExtractedValue::Int(i) => (CompositeOwnedVal::Int(*i), FieldType::Int),
                    ExtractedValue::Float(f) => (CompositeOwnedVal::Float(*f), FieldType::Float),
                    ExtractedValue::Bool(b) => (CompositeOwnedVal::Bool(*b), FieldType::Bool),
                    ExtractedValue::Str(s) => {
                        (CompositeOwnedVal::Str(s.as_ref().to_owned()), FieldType::String)
                    }
                    ExtractedValue::Null | ExtractedValue::Array(_) => {
                        complete = false;
                        break;
                    }
                };
                comp_types[ci][col_idx] = match (comp_types[ci][col_idx], ty) {
                    (None, t) => Some(t),
                    (Some(a), b) if a == b => Some(a),
                    (Some(FieldType::Int), FieldType::Float)
                    | (Some(FieldType::Float), FieldType::Int) => Some(FieldType::Float),
                    (Some(a), b) => {
                        return Err(Error::TypeMismatch {
                            field: composites[ci].fields[col_idx].clone(),
                            doc_id: Some(doc_id as u64),
                            expected: format!("{a:?}"),
                            found: format!("{b:?}"),
                        });
                    }
                };
                row_vals.push(cv);
            }
            if complete {
                comp_rows[ci].push((row_vals, doc_id));
            }
        }
    }

    // Finalize composite columns sorted lexicographically by (col_0, ..., col_{K-1}, doc_id ASC).
    let mut built_composites = Vec::with_capacity(composites.len());
    for ((spec, mut rows), inferred) in composites
        .iter()
        .zip(comp_rows.into_iter())
        .zip(comp_types.into_iter())
    {
        let field_types: Vec<FieldType> = inferred
            .into_iter()
            .map(|t| t.unwrap_or(FieldType::String))
            .collect();
        rows.sort_unstable_by(|(va, da), (vb, db)| {
            for (x, y) in va.iter().zip(vb.iter()) {
                let ord = x.as_ref().cmp_total(&y.as_ref());
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            da.cmp(db)
        });
        let num_cols = spec.fields.len();
        let mut flat_vals = Vec::with_capacity(rows.len() * num_cols);
        let mut doc_ids = Vec::with_capacity(rows.len());
        for (vals, id) in rows {
            flat_vals.extend(vals);
            doc_ids.push(id);
        }
        built_composites.push(BuiltComposite {
            name: spec.name.clone(),
            fields: spec.fields.clone(),
            field_types,
            values: flat_vals,
            doc_ids,
        });
    }

    // Finalize full-text blobs.
    let mut built_ft = Vec::with_capacity(fulltext_fields.len());
    for (field, writer) in fulltext_fields.iter().zip(ft_writers.into_iter()) {
        let bytes = writer.finish()?;
        built_ft.push((field.clone(), bytes));
    }

    Ok((built_composites, built_ft))
}
