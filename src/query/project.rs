//! Covering-index and hybrid selective field projections (`select` / `project` /
//! `for_each_projected` / `explain_projection`) for static [`crate::Index`]
//! queries.
//!
//! When every requested field is backed by a scalar indexed column with an
//! $O(1)$ inverse rank array (`value_for_doc`), projections read directly from
//! flat SoA columns with **zero raw-JSON parsing**. Any uncovered (unindexed or
//! multi-valued array) field is extracted selectively via `PathTrie`.

use std::borrow::Cow;

use crate::error::Result;
use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields, validate_field_path};
use crate::format::{FieldId, FieldTable, SstableView};
use crate::num::NumberKey;

use super::exec::Query;
use super::types::{ProjectedRow, ProjectedValue, ProjectionPlan, ProjectionStrategy};

/// Resolved source for one projected column in a [`Query::select`] plan.
enum ProjectedSource {
    /// $O(1)$ covering-index lookup via the column's inverse rank array.
    Covered(FieldId),
    /// Selective raw-JSON extraction at `slot` inside the compiled `PathTrie`.
    Extract(usize),
}

/// Validates requested projection field paths and classifies each into either
/// covering-index $O(1)$ lookup or selective raw-JSON `PathTrie` extraction.
fn plan_projection<'f>(
    view: &SstableView<'_>,
    fields: &'f [&'f str],
) -> Result<(Vec<ProjectedSource>, Vec<&'f str>, ProjectionPlan)> {
    let mut sources = Vec::with_capacity(fields.len());
    let mut covered_names = Vec::new();
    let mut extracted_names = Vec::new();
    let mut extract_paths: Vec<&'f str> = Vec::new();

    for &path in fields {
        validate_field_path(path)?;
        if let Some(fid) = view.field_id(path)
            && let Some(table) = view.field_table_by_id(fid)
            && table_supports_covering(table)
        {
            sources.push(ProjectedSource::Covered(fid));
            covered_names.push(path.to_owned());
        } else {
            let slot = extract_paths.len();
            extract_paths.push(path);
            sources.push(ProjectedSource::Extract(slot));
            extracted_names.push(path.to_owned());
        }
    }

    let strategy = match (covered_names.is_empty(), extracted_names.is_empty()) {
        (false, true) => ProjectionStrategy::CoveringIndex,
        (false, false) => ProjectionStrategy::HybridCoveringAndExtract,
        (true, _) => ProjectionStrategy::SelectiveExtract,
    };

    let plan = ProjectionPlan {
        strategy,
        covered_fields: covered_names,
        extracted_fields: extracted_names,
    };
    Ok((sources, extract_paths, plan))
}

/// Returns `true` when `table` supports $O(1)$ scalar `value_for_doc` lookup
/// without touching raw JSON bytes.
#[inline]
fn table_supports_covering(table: FieldTable<'_>) -> bool {
    !table.is_multivalue() && table.has_rank_index()
}

/// Reads a single covered scalar field value directly from its SoA column in
/// $O(1)$ time with zero JSON parsing.
#[inline]
fn read_covered_value<'a>(table: FieldTable<'a>, doc_id: u32) -> ProjectedValue<'a> {
    if table.presence().is_null(doc_id) {
        return ProjectedValue::Null;
    }
    match table {
        FieldTable::Int(t) => match t.value_for_doc(doc_id) {
            Some(v) => ProjectedValue::Int(v),
            None => ProjectedValue::Missing,
        },
        FieldTable::Float(t) => match t.value_for_doc_number(doc_id) {
            Some(NumberKey::Int(i)) => ProjectedValue::Int(i),
            Some(NumberKey::Float(f)) => ProjectedValue::Float(f),
            None => ProjectedValue::Missing,
        },
        FieldTable::String(t) => match t.value_for_doc(doc_id) {
            Some(s) => ProjectedValue::Str(Cow::Borrowed(s)),
            None => ProjectedValue::Missing,
        },
        FieldTable::Bool(t) => match t.value_for_doc(doc_id) {
            Some(b) => ProjectedValue::Bool(b),
            None => ProjectedValue::Missing,
        },
    }
}

#[inline]
fn extracted_to_projected<'a>(val: Option<ExtractedValue<'a>>) -> ProjectedValue<'a> {
    match val {
        None => ProjectedValue::Missing,
        Some(ExtractedValue::Null) => ProjectedValue::Null,
        Some(ExtractedValue::Int(i)) => ProjectedValue::Int(i),
        Some(ExtractedValue::Float(f)) => ProjectedValue::Float(f),
        Some(ExtractedValue::Str(s)) => ProjectedValue::Str(s),
        Some(ExtractedValue::Bool(b)) => ProjectedValue::Bool(b),
        Some(ExtractedValue::Array(items)) => ProjectedValue::Array(
            items
                .into_iter()
                .map(|s| match s {
                    ScalarValue::Int(i) => ProjectedValue::Int(i),
                    ScalarValue::Float(f) => ProjectedValue::Float(f),
                    ScalarValue::Str(st) => ProjectedValue::Str(st),
                    ScalarValue::Bool(b) => ProjectedValue::Bool(b),
                })
                .collect(),
        ),
    }
}

impl<'a> Query<'a> {
    /// Returns the structured [`ProjectionPlan`] describing whether `fields`
    /// will execute via [`ProjectionStrategy::CoveringIndex`] (zero raw-JSON
    /// parse), [`ProjectionStrategy::HybridCoveringAndExtract`], or
    /// [`ProjectionStrategy::SelectiveExtract`].
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidSchema`] if any requested field path is empty or
    /// contains an empty dot segment (e.g. `".a..b."`).
    pub fn explain_projection(&self, fields: &[&str]) -> Result<ProjectionPlan> {
        let (_, _, plan) = plan_projection(&self.view, fields)?;
        Ok(plan)
    }

    /// Streams projected rows for `fields` directly into `f`.
    ///
    /// Uses the zero-JSON-parse covering-index fast path whenever every
    /// requested field is a covered scalar indexed column, and selective
    /// `PathTrie` extraction only for uncovered fields.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidSchema`] if any field path is malformed.
    pub fn for_each_projected<'f>(
        &self,
        fields: &'f [&'f str],
        mut f: impl FnMut(ProjectedRow<'a>),
    ) -> Result<()>
    where
        'f: 'a,
    {
        let (sources, extract_paths, _) = plan_projection(&self.view, fields)?;
        let covered_tables: Vec<Option<FieldTable<'a>>> = sources
            .iter()
            .map(|src| match *src {
                ProjectedSource::Covered(fid) => self.view.field_table_by_id(fid),
                ProjectedSource::Extract(_) => None,
            })
            .collect();

        let trie = if extract_paths.is_empty() {
            None
        } else {
            Some(PathTrie::new(&extract_paths))
        };
        let mut scratch: Vec<Option<ExtractedValue<'a>>> = vec![None; extract_paths.len()];
        let view = &self.view;

        self.for_each_doc_id(|doc_id| {
            if let Some(t) = &trie {
                scratch.fill(None);
                if let Some(raw) = view.doc_bytes(doc_id) {
                    let _ = extract_fields(raw, t, &mut scratch);
                }
            }

            let mut row_fields = Vec::with_capacity(fields.len());
            for (i, (&name, src)) in fields.iter().zip(sources.iter()).enumerate() {
                let val = match *src {
                    ProjectedSource::Covered(_) => match covered_tables[i] {
                        Some(tbl) => read_covered_value(tbl, doc_id),
                        None => ProjectedValue::Missing,
                    },
                    ProjectedSource::Extract(slot) => extracted_to_projected(scratch[slot].take()),
                };
                row_fields.push((name, val));
            }
            f(ProjectedRow {
                doc_id: doc_id as u64,
                fields: row_fields,
            });
        });

        Ok(())
    }

    /// Projects only the requested `fields` for every matched document.
    ///
    /// Uses the zero-JSON-parse covering-index fast path when all fields are
    /// covered indexed scalar columns.
    ///
    /// # Errors
    /// Returns [`crate::Error::InvalidSchema`] if any field path is malformed.
    pub fn select<'f>(&self, fields: &'f [&'f str]) -> Result<Vec<ProjectedRow<'a>>>
    where
        'f: 'a,
    {
        let cap = self
            .matches
            .capacity_hint(self.view.doc_count())
            .min(self.page.max_take());
        let mut out = Vec::with_capacity(cap.min(4096));
        self.for_each_projected(fields, |row| out.push(row))?;
        Ok(out)
    }

    /// Alias for [`Query::select`].
    #[inline]
    pub fn project<'f>(&self, fields: &'f [&'f str]) -> Result<Vec<ProjectedRow<'a>>>
    where
        'f: 'a,
    {
        self.select(fields)
    }
}
