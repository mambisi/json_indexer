//! Covering-index and hybrid selective field projections (`select` / `project` /
//! `for_each_projected` / `explain_projection`) for [`SnapshotQuery`] and
//! [`ConcurrentQuery`].
//!
//! When every requested field is backed by a covered scalar SSTable column (and
//! there are no live `MemTable` segments containing the matched document),
//! projections read directly from flat SoA columns with **zero raw-JSON parsing**.
//! Uncovered or `MemTable`-resident rows fall back seamlessly to selective
//! `PathTrie` extraction for only the uncovered fields.

use std::borrow::Cow;

use crate::error::Result;
use crate::extract::{ExtractedValue, PathTrie, ScalarValue, extract_fields, validate_field_path};
use crate::format::FieldTable;
use crate::num::NumberKey;
use crate::query::{ProjectedRow, ProjectedValue, ProjectionPlan, ProjectionStrategy};

use super::mvcc::{Version, unpack_route};
use super::query::{ConcurrentQuery, SnapshotQuery};

/// Per-field projection classification for multi-segment LSM snapshots.
enum MultiSource {
    /// Covered on SSTables via $O(1)$ inverse rank array (`value_for_doc`),
    /// with selective extraction fallback at `extract_slot` for `MemTable` rows.
    SstCovered { field_name: String, extract_slot: usize },
    /// Always extracted selectively via `PathTrie`.
    ExtractOnly { extract_slot: usize },
}

fn validate_projection_paths(fields: &[&str]) -> Result<()> {
    for &path in fields {
        validate_field_path(path)?;
    }
    Ok(())
}

#[inline]
fn sst_table_supports_covering(table: FieldTable<'_>) -> bool {
    !table.is_multivalue() && table.has_rank_index()
}

#[inline]
fn read_sst_covered_value<'a>(table: FieldTable<'a>, doc_id: u32) -> ProjectedValue<'a> {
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
        FieldTable::Bool(t) => match t.value_for_doc(doc_id) {
            Some(b) => ProjectedValue::Bool(b),
            None => ProjectedValue::Missing,
        },
        FieldTable::String(t) => match t.value_for_doc(doc_id) {
            Some(s) => ProjectedValue::Str(Cow::Borrowed(s)),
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

fn plan_multi_projection<'f>(
    ver: &Version,
    fields: &'f [&'f str],
) -> Result<(Vec<MultiSource>, Vec<&'f str>, ProjectionPlan)> {
    validate_projection_paths(fields)?;

    let has_mem = !ver.frozen.is_empty()
        || ver
            .active
            .non_empty_mask
            .load(std::sync::atomic::Ordering::Acquire)
            != 0;
    let has_sst = !ver.sstables.is_empty();

    let mut sources = Vec::with_capacity(fields.len());
    let mut covered_names = Vec::new();
    let mut extracted_names = Vec::new();
    let mut extract_paths: Vec<&'f str> = Vec::new();

    for &path in fields {
        let all_ssts_cover = has_sst
            && ver.sstables.iter().all(|seg| {
                seg.index
                    .view()
                    .field_table(path)
                    .is_some_and(sst_table_supports_covering)
            });

        if all_ssts_cover && !has_mem {
            // Pure SSTable covering path — zero PathTrie extraction needed!
            sources.push(MultiSource::SstCovered {
                field_name: path.to_owned(),
                extract_slot: usize::MAX,
            });
            covered_names.push(path.to_owned());
        } else if all_ssts_cover {
            let slot = extract_paths.len();
            extract_paths.push(path);
            sources.push(MultiSource::SstCovered {
                field_name: path.to_owned(),
                extract_slot: slot,
            });
            covered_names.push(path.to_owned());
        } else {
            let slot = extract_paths.len();
            extract_paths.push(path);
            sources.push(MultiSource::ExtractOnly { extract_slot: slot });
            extracted_names.push(path.to_owned());
        }
    }

    let strategy = match (covered_names.is_empty(), extracted_names.is_empty()) {
        (false, true) if !has_mem => ProjectionStrategy::CoveringIndex,
        (false, _) => ProjectionStrategy::HybridCoveringAndExtract,
        (true, _) => ProjectionStrategy::SelectiveExtract,
    };

    let plan = ProjectionPlan {
        strategy,
        covered_fields: covered_names,
        extracted_fields: extracted_names,
    };
    Ok((sources, extract_paths, plan))
}

impl<'a> SnapshotQuery<'a> {
    /// Returns the structured [`ProjectionPlan`] for `fields` across this snapshot.
    pub fn explain_projection(&self, fields: &[&str]) -> Result<ProjectionPlan> {
        let (_, _, plan) = plan_multi_projection(&self.snap.version, fields)?;
        Ok(plan)
    }

    /// Streams projected rows for `fields` directly into `f`.
    pub fn for_each_projected<'f>(
        &self,
        fields: &'f [&'f str],
        mut f: impl FnMut(ProjectedRow<'a>),
    ) -> Result<()>
    where
        'f: 'a,
    {
        let ver = &self.snap.version;
        let (sources, extract_paths, _) = plan_multi_projection(ver, fields)?;
        let trie = if extract_paths.is_empty() {
            None
        } else {
            Some(PathTrie::new(&extract_paths))
        };
        let mut scratch: Vec<Option<ExtractedValue<'a>>> = vec![None; extract_paths.len()];
        let need_extract_for_sst = sources
            .iter()
            .any(|s| matches!(s, MultiSource::ExtractOnly { .. }));

        let snap = self.snap;
        self.for_each_doc_id(|gid| {
            // Locate SSTable `(seg_idx, local_id)` in O(1) via `MvccTables::get_route`.
            let sst_loc: Option<(usize, u32)> =
                unpack_route(ver.mvcc.get_route(gid)).and_then(|(is_sst, _, seg_id, lid)| {
                    if !is_sst {
                        return None;
                    }
                    ver.sstables
                        .iter()
                        .position(|s| s.seg_id == seg_id)
                        .map(|idx| (idx, lid))
                });

            let run_extract = match sst_loc {
                Some(_) => need_extract_for_sst,
                None => true,
            };

            if run_extract
                && let Some(t) = &trie
            {
                scratch.fill(None);
                if let Some(raw) = snap.doc_raw(gid) {
                    let _ = extract_fields(raw, t, &mut scratch);
                }
            }

            let mut row_fields = Vec::with_capacity(fields.len());
            for (&name, src) in fields.iter().zip(sources.iter()) {
                let val = match src {
                    MultiSource::SstCovered {
                        field_name,
                        extract_slot,
                    } => {
                        if let Some((seg_idx, lid)) = sst_loc {
                            match ver.sstables[seg_idx].index.view().field_table(field_name) {
                                Some(tbl) => read_sst_covered_value(tbl, lid),
                                None => ProjectedValue::Missing,
                            }
                        } else if *extract_slot != usize::MAX {
                            extracted_to_projected(scratch[*extract_slot].take())
                        } else {
                            ProjectedValue::Missing
                        }
                    }
                    MultiSource::ExtractOnly { extract_slot } => {
                        extracted_to_projected(scratch[*extract_slot].take())
                    }
                };
                row_fields.push((name, val));
            }

            f(ProjectedRow {
                doc_id: gid,
                fields: row_fields,
            });
        });

        Ok(())
    }

    /// Projects only the requested `fields` for every matched document.
    pub fn select<'f>(&self, fields: &'f [&'f str]) -> Result<Vec<ProjectedRow<'a>>>
    where
        'f: 'a,
    {
        let mut out = Vec::new();
        self.for_each_projected(fields, |row| out.push(row))?;
        Ok(out)
    }

    /// Alias for [`SnapshotQuery::select`].
    #[inline]
    pub fn project<'f>(&self, fields: &'f [&'f str]) -> Result<Vec<ProjectedRow<'a>>>
    where
        'f: 'a,
    {
        self.select(fields)
    }
}

impl ConcurrentQuery {
    /// Returns the structured [`ProjectionPlan`] for `fields`.
    #[inline]
    pub fn explain_projection(&self, fields: &[&str]) -> Result<ProjectionPlan> {
        self.as_snapshot_query().explain_projection(fields)
    }

    /// Streams projected rows for `fields` directly into `f`.
    #[inline]
    pub fn for_each_projected<'f>(
        &self,
        fields: &'f [&'f str],
        f: impl FnMut(ProjectedRow<'_>),
    ) -> Result<()> {
        self.as_snapshot_query().for_each_projected(fields, f)
    }

    /// Projects only the requested `fields` for every matched document, returning
    /// owned `'static` [`ProjectedValue`]s inside each row.
    pub fn select<'f>(&self, fields: &'f [&'f str]) -> Result<Vec<ProjectedRow<'f>>> {
        let mut out = Vec::new();
        self.as_snapshot_query().for_each_projected(fields, |row| {
            let owned_fields: Vec<(&'f str, ProjectedValue<'f>)> = fields
                .iter()
                .zip(row.fields.into_iter())
                .map(|(&name, (_, v))| (name, v.into_owned()))
                .collect();
            out.push(ProjectedRow {
                doc_id: row.doc_id,
                fields: owned_fields,
            });
        })?;
        Ok(out)
    }

    /// Alias for [`ConcurrentQuery::select`].
    #[inline]
    pub fn project<'f>(&self, fields: &'f [&'f str]) -> Result<Vec<ProjectedRow<'f>>> {
        self.select(fields)
    }
}
