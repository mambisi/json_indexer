//! Layout planning and 8-byte aligned SoA serialization for [`CompositeColumn`].

use std::cmp::Ordering;

use crate::error::{Error, Result};
use crate::num::encode_f64;

use super::composite::{
    COMPOSITE_COL_DESC_FIXED_SIZE, COMPOSITE_HEADER_SIZE, CompositeColumn, CompositeVal,
    MAX_COMPOSITE_COLS,
};
use super::encoding::{align8_checked, prefix8};
use super::{ENCODING_DEFAULT, ENCODING_MIXED_NUMBER, FieldType};

/// Pre-computed byte offsets for serializing a [`CompositeColumn`].
#[derive(Debug, Clone)]
pub(crate) struct PlannedCompositeLayout {
    pub(crate) total_len: usize,
    pub(crate) doc_ids_off: usize,
    pub(crate) col_offs: Vec<usize>,
    pub(crate) col_lens: Vec<usize>,
    pub(crate) str_blob_lens: Vec<usize>,
}

impl CompositeColumn<'_> {
    /// Validates schema, cell types, and exact byte size required to serialize this composite table.
    pub(crate) fn measure_layout(&self) -> Result<PlannedCompositeLayout> {
        let k = self.fields.len();
        if k == 0 || k > MAX_COMPOSITE_COLS {
            return Err(Error::InvalidSchema(format!(
                "composite index '{}' must have 1..={MAX_COMPOSITE_COLS} columns, got {k}",
                self.name
            )));
        }
        if self.field_types.len() != k {
            return Err(Error::InvalidSchema(format!(
                "composite index '{}' field_types len ({}) != fields len ({k})",
                self.name,
                self.field_types.len()
            )));
        }
        if self.name.is_empty() || self.name.len() > u16::MAX as usize {
            return Err(Error::InvalidSchema(format!(
                "composite index name '{}' has invalid length",
                self.name
            )));
        }
        let n = self.doc_ids.len();
        let expected_vals = n.checked_mul(k).ok_or_else(|| {
            Error::CapacityExceeded(format!("composite '{}' cell count overflow", self.name))
        })?;
        if self.values.len() != expected_vals {
            return Err(Error::InvalidFormat(format!(
                "composite '{}' values len ({}) != doc_ids.len() * num_cols ({expected_vals})",
                self.name,
                self.values.len()
            )));
        }
        let _ = u32::try_from(n).map_err(|_| {
            Error::CapacityExceeded(format!(
                "composite '{}' row count exceeds u32::MAX",
                self.name
            ))
        })?;

        let mut header_len = COMPOSITE_HEADER_SIZE;
        for &fname in self.fields {
            if fname.is_empty() || fname.len() > u16::MAX as usize {
                return Err(Error::InvalidSchema(format!(
                    "composite '{}' contains invalid column name '{fname}'",
                    self.name
                )));
            }
            let desc = align8_checked(COMPOSITE_COL_DESC_FIXED_SIZE + fname.len()).ok_or_else(
                || Error::CapacityExceeded("composite descriptor overflow".to_string()),
            )?;
            header_len = header_len
                .checked_add(desc)
                .ok_or_else(|| Error::CapacityExceeded("composite header overflow".to_string()))?;
        }

        let mut cursor = header_len;
        let mut col_offs = Vec::with_capacity(k);
        let mut col_lens = Vec::with_capacity(k);
        let mut str_blob_lens = Vec::with_capacity(k);

        for (c, &ft) in self.field_types.iter().enumerate() {
            let mut blob_len_u64 = 0u64;
            for r in 0..n {
                let v = self.values[r * k + c];
                match (ft, v) {
                    (FieldType::Int, CompositeVal::Int(_))
                    | (FieldType::Float, CompositeVal::Int(_) | CompositeVal::Float(_))
                    | (FieldType::Bool, CompositeVal::Bool(_)) => {}
                    (FieldType::String, CompositeVal::Str(s)) => {
                        blob_len_u64 =
                            blob_len_u64.checked_add(s.len() as u64).ok_or_else(|| {
                                Error::CapacityExceeded(format!(
                                    "composite '{}' string blob overflow",
                                    self.name
                                ))
                            })?;
                    }
                    _ => {
                        return Err(Error::TypeMismatch {
                            field: self.fields[c].to_string(),
                            doc_id: Some(self.doc_ids[r] as u64),
                            expected: format!("{ft:?}"),
                            found: format!("{:?}", v.field_type()),
                        });
                    }
                }
            }
            if blob_len_u64 > u32::MAX as u64 {
                return Err(Error::CapacityExceeded(format!(
                    "composite '{}' string column '{}' exceeds u32::MAX bytes",
                    self.name, self.fields[c]
                )));
            }
            let blob_len = blob_len_u64 as usize;
            let col_len = match ft {
                FieldType::Int => n.checked_mul(8).ok_or_else(|| {
                    Error::CapacityExceeded("composite int col overflow".to_string())
                })?,
                FieldType::Float => {
                    let tags_padded = align8_checked(n).ok_or_else(|| {
                        Error::CapacityExceeded("composite float tags overflow".to_string())
                    })?;
                    let payloads = n.checked_mul(8).ok_or_else(|| {
                        Error::CapacityExceeded("composite float payloads overflow".to_string())
                    })?;
                    tags_padded.checked_add(payloads).ok_or_else(|| {
                        Error::CapacityExceeded("composite float col overflow".to_string())
                    })?
                }
                FieldType::Bool => align8_checked(n).ok_or_else(|| {
                    Error::CapacityExceeded("composite bool col overflow".to_string())
                })?,
                FieldType::String => {
                    let p8_len = n.checked_mul(8).ok_or_else(|| {
                        Error::CapacityExceeded("composite str p8 overflow".to_string())
                    })?;
                    let offs_len = n
                        .checked_add(1)
                        .and_then(|c| c.checked_mul(4))
                        .ok_or_else(|| {
                            Error::CapacityExceeded("composite str offs overflow".to_string())
                        })?;
                    let blob_off = align8_checked(p8_len.checked_add(offs_len).ok_or_else(
                        || Error::CapacityExceeded("composite str blob off overflow".to_string()),
                    )?)
                    .ok_or_else(|| {
                        Error::CapacityExceeded("composite str align overflow".to_string())
                    })?;
                    align8_checked(blob_off.checked_add(blob_len).ok_or_else(|| {
                        Error::CapacityExceeded("composite str end overflow".to_string())
                    })?)
                    .ok_or_else(|| {
                        Error::CapacityExceeded("composite str final align overflow".to_string())
                    })?
                }
            };
            col_offs.push(cursor);
            col_lens.push(col_len);
            str_blob_lens.push(blob_len);
            cursor = cursor
                .checked_add(col_len)
                .ok_or_else(|| Error::CapacityExceeded("composite table overflow".to_string()))?;
        }

        let doc_ids_off = cursor;
        let doc_ids_padded = align8_checked(
            n.checked_mul(4)
                .ok_or_else(|| Error::CapacityExceeded("composite doc_ids overflow".to_string()))?,
        )
        .ok_or_else(|| Error::CapacityExceeded("composite doc_ids align overflow".to_string()))?;
        let total_len = doc_ids_off
            .checked_add(doc_ids_padded)
            .ok_or_else(|| Error::CapacityExceeded("composite total len overflow".to_string()))?;

        Ok(PlannedCompositeLayout {
            total_len,
            doc_ids_off,
            col_offs,
            col_lens,
            str_blob_lens,
        })
    }

    /// Validates row sort order and writes this composite table into pre-zeroed `dst`
    /// (`dst.len() == layout.total_len`).
    pub(crate) fn write_into(
        &self,
        layout: &PlannedCompositeLayout,
        dst: &mut [u8],
    ) -> Result<()> {
        let k = self.fields.len();
        let n = self.doc_ids.len();
        if dst.len() != layout.total_len {
            return Err(Error::InvalidFormat(format!(
                "composite '{}' buffer length mismatch",
                self.name
            )));
        }

        for r in 1..n {
            let prev_row = &self.values[(r - 1) * k..r * k];
            let cur_row = &self.values[r * k..(r + 1) * k];
            let mut ord = Ordering::Equal;
            for c in 0..k {
                ord = prev_row[c].cmp_total(&cur_row[c]);
                if ord != Ordering::Equal {
                    break;
                }
            }
            if ord == Ordering::Equal {
                ord = self.doc_ids[r - 1].cmp(&self.doc_ids[r]);
            }
            if ord == Ordering::Greater {
                return Err(Error::InvalidFormat(format!(
                    "composite index '{}' rows are not sorted at row {r}",
                    self.name
                )));
            }
        }

        dst[0..4].copy_from_slice(&(n as u32).to_le_bytes());
        dst[4..6].copy_from_slice(&(k as u16).to_le_bytes());
        dst[6..8].copy_from_slice(&0u16.to_le_bytes());
        dst[8..16].copy_from_slice(&(layout.doc_ids_off as u64).to_le_bytes());

        let mut desc_cur = COMPOSITE_HEADER_SIZE;
        for c in 0..k {
            let ft = self.field_types[c];
            let col_enc = if ft == FieldType::Float {
                ENCODING_MIXED_NUMBER
            } else {
                ENCODING_DEFAULT
            };
            let nb = self.fields[c].as_bytes();
            dst[desc_cur] = ft.as_u8();
            dst[desc_cur + 1] = col_enc;
            dst[desc_cur + 2..desc_cur + 4].copy_from_slice(&(nb.len() as u16).to_le_bytes());
            dst[desc_cur + 4..desc_cur + 8].copy_from_slice(&0u32.to_le_bytes());
            dst[desc_cur + 8..desc_cur + 16]
                .copy_from_slice(&(layout.col_offs[c] as u64).to_le_bytes());
            dst[desc_cur + 16..desc_cur + 24]
                .copy_from_slice(&(layout.col_lens[c] as u64).to_le_bytes());
            let name_end = desc_cur + COMPOSITE_COL_DESC_FIXED_SIZE + nb.len();
            dst[desc_cur + COMPOSITE_COL_DESC_FIXED_SIZE..name_end].copy_from_slice(nb);
            desc_cur = align8_checked(name_end).expect("composite desc align");
        }

        for c in 0..k {
            let col_dst = &mut dst[layout.col_offs[c]..layout.col_offs[c] + layout.col_lens[c]];
            match self.field_types[c] {
                FieldType::Int => {
                    let (chunks, _) = col_dst.as_chunks_mut::<8>();
                    for (r, slot) in chunks.iter_mut().enumerate() {
                        if let CompositeVal::Int(v) = self.values[r * k + c] {
                            *slot = v.to_le_bytes();
                        }
                    }
                }
                FieldType::Float => {
                    let tags_padded = align8_checked(n).expect("float tags align");
                    let (tags_dst, payloads_dst) = col_dst.split_at_mut(tags_padded);
                    let (pchunks, _) = payloads_dst.as_chunks_mut::<8>();
                    for (r, (t, p)) in tags_dst[..n].iter_mut().zip(pchunks).enumerate() {
                        match self.values[r * k + c] {
                            CompositeVal::Int(i) => {
                                *t = 0;
                                *p = i.to_le_bytes();
                            }
                            CompositeVal::Float(f) => {
                                *t = 1;
                                *p = encode_f64(f).to_le_bytes();
                            }
                            _ => {}
                        }
                    }
                }
                FieldType::Bool => {
                    for (r, slot) in col_dst[..n].iter_mut().enumerate() {
                        if let CompositeVal::Bool(b) = self.values[r * k + c] {
                            *slot = u8::from(b);
                        }
                    }
                }
                FieldType::String => {
                    let p8_len = n * 8;
                    let offs_len = (n + 1) * 4;
                    let blob_off = align8_checked(p8_len + offs_len).expect("str blob off");
                    let (p8_dst, rest) = col_dst.split_at_mut(p8_len);
                    let (offs_padded, blob_padded) = rest.split_at_mut(blob_off - p8_len);
                    let (p8_chunks, _) = p8_dst.as_chunks_mut::<8>();
                    let (off_chunks, _) = offs_padded[..offs_len].as_chunks_mut::<4>();
                    let blob_dst = &mut blob_padded[..layout.str_blob_lens[c]];

                    off_chunks[0] = 0u32.to_le_bytes();
                    let mut bcur = 0usize;
                    for r in 0..n {
                        if let CompositeVal::Str(s) = self.values[r * k + c] {
                            let sb = s.as_bytes();
                            p8_chunks[r] = prefix8(sb).to_le_bytes();
                            let next = bcur + sb.len();
                            blob_dst[bcur..next].copy_from_slice(sb);
                            bcur = next;
                            off_chunks[r + 1] = (bcur as u32).to_le_bytes();
                        }
                    }
                }
            }
        }

        let doc_dst = &mut dst[layout.doc_ids_off..layout.doc_ids_off + n * 4];
        let (dchunks, _) = doc_dst.as_chunks_mut::<4>();
        for (slot, &id) in dchunks.iter_mut().zip(self.doc_ids) {
            *slot = id.to_le_bytes();
        }
        Ok(())
    }
}
