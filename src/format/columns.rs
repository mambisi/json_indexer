//! Single-pass trusted and validating column writers for `JIDX0005`.

use std::cmp::Ordering;

use crate::error::{Error, Result};
use crate::num::{NumberKey, encode_f64};

use super::encoding::{align8_checked, prefix8};
use super::layout::write_presence_tail;
use super::{
    ColumnData, CompactStrRef, ENCODING_INT32, ENCODING_MIXED_NUMBER, ENCODING_STRING_INLINE_SHORT,
    ENCODING_STRING_RAW_REF, FieldColumn, KEY_ENC_MASK, RANK_FLAG_U16, RANK_FLAG_U32,
    RANK_FLAGS_MASK,
};

/// Populates the dense inverse rank array `pos_by_doc` for any scalar column table.
pub(crate) fn write_rank_array_from_doc_ids(
    doc_ids: impl Iterator<Item = u32>,
    rank_flag: u8,
    doc_count: usize,
    rank_tail: &mut [u8],
) {
    match rank_flag {
        RANK_FLAG_U16 => {
            let rank_dst = &mut rank_tail[..doc_count * 2];
            rank_dst.fill(0xFF);
            let (slots, _) = rank_dst.as_chunks_mut::<2>();
            for (rank, doc_id) in doc_ids.enumerate() {
                if let Some(slot) = slots.get_mut(doc_id as usize) {
                    *slot = (rank as u16).to_le_bytes();
                }
            }
        }
        RANK_FLAG_U32 => {
            let rank_dst = &mut rank_tail[..doc_count * 4];
            rank_dst.fill(0xFF);
            let (slots, _) = rank_dst.as_chunks_mut::<4>();
            for (rank, doc_id) in doc_ids.enumerate() {
                if let Some(slot) = slots.get_mut(doc_id as usize) {
                    *slot = (rank as u32).to_le_bytes();
                }
            }
        }
        _ => {}
    }
}

/// Fast single-threaded writer for a pre-sorted (`trusted`) column including presence tail.
pub(crate) fn write_field_column_trusted_serial(
    col: &FieldColumn<'_>,
    encoding: u8,
    core_len: usize,
    blob_len: usize,
    doc_count: usize,
    table_dst: &mut [u8],
) -> Result<()> {
    let (core_dst, presence_tail) = table_dst.split_at_mut(core_len);
    write_field_column_core_trusted(col, encoding, blob_len, doc_count, core_dst)?;
    if !presence_tail.is_empty() {
        write_presence_tail(col, encoding, doc_count, presence_tail);
    }
    Ok(())
}

pub(crate) fn write_field_column_core_trusted(
    col: &FieldColumn<'_>,
    encoding: u8,
    blob_len: usize,
    doc_count: usize,
    core_dst: &mut [u8],
) -> Result<()> {
    let key_enc = encoding & KEY_ENC_MASK;
    let rank_flag = encoding & RANK_FLAGS_MASK;
    match col.data {
        ColumnData::Int(entries) if key_enc == ENCODING_INT32 => {
            let n = entries.len();
            let doc_ids_off = align8_checked(n * 4).expect("int32 alignment");
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("int32 rank offset");
            let (keys_padded, rest) = core_dst.split_at_mut(doc_ids_off);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let (kc, _) = keys_padded[..n * 4].as_chunks_mut::<4>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            for ((ks, ds), &(k, id)) in kc.iter_mut().zip(dc).zip(entries) {
                *ks = (k as i32).to_le_bytes();
                *ds = id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::Int(entries) => {
            let n = entries.len();
            let rank_off = align8_checked(n * 12).expect("int64 rank offset");
            let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
            let (kc, _) = keys_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            for ((ks, ds), &(k, id)) in kc.iter_mut().zip(dc).zip(entries) {
                *ks = k.to_le_bytes();
                *ds = id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::EncodedFloat(entries) => {
            let n = entries.len();
            let rank_off = align8_checked(n * 12).expect("float rank offset");
            let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
            let (kc, _) = keys_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            for ((ks, ds), &(enc, id)) in kc.iter_mut().zip(dc).zip(entries) {
                *ks = enc.to_le_bytes();
                *ds = id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::MixedNumber(entries) if key_enc == ENCODING_MIXED_NUMBER => {
            let n = entries.len();
            let payloads_off = align8_checked(n).expect("mixed tags align");
            let doc_ids_off = payloads_off + n * 8;
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("mixed rank offset");
            let (tags_padded, rest) = core_dst.split_at_mut(payloads_off);
            let (payloads_dst, rest) = rest.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let (pc, _) = payloads_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            for (((ts, ps), ds), &(num, id)) in
                tags_padded[..n].iter_mut().zip(pc).zip(dc).zip(entries)
            {
                match num {
                    NumberKey::Int(i) => {
                        *ts = 0;
                        *ps = i.to_le_bytes();
                    }
                    NumberKey::Float(f) => {
                        *ts = 1;
                        *ps = encode_f64(f).to_le_bytes();
                    }
                }
                *ds = id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::CompactString {
            entries,
            escaped_arena,
            ..
        } if key_enc == ENCODING_STRING_RAW_REF => {
            let n = entries.len();
            let prefix8_len = n * 8;
            let off_len = n * 4;
            let len_array_off = align8_checked(prefix8_len + off_len).expect("raw_ref len off");
            let doc_ids_off = align8_checked(len_array_off + off_len).expect("raw_ref doc off");
            let esc_hdr_off = align8_checked(doc_ids_off + off_len).expect("raw_ref esc hdr off");
            let rank_off =
                align8_checked(esc_hdr_off + 8 + escaped_arena.len()).expect("raw_ref rank off");

            let (p8_dst, rest) = core_dst.split_at_mut(prefix8_len);
            let (off_padded, rest) = rest.split_at_mut(len_array_off - prefix8_len);
            let (lf_padded, rest) = rest.split_at_mut(doc_ids_off - len_array_off);
            let (doc_padded, rest) = rest.split_at_mut(esc_hdr_off - doc_ids_off);
            let (esc_tail, rank_tail) = rest.split_at_mut(rank_off - esc_hdr_off);

            let (pc, _) = p8_dst.as_chunks_mut::<8>();
            let (oc, _) = off_padded[..off_len].as_chunks_mut::<4>();
            let (lc, _) = lf_padded[..off_len].as_chunks_mut::<4>();
            let (dc, _) = doc_padded[..off_len].as_chunks_mut::<4>();
            for ((((ps, os), ls), ds), &e) in pc.iter_mut().zip(oc).zip(lc).zip(dc).zip(entries) {
                *ps = e.prefix.to_le_bytes();
                *os = e.offset.to_le_bytes();
                *ls = e.len_and_flag.to_le_bytes();
                *ds = e.doc_id.to_le_bytes();
            }
            esc_tail[0..8].copy_from_slice(&(escaped_arena.len() as u64).to_le_bytes());
            esc_tail[8..8 + escaped_arena.len()].copy_from_slice(escaped_arena);
            write_rank_array_from_doc_ids(
                entries.iter().map(|e| e.doc_id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::CompactString { entries, .. } if key_enc == ENCODING_STRING_INLINE_SHORT => {
            let n = entries.len();
            let inline8_len = n * 8;
            let doc_ids_off = align8_checked(inline8_len + n).expect("inline short doc off");
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("inline short rank off");
            let (inline_dst, rest) = core_dst.split_at_mut(inline8_len);
            let (lens_padded, rest) = rest.split_at_mut(doc_ids_off - inline8_len);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let (ic, _) = inline_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            for ((is, ls), (ds, &e)) in ic
                .iter_mut()
                .zip(&mut lens_padded[..n])
                .zip(dc.iter_mut().zip(entries))
            {
                *is = e.prefix.to_be_bytes();
                *ls = e.len() as u8;
                *ds = e.doc_id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|e| e.doc_id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        _ => write_field_column_core_validated(col, encoding, blob_len, doc_count, core_dst),
    }
}

/// Validating single-pass column writer including optional trailing presence bitmaps.
pub(crate) fn write_field_column_into_slice(
    col: &FieldColumn<'_>,
    encoding: u8,
    core_len: usize,
    blob_len: usize,
    doc_count: usize,
    table_dst: &mut [u8],
) -> Result<()> {
    let (core_dst, presence_tail) = table_dst.split_at_mut(core_len);
    write_field_column_core_validated(col, encoding, blob_len, doc_count, core_dst)?;
    if !presence_tail.is_empty() {
        write_presence_tail(col, encoding, doc_count, presence_tail);
    }
    Ok(())
}

fn write_field_column_core_validated(
    col: &FieldColumn<'_>,
    encoding: u8,
    blob_len: usize,
    doc_count: usize,
    core_dst: &mut [u8],
) -> Result<()> {
    let name = col.name;
    let key_enc = encoding & KEY_ENC_MASK;
    let rank_flag = encoding & RANK_FLAGS_MASK;

    match col.data {
        ColumnData::Int(entries) => {
            let n = entries.len();
            let mut prev: Option<(i64, u32)> = None;
            if key_enc == ENCODING_INT32 {
                let doc_ids_off = align8_checked(n * 4).expect("int32 align");
                let rank_off = align8_checked(doc_ids_off + n * 4).expect("int32 rank off");
                let (keys_padded, rest) = core_dst.split_at_mut(doc_ids_off);
                let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
                let (kc, _) = keys_padded[..n * 4].as_chunks_mut::<4>();
                let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
                for ((ks, ds), &(k, doc_id)) in kc.iter_mut().zip(dc).zip(entries) {
                    if let Some(p) = prev
                        && p > (k, doc_id)
                    {
                        return Err(Error::InvalidFormat(format!(
                            "int field '{name}' entries are not sorted"
                        )));
                    }
                    let k32 = i32::try_from(k).map_err(|_| {
                        Error::InvalidFormat(format!(
                            "int field '{name}' entries are not sorted (out-of-range i32 {k})"
                        ))
                    })?;
                    prev = Some((k, doc_id));
                    *ks = k32.to_le_bytes();
                    *ds = doc_id.to_le_bytes();
                }
                write_rank_array_from_doc_ids(
                    entries.iter().map(|&(_, id)| id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
            } else {
                let rank_off = align8_checked(n * 12).expect("int64 rank off");
                let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
                let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
                let (kc, _) = keys_dst.as_chunks_mut::<8>();
                let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
                for ((ks, ds), &(k, doc_id)) in kc.iter_mut().zip(dc).zip(entries) {
                    if let Some(p) = prev
                        && p > (k, doc_id)
                    {
                        return Err(Error::InvalidFormat(format!(
                            "int field '{name}' entries are not sorted"
                        )));
                    }
                    prev = Some((k, doc_id));
                    *ks = k.to_le_bytes();
                    *ds = doc_id.to_le_bytes();
                }
                write_rank_array_from_doc_ids(
                    entries.iter().map(|&(_, id)| id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
            }
            Ok(())
        }
        ColumnData::Float(entries) => {
            let n = entries.len();
            let rank_off = align8_checked(n * 12).expect("float rank off");
            let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
            let (kc, _) = keys_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            let mut prev: Option<(u64, u32)> = None;
            for ((ks, ds), &(k, doc_id)) in kc.iter_mut().zip(dc).zip(entries) {
                let enc = encode_f64(k);
                if let Some(p) = prev
                    && p > (enc, doc_id)
                {
                    return Err(Error::InvalidFormat(format!(
                        "float field '{name}' entries are not sorted"
                    )));
                }
                prev = Some((enc, doc_id));
                *ks = enc.to_le_bytes();
                *ds = doc_id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::EncodedFloat(entries) => {
            let n = entries.len();
            let rank_off = align8_checked(n * 12).expect("float rank off");
            let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
            let (kc, _) = keys_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            let mut prev: Option<(u64, u32)> = None;
            for ((ks, ds), &(enc, doc_id)) in kc.iter_mut().zip(dc).zip(entries) {
                if let Some(p) = prev
                    && p > (enc, doc_id)
                {
                    return Err(Error::InvalidFormat(format!(
                        "float field '{name}' entries are not sorted"
                    )));
                }
                prev = Some((enc, doc_id));
                *ks = enc.to_le_bytes();
                *ds = doc_id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::MixedNumber(entries) => {
            let n = entries.len();
            let payloads_off = align8_checked(n).expect("mixed tags align");
            let doc_ids_off = payloads_off + n * 8;
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("mixed rank off");
            let (tags_padded, rest) = core_dst.split_at_mut(payloads_off);
            let (payloads_dst, rest) = rest.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let (pc, _) = payloads_dst.as_chunks_mut::<8>();
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            let mut prev: Option<(NumberKey, u32)> = None;
            for (((ts, ps), ds), &(num, doc_id)) in
                tags_padded[..n].iter_mut().zip(pc).zip(dc).zip(entries)
            {
                if let Some((pk, pid)) = prev
                    && pk.cmp_total(&num).then_with(|| pid.cmp(&doc_id)) == Ordering::Greater
                {
                    return Err(Error::InvalidFormat(format!(
                        "mixed number field '{name}' entries are not sorted"
                    )));
                }
                prev = Some((num, doc_id));
                match num {
                    NumberKey::Int(i) => {
                        *ts = 0;
                        *ps = i.to_le_bytes();
                    }
                    NumberKey::Float(f) => {
                        *ts = 1;
                        *ps = encode_f64(f).to_le_bytes();
                    }
                }
                *ds = doc_id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::Bool(entries) => {
            let n = entries.len();
            let doc_ids_off = align8_checked(n).expect("bool align");
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("bool rank off");
            let (keys_padded, rest) = core_dst.split_at_mut(doc_ids_off);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let (dc, _) = doc_padded[..n * 4].as_chunks_mut::<4>();
            let mut prev: Option<(bool, u32)> = None;
            for ((ks, ds), &(k, doc_id)) in keys_padded[..n].iter_mut().zip(dc).zip(entries) {
                if let Some(p) = prev
                    && p > (k, doc_id)
                {
                    return Err(Error::InvalidFormat(format!(
                        "bool field '{name}' entries are not sorted"
                    )));
                }
                prev = Some((k, doc_id));
                *ks = u8::from(k);
                *ds = doc_id.to_le_bytes();
            }
            write_rank_array_from_doc_ids(
                entries.iter().map(|&(_, id)| id),
                rank_flag,
                doc_count,
                rank_tail,
            );
            Ok(())
        }
        ColumnData::String(entries) => {
            let n = entries.len();
            if key_enc == ENCODING_STRING_INLINE_SHORT {
                let rank_off =
                    align8_checked(align8_checked(n * 8 + n).expect("inline") + n * 4)
                        .expect("inline rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_inline_short_iter(name, n, entries.iter().copied(), payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|&(_, id)| id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            } else {
                let doc_ids_off = align8_checked(n * 8 + (n + 1) * 4).expect("str offs");
                let blob_off = align8_checked(doc_ids_off + n * 4).expect("str blob");
                let rank_off = align8_checked(blob_off + blob_len).expect("str rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_string_blob_iter(name, n, blob_len, entries.iter().copied(), payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|&(_, id)| id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            }
        }
        ColumnData::PrefixedString(entries) => {
            let n = entries.len();
            let iter = entries.iter().map(|(_, s, id)| (s.as_ref(), *id));
            if key_enc == ENCODING_STRING_INLINE_SHORT {
                let rank_off =
                    align8_checked(align8_checked(n * 8 + n).expect("inline") + n * 4)
                        .expect("inline rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_inline_short_iter(name, n, iter, payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|&(_, _, id)| id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            } else {
                let doc_ids_off = align8_checked(n * 8 + (n + 1) * 4).expect("str offs");
                let blob_off = align8_checked(doc_ids_off + n * 4).expect("str blob");
                let rank_off = align8_checked(blob_off + blob_len).expect("str rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_string_blob_iter(name, n, blob_len, iter, payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|&(_, _, id)| id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            }
        }
        ColumnData::CompactString {
            raw_source,
            escaped_arena,
            entries,
        } => {
            let n = entries.len();
            if key_enc == ENCODING_STRING_INLINE_SHORT {
                let rank_off =
                    align8_checked(align8_checked(n * 8 + n).expect("inline") + n * 4)
                        .expect("inline rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_compact_inline_short(name, raw_source, escaped_arena, entries, payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|e| e.doc_id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            } else if key_enc == ENCODING_STRING_RAW_REF {
                let prefix8_len = n * 8;
                let off_len = n * 4;
                let len_array_off = align8_checked(prefix8_len + off_len).expect("raw len");
                let doc_ids_off = align8_checked(len_array_off + off_len).expect("raw doc");
                let esc_hdr_off = align8_checked(doc_ids_off + off_len).expect("raw esc");
                let rank_off = align8_checked(esc_hdr_off + 8 + escaped_arena.len()).expect("raw rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_compact_raw_ref(name, raw_source, escaped_arena, entries, payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|e| e.doc_id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            } else {
                let doc_ids_off = align8_checked(n * 8 + (n + 1) * 4).expect("str offs");
                let blob_off = align8_checked(doc_ids_off + n * 4).expect("str blob");
                let rank_off = align8_checked(blob_off + blob_len).expect("str rank");
                let (payload_dst, rank_tail) = core_dst.split_at_mut(rank_off);
                write_compact_blob(name, raw_source, escaped_arena, entries, blob_len, payload_dst)?;
                write_rank_array_from_doc_ids(
                    entries.iter().map(|e| e.doc_id),
                    rank_flag,
                    doc_count,
                    rank_tail,
                );
                Ok(())
            }
        }
    }
}

fn write_compact_raw_ref(
    name: &str,
    raw_source: &[u8],
    escaped_arena: &[u8],
    entries: &[CompactStrRef],
    core_dst: &mut [u8],
) -> Result<()> {
    let n = entries.len();
    let prefix8_len = n * 8;
    let off_len = n * 4;
    let len_array_off = align8_checked(prefix8_len + off_len).expect("raw_ref len off");
    let doc_ids_off = align8_checked(len_array_off + off_len).expect("raw_ref doc off");
    let esc_hdr_off = align8_checked(doc_ids_off + off_len).expect("raw_ref esc hdr off");

    let (p8_dst, rest) = core_dst.split_at_mut(prefix8_len);
    let (off_padded, rest) = rest.split_at_mut(len_array_off - prefix8_len);
    let (lf_padded, rest) = rest.split_at_mut(doc_ids_off - len_array_off);
    let (doc_padded, esc_tail) = rest.split_at_mut(esc_hdr_off - doc_ids_off);

    let (p8_chunks, _) = p8_dst.as_chunks_mut::<8>();
    let (off_chunks, _) = off_padded[..off_len].as_chunks_mut::<4>();
    let (lf_chunks, _) = lf_padded[..off_len].as_chunks_mut::<4>();
    let (doc_chunks, _) = doc_padded[..off_len].as_chunks_mut::<4>();

    let mut prev: Option<(u64, &[u8], u32)> = None;
    for (i, &e) in entries.iter().enumerate() {
        let sb = e
            .as_bytes(raw_source, escaped_arena)
            .ok_or_else(|| Error::InvalidFormat(format!("compact string '{name}' OOB")))?;
        let p8 = prefix8(sb);
        if let Some((pp8, ps, pid)) = prev
            && (pp8.cmp(&p8).then_with(|| (ps, pid).cmp(&(sb, e.doc_id)))) == Ordering::Greater
        {
            return Err(Error::InvalidFormat(format!(
                "string field '{name}' entries are not sorted"
            )));
        }
        prev = Some((p8, sb, e.doc_id));
        p8_chunks[i] = p8.to_le_bytes();
        off_chunks[i] = e.offset.to_le_bytes();
        lf_chunks[i] = e.len_and_flag.to_le_bytes();
        doc_chunks[i] = e.doc_id.to_le_bytes();
    }
    esc_tail[0..8].copy_from_slice(&(escaped_arena.len() as u64).to_le_bytes());
    esc_tail[8..8 + escaped_arena.len()].copy_from_slice(escaped_arena);
    Ok(())
}

fn write_compact_inline_short(
    name: &str,
    raw_source: &[u8],
    escaped_arena: &[u8],
    entries: &[CompactStrRef],
    core_dst: &mut [u8],
) -> Result<()> {
    let n = entries.len();
    let inline8_len = n * 8;
    let doc_ids_off = align8_checked(inline8_len + n).expect("inline doc off");
    let (inline_dst, rest) = core_dst.split_at_mut(inline8_len);
    let (lens_padded, rest) = rest.split_at_mut(doc_ids_off - inline8_len);
    let (inline_chunks, _) = inline_dst.as_chunks_mut::<8>();
    let (doc_chunks, _) = rest[..n * 4].as_chunks_mut::<4>();

    let mut prev: Option<(u64, &[u8], u32)> = None;
    for (i, &e) in entries.iter().enumerate() {
        let sb = e
            .as_bytes(raw_source, escaped_arena)
            .ok_or_else(|| Error::InvalidFormat(format!("compact string '{name}' OOB")))?;
        let p8 = prefix8(sb);
        if let Some((pp8, ps, pid)) = prev
            && (pp8.cmp(&p8).then_with(|| (ps, pid).cmp(&(sb, e.doc_id)))) == Ordering::Greater
        {
            return Err(Error::InvalidFormat(format!(
                "string field '{name}' entries are not sorted"
            )));
        }
        prev = Some((p8, sb, e.doc_id));
        let mut slot = [0u8; 8];
        slot[..sb.len()].copy_from_slice(sb);
        inline_chunks[i] = slot;
        lens_padded[i] = sb.len() as u8;
        doc_chunks[i] = e.doc_id.to_le_bytes();
    }
    Ok(())
}

fn write_compact_blob(
    name: &str,
    raw_source: &[u8],
    escaped_arena: &[u8],
    entries: &[CompactStrRef],
    blob_len: usize,
    core_dst: &mut [u8],
) -> Result<()> {
    let n = entries.len();
    let prefix8_len = n * 8;
    let str_offsets_len = (n + 1) * 4;
    let doc_ids_off = align8_checked(prefix8_len + str_offsets_len).expect("str offsets");
    let blob_off = align8_checked(doc_ids_off + n * 4).expect("str blob");

    let (p8_dst, rest) = core_dst.split_at_mut(prefix8_len);
    let (off_padded, rest) = rest.split_at_mut(doc_ids_off - prefix8_len);
    let (doc_padded, rest) = rest.split_at_mut(blob_off - doc_ids_off);
    let blob_dst = &mut rest[..blob_len];

    let (p8_chunks, _) = p8_dst.as_chunks_mut::<8>();
    let (off_chunks, _) = off_padded[..str_offsets_len].as_chunks_mut::<4>();
    let (doc_chunks, _) = doc_padded[..n * 4].as_chunks_mut::<4>();

    off_chunks[0] = 0u32.to_le_bytes();
    let mut cursor = 0usize;
    let mut prev: Option<(u64, &[u8], u32)> = None;
    for (i, &e) in entries.iter().enumerate() {
        let sb = e
            .as_bytes(raw_source, escaped_arena)
            .ok_or_else(|| Error::InvalidFormat(format!("compact string '{name}' OOB")))?;
        let p8 = prefix8(sb);
        if let Some((pp8, ps, pid)) = prev
            && (pp8.cmp(&p8).then_with(|| (ps, pid).cmp(&(sb, e.doc_id)))) == Ordering::Greater
        {
            return Err(Error::InvalidFormat(format!(
                "string field '{name}' entries are not sorted"
            )));
        }
        prev = Some((p8, sb, e.doc_id));
        p8_chunks[i] = p8.to_le_bytes();
        doc_chunks[i] = e.doc_id.to_le_bytes();
        let next = cursor + sb.len();
        blob_dst[cursor..next].copy_from_slice(sb);
        cursor = next;
        off_chunks[i + 1] = (cursor as u32).to_le_bytes();
    }
    Ok(())
}

fn write_inline_short_iter<'s>(
    name: &str,
    n: usize,
    entries: impl Iterator<Item = (&'s str, u32)>,
    core_dst: &mut [u8],
) -> Result<()> {
    let inline8_len = n * 8;
    let doc_ids_off = align8_checked(inline8_len + n).expect("inline doc off");
    let (inline_dst, rest) = core_dst.split_at_mut(inline8_len);
    let (lens_padded, rest) = rest.split_at_mut(doc_ids_off - inline8_len);
    let (inline_chunks, _) = inline_dst.as_chunks_mut::<8>();
    let (doc_chunks, _) = rest[..n * 4].as_chunks_mut::<4>();

    let mut prev: Option<(u64, &str, u32)> = None;
    for (i, (s, doc_id)) in entries.enumerate() {
        let sb = s.as_bytes();
        let p8 = prefix8(sb);
        if let Some((pp8, ps, pid)) = prev
            && (pp8.cmp(&p8).then_with(|| (ps.as_bytes(), pid).cmp(&(sb, doc_id))))
                == Ordering::Greater
        {
            return Err(Error::InvalidFormat(format!(
                "string field '{name}' entries are not sorted"
            )));
        }
        prev = Some((p8, s, doc_id));
        let mut slot = [0u8; 8];
        slot[..sb.len()].copy_from_slice(sb);
        inline_chunks[i] = slot;
        lens_padded[i] = sb.len() as u8;
        doc_chunks[i] = doc_id.to_le_bytes();
    }
    Ok(())
}

fn write_string_blob_iter<'s>(
    name: &str,
    n: usize,
    blob_len: usize,
    entries: impl Iterator<Item = (&'s str, u32)>,
    core_dst: &mut [u8],
) -> Result<()> {
    let prefix8_len = n * 8;
    let str_offsets_len = (n + 1) * 4;
    let doc_ids_off = align8_checked(prefix8_len + str_offsets_len).expect("str offsets");
    let blob_off = align8_checked(doc_ids_off + n * 4).expect("str blob");

    let (p8_dst, rest) = core_dst.split_at_mut(prefix8_len);
    let (off_padded, rest) = rest.split_at_mut(doc_ids_off - prefix8_len);
    let (doc_padded, rest) = rest.split_at_mut(blob_off - doc_ids_off);
    let blob_dst = &mut rest[..blob_len];

    let (p8_chunks, _) = p8_dst.as_chunks_mut::<8>();
    let (off_chunks, _) = off_padded[..str_offsets_len].as_chunks_mut::<4>();
    let (doc_chunks, _) = doc_padded[..n * 4].as_chunks_mut::<4>();

    off_chunks[0] = 0u32.to_le_bytes();
    let mut cursor = 0usize;
    let mut prev: Option<(u64, &str, u32)> = None;
    for (i, (s, doc_id)) in entries.enumerate() {
        let sb = s.as_bytes();
        let p8 = prefix8(sb);
        if let Some((pp8, ps, pid)) = prev
            && (pp8.cmp(&p8).then_with(|| (ps.as_bytes(), pid).cmp(&(sb, doc_id))))
                == Ordering::Greater
        {
            return Err(Error::InvalidFormat(format!(
                "string field '{name}' entries are not sorted"
            )));
        }
        prev = Some((p8, s, doc_id));
        p8_chunks[i] = p8.to_le_bytes();
        doc_chunks[i] = doc_id.to_le_bytes();
        let next = cursor + sb.len();
        blob_dst[cursor..next].copy_from_slice(sb);
        cursor = next;
        off_chunks[i + 1] = (cursor as u32).to_le_bytes();
    }
    Ok(())
}
