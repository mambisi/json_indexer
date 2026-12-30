//! Parallel work-stealing column task splitter for pre-sorted (`trusted`)
//! `JIDX0005` SSTable columns.

use crate::error::Result;
use crate::num::{NumberKey, encode_f64};

use super::columns::{write_field_column_core_trusted, write_field_column_trusted_serial, write_rank_array_from_doc_ids};
use super::encoding::align8_checked;
use super::layout::write_presence_tail;
use super::{
    ColumnData, ENCODING_INT32, ENCODING_MIXED_NUMBER, ENCODING_STRING_INLINE_SHORT,
    ENCODING_STRING_RAW_REF, FieldColumn, KEY_ENC_MASK, PARALLEL_COLUMN_CHUNK_THRESHOLD,
    RANK_FLAGS_MASK,
};

/// Enqueues one or more parallel work-stealing tasks to write a pre-sorted
/// (`trusted`) field column directly into `table_dst`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn enqueue_trusted_field_tasks<'a>(
    col: &'a FieldColumn<'a>,
    encoding: u8,
    core_len: usize,
    blob_len: usize,
    doc_count: usize,
    table_dst: &'a mut [u8],
    avail: usize,
    tasks: &mut Vec<Box<dyn FnOnce() -> Result<()> + Send + 'a>>,
) {
    let n = col.entry_len();
    if n < PARALLEL_COLUMN_CHUNK_THRESHOLD {
        tasks.push(Box::new(move || {
            write_field_column_trusted_serial(col, encoding, core_len, blob_len, doc_count, table_dst)
        }));
        return;
    }

    let (core_dst, presence_tail) = table_dst.split_at_mut(core_len);
    if !presence_tail.is_empty() {
        tasks.push(Box::new(move || {
            write_presence_tail(col, encoding, doc_count, presence_tail);
            Ok(())
        }));
    }

    let chunks = (n / PARALLEL_COLUMN_CHUNK_THRESHOLD).clamp(2, avail * 2);
    let chunk_elems = n.div_ceil(chunks);
    let key_enc = encoding & KEY_ENC_MASK;
    let rank_flag = encoding & RANK_FLAGS_MASK;

    match col.data {
        ColumnData::Int(entries) if key_enc == ENCODING_INT32 => {
            let doc_ids_off = align8_checked(n * 4).expect("int32 alignment");
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("int32 rank offset");
            let (keys_padded, rest) = core_dst.split_at_mut(doc_ids_off);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let mut rem_e = entries;
            let mut rem_k = &mut keys_padded[..n * 4];
            let mut rem_d = &mut doc_padded[..n * 4];
            while !rem_e.is_empty() {
                let take = rem_e.len().min(chunk_elems);
                let (ep, en) = rem_e.split_at(take);
                let (kp, kn) = rem_k.split_at_mut(take * 4);
                let (dp, dn) = rem_d.split_at_mut(take * 4);
                rem_e = en;
                rem_k = kn;
                rem_d = dn;
                tasks.push(Box::new(move || {
                    let (kc, _) = kp.as_chunks_mut::<4>();
                    let (dc, _) = dp.as_chunks_mut::<4>();
                    for ((ks, ds), &(k, id)) in kc.iter_mut().zip(dc).zip(ep) {
                        *ks = (k as i32).to_le_bytes();
                        *ds = id.to_le_bytes();
                    }
                    Ok(())
                }));
            }
            if rank_flag != 0 {
                tasks.push(Box::new(move || {
                    write_rank_array_from_doc_ids(
                        entries.iter().map(|&(_, id)| id),
                        rank_flag,
                        doc_count,
                        rank_tail,
                    );
                    Ok(())
                }));
            }
        }
        ColumnData::Int(entries) => {
            let rank_off = align8_checked(n * 12).expect("int64 rank offset");
            let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
            let mut rem_e = entries;
            let mut rem_k = keys_dst;
            let mut rem_d = &mut doc_padded[..n * 4];
            while !rem_e.is_empty() {
                let take = rem_e.len().min(chunk_elems);
                let (ep, en) = rem_e.split_at(take);
                let (kp, kn) = rem_k.split_at_mut(take * 8);
                let (dp, dn) = rem_d.split_at_mut(take * 4);
                rem_e = en;
                rem_k = kn;
                rem_d = dn;
                tasks.push(Box::new(move || {
                    let (kc, _) = kp.as_chunks_mut::<8>();
                    let (dc, _) = dp.as_chunks_mut::<4>();
                    for ((ks, ds), &(k, id)) in kc.iter_mut().zip(dc).zip(ep) {
                        *ks = k.to_le_bytes();
                        *ds = id.to_le_bytes();
                    }
                    Ok(())
                }));
            }
            if rank_flag != 0 {
                tasks.push(Box::new(move || {
                    write_rank_array_from_doc_ids(
                        entries.iter().map(|&(_, id)| id),
                        rank_flag,
                        doc_count,
                        rank_tail,
                    );
                    Ok(())
                }));
            }
        }
        ColumnData::EncodedFloat(entries) => {
            let rank_off = align8_checked(n * 12).expect("float rank offset");
            let (keys_dst, rest) = core_dst.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - n * 8);
            let mut rem_e = entries;
            let mut rem_k = keys_dst;
            let mut rem_d = &mut doc_padded[..n * 4];
            while !rem_e.is_empty() {
                let take = rem_e.len().min(chunk_elems);
                let (ep, en) = rem_e.split_at(take);
                let (kp, kn) = rem_k.split_at_mut(take * 8);
                let (dp, dn) = rem_d.split_at_mut(take * 4);
                rem_e = en;
                rem_k = kn;
                rem_d = dn;
                tasks.push(Box::new(move || {
                    let (kc, _) = kp.as_chunks_mut::<8>();
                    let (dc, _) = dp.as_chunks_mut::<4>();
                    for ((ks, ds), &(enc, id)) in kc.iter_mut().zip(dc).zip(ep) {
                        *ks = enc.to_le_bytes();
                        *ds = id.to_le_bytes();
                    }
                    Ok(())
                }));
            }
            if rank_flag != 0 {
                tasks.push(Box::new(move || {
                    write_rank_array_from_doc_ids(
                        entries.iter().map(|&(_, id)| id),
                        rank_flag,
                        doc_count,
                        rank_tail,
                    );
                    Ok(())
                }));
            }
        }
        ColumnData::MixedNumber(entries) if key_enc == ENCODING_MIXED_NUMBER => {
            let payloads_off = align8_checked(n).expect("mixed tags align");
            let doc_ids_off = payloads_off + n * 8;
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("mixed rank off");
            let (tags_padded, rest) = core_dst.split_at_mut(payloads_off);
            let (payloads_dst, rest) = rest.split_at_mut(n * 8);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let mut rem_e = entries;
            let mut rem_t = &mut tags_padded[..n];
            let mut rem_p = payloads_dst;
            let mut rem_d = &mut doc_padded[..n * 4];
            while !rem_e.is_empty() {
                let take = rem_e.len().min(chunk_elems);
                let (ep, en) = rem_e.split_at(take);
                let (tp, tn) = rem_t.split_at_mut(take);
                let (pp, pn) = rem_p.split_at_mut(take * 8);
                let (dp, dn) = rem_d.split_at_mut(take * 4);
                rem_e = en;
                rem_t = tn;
                rem_p = pn;
                rem_d = dn;
                tasks.push(Box::new(move || {
                    let (pc, _) = pp.as_chunks_mut::<8>();
                    let (dc, _) = dp.as_chunks_mut::<4>();
                    for (((ts, ps), ds), &(num, id)) in
                        tp.iter_mut().zip(pc).zip(dc).zip(ep)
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
                    Ok(())
                }));
            }
            if rank_flag != 0 {
                tasks.push(Box::new(move || {
                    write_rank_array_from_doc_ids(
                        entries.iter().map(|&(_, id)| id),
                        rank_flag,
                        doc_count,
                        rank_tail,
                    );
                    Ok(())
                }));
            }
        }
        ColumnData::CompactString {
            entries,
            escaped_arena,
            ..
        } if key_enc == ENCODING_STRING_RAW_REF => {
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

            esc_tail[0..8].copy_from_slice(&(escaped_arena.len() as u64).to_le_bytes());
            esc_tail[8..8 + escaped_arena.len()].copy_from_slice(escaped_arena);

            let mut rem_e = entries;
            let mut rem_p = p8_dst;
            let mut rem_o = &mut off_padded[..off_len];
            let mut rem_l = &mut lf_padded[..off_len];
            let mut rem_d = &mut doc_padded[..off_len];
            while !rem_e.is_empty() {
                let take = rem_e.len().min(chunk_elems);
                let (ep, en) = rem_e.split_at(take);
                let (pp, pn) = rem_p.split_at_mut(take * 8);
                let (op, on) = rem_o.split_at_mut(take * 4);
                let (lp, ln) = rem_l.split_at_mut(take * 4);
                let (dp, dn) = rem_d.split_at_mut(take * 4);
                rem_e = en;
                rem_p = pn;
                rem_o = on;
                rem_l = ln;
                rem_d = dn;
                tasks.push(Box::new(move || {
                    let (pc, _) = pp.as_chunks_mut::<8>();
                    let (oc, _) = op.as_chunks_mut::<4>();
                    let (lc, _) = lp.as_chunks_mut::<4>();
                    let (dc, _) = dp.as_chunks_mut::<4>();
                    for ((((ps, os), ls), ds), &e) in
                        pc.iter_mut().zip(oc).zip(lc).zip(dc).zip(ep)
                    {
                        *ps = e.prefix.to_le_bytes();
                        *os = e.offset.to_le_bytes();
                        *ls = e.len_and_flag.to_le_bytes();
                        *ds = e.doc_id.to_le_bytes();
                    }
                    Ok(())
                }));
            }
            if rank_flag != 0 {
                tasks.push(Box::new(move || {
                    write_rank_array_from_doc_ids(
                        entries.iter().map(|e| e.doc_id),
                        rank_flag,
                        doc_count,
                        rank_tail,
                    );
                    Ok(())
                }));
            }
        }
        ColumnData::CompactString { entries, .. } if key_enc == ENCODING_STRING_INLINE_SHORT => {
            let inline8_len = n * 8;
            let doc_ids_off = align8_checked(inline8_len + n).expect("inline short doc off");
            let rank_off = align8_checked(doc_ids_off + n * 4).expect("inline short rank off");
            let (inline_dst, rest) = core_dst.split_at_mut(inline8_len);
            let (lens_padded, rest) = rest.split_at_mut(doc_ids_off - inline8_len);
            let (doc_padded, rank_tail) = rest.split_at_mut(rank_off - doc_ids_off);
            let mut rem_e = entries;
            let mut rem_i = inline_dst;
            let mut rem_l = &mut lens_padded[..n];
            let mut rem_d = &mut doc_padded[..n * 4];
            while !rem_e.is_empty() {
                let take = rem_e.len().min(chunk_elems);
                let (ep, en) = rem_e.split_at(take);
                let (ip, in_) = rem_i.split_at_mut(take * 8);
                let (lp, ln) = rem_l.split_at_mut(take);
                let (dp, dn) = rem_d.split_at_mut(take * 4);
                rem_e = en;
                rem_i = in_;
                rem_l = ln;
                rem_d = dn;
                tasks.push(Box::new(move || {
                    let (ic, _) = ip.as_chunks_mut::<8>();
                    let (dc, _) = dp.as_chunks_mut::<4>();
                    for ((is, ls), (ds, &e)) in
                        ic.iter_mut().zip(lp.iter_mut()).zip(dc.iter_mut().zip(ep))
                    {
                        *is = e.prefix.to_be_bytes();
                        *ls = e.len() as u8;
                        *ds = e.doc_id.to_le_bytes();
                    }
                    Ok(())
                }));
            }
            if rank_flag != 0 {
                tasks.push(Box::new(move || {
                    write_rank_array_from_doc_ids(
                        entries.iter().map(|e| e.doc_id),
                        rank_flag,
                        doc_count,
                        rank_tail,
                    );
                    Ok(())
                }));
            }
        }
        _ => {
            tasks.push(Box::new(move || {
                write_field_column_core_trusted(col, encoding, blob_len, doc_count, core_dst)
            }));
        }
    }
}
