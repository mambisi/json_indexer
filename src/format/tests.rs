//! Comprehensive unit test suite for the `JIDX0005` SSTable binary format.

use std::borrow::Cow;

use crate::error::Error;

use super::encoding::{
    CHECKSUM_BLOCK_SIZE, CS_PRIME5, Checksum64, align8_checked, cs_avalanche, cs_combine_block,
    galloping_partition_point, hash_split_block, partition_point, read_u64_le,
};
use super::*;

fn reseal_checksum(buf: &mut [u8]) {
    let split = buf.len() - 8;
    let cs = checksum64(&buf[..split]);
    buf[split..].copy_from_slice(&cs.to_le_bytes());
}

#[test]
fn roundtrip_all_field_types_and_doc_store() {
    let docs: &[&[u8]] = &[
        br#"{"id":10,"score":-2.5,"title":"Beta","active":true}"#,
        br#"{"id":5,"score":0.0,"title":"Alpha","active":false}"#,
        br#"{"id":10,"score":3.25,"title":"Gamma","active":true}"#,
        br#"{"id":20,"score":-0.0,"title":"Alpha","active":false}"#,
    ];

    let mut writer = SstableWriter::new();
    writer.add_docs(docs.iter().copied()).unwrap();
    writer
        .add_int_field("id", &[(5, 1), (10, 0), (10, 2), (20, 3)])
        .unwrap();
    writer
        .add_float_field("score", &[(-2.5, 0), (0.0, 1), (-0.0, 3), (3.25, 2)])
        .unwrap();
    writer
        .add_string_field("title", &[("Alpha", 1), ("Alpha", 3), ("Beta", 0), ("Gamma", 2)])
        .unwrap();
    writer
        .add_bool_field("active", &[(false, 1), (false, 3), (true, 0), (true, 2)])
        .unwrap();

    let bytes = writer.finish();
    assert_eq!(bytes.len() % 8, 0);

    let view = SstableView::parse(&bytes).unwrap();
    assert_eq!(view.doc_count(), 4);
    assert_eq!(view.field_count(), 4);
    assert_eq!(
        view.field_names().collect::<Vec<_>>(),
        vec!["id", "score", "title", "active"]
    );
    for (i, expected) in docs.iter().enumerate() {
        assert_eq!(view.doc_bytes(i as u32), Some(*expected));
        assert_eq!(
            view.doc_str(i as u32),
            Some(std::str::from_utf8(expected).unwrap())
        );
    }

    // All 4 fields are dense -> 0 bitmap bytes stored (`is_all_present == true`).
    for name in ["id", "score", "title", "active"] {
        let tbl = view.field_table(name).unwrap();
        assert!(tbl.presence().is_all_present());
        assert!(!tbl.has_nulls());
        assert_eq!(tbl.present_doc_count(), 4);
        assert_eq!(tbl.null_doc_count(), 0);
        assert_eq!(tbl.missing_doc_count(), 0);
    }

    let id_tbl = view.field_table("id").unwrap().as_int().unwrap();
    assert_eq!(id_tbl.eq(10).to_vec(), vec![0, 2]);
    assert_eq!(id_tbl.lt(10).to_vec(), vec![1]);
    assert_eq!(id_tbl.lte(10).to_vec(), vec![1, 0, 2]);
    assert_eq!(id_tbl.gt(10).to_vec(), vec![3]);
    assert_eq!(id_tbl.gte(10).to_vec(), vec![0, 2, 3]);
    assert_eq!(id_tbl.between(5, 10).to_vec(), vec![1, 0, 2]);
    assert_eq!(id_tbl.min_key(), Some(5));
    assert_eq!(id_tbl.max_key(), Some(20));
    assert_eq!(id_tbl.sum_all_i128(), 45);

    let score_tbl = view.field_table("score").unwrap().as_float().unwrap();
    assert_eq!(score_tbl.eq(0.0).to_vec(), vec![1, 3]);
    assert_eq!(score_tbl.eq(-0.0).to_vec(), vec![1, 3]);
    assert_eq!(score_tbl.min_key(), Some(-2.5));
    assert_eq!(score_tbl.max_key(), Some(3.25));
    assert!((score_tbl.sum_all() - 0.75).abs() < 1e-12);

    let title_tbl = view.field_table("title").unwrap().as_string().unwrap();
    assert_eq!(title_tbl.eq("Alpha").to_vec(), vec![1, 3]);
    assert_eq!(title_tbl.min_key(), Some("Alpha"));
    assert_eq!(title_tbl.max_key(), Some("Gamma"));

    let active_tbl = view.field_table("active").unwrap().as_bool().unwrap();
    assert_eq!(active_tbl.eq(false).to_vec(), vec![1, 3]);
    assert_eq!(active_tbl.eq(true).to_vec(), vec![0, 2]);
    assert_eq!(active_tbl.min_key(), Some(false));
    assert_eq!(active_tbl.max_key(), Some(true));
}

#[test]
fn three_state_presence_bitmaps_distinguish_present_null_and_missing() {
    // 6 docs:
    // doc 0: present (10)
    // doc 1: explicit JSON null
    // doc 2: missing (absent)
    // doc 3: present (20)
    // doc 4: explicit JSON null
    // doc 5: missing (absent)
    let docs: &[&[u8]] = &[
        br#"{"x":10}"#,
        br#"{"x":null}"#,
        br#"{}"#,
        br#"{"x":20}"#,
        br#"{"x":null}"#,
        br#"{}"#,
    ];
    let mut null_bits = vec![0u8; bitmap_byte_len(docs.len())];
    set_bitmap_bit(&mut null_bits, 1);
    set_bitmap_bit(&mut null_bits, 4);

    let mut present_bits = vec![0u8; bitmap_byte_len(docs.len())];
    set_bitmap_bit(&mut present_bits, 0);
    set_bitmap_bit(&mut present_bits, 3);

    let mut w = SstableWriter::new();
    w.add_docs(docs.iter().copied()).unwrap();
    w.add_int_field_with_flags(
        "x",
        &[(10, 0), (20, 3)],
        ColumnFlags {
            is_multivalue: false,
            null_bitmap: Some(&null_bits),
            present_bitmap: Some(&present_bits),
        },
    )
    .unwrap();
    // All-null field (0 present entries, 2 explicit nulls, 4 missing)
    w.add_string_field_with_flags::<&str>(
        "all_null_or_missing",
        &[],
        ColumnFlags {
            is_multivalue: false,
            null_bitmap: Some(&null_bits),
            present_bitmap: None,
        },
    )
    .unwrap();

    let bytes = w.finish();
    let view = SstableView::parse(&bytes).unwrap();

    let x = view.field_table("x").unwrap();
    assert!(!x.is_multivalue());
    assert!(x.has_nulls());
    assert_eq!(x.present_doc_count(), 2);
    assert_eq!(x.null_doc_count(), 2);
    assert_eq!(x.missing_doc_count(), 2);
    assert_eq!(x.iter_present_doc_ids().collect::<Vec<_>>(), vec![0, 3]);
    assert_eq!(x.iter_null_doc_ids().collect::<Vec<_>>(), vec![1, 4]);
    assert_eq!(x.iter_missing_doc_ids().collect::<Vec<_>>(), vec![2, 5]);
    assert!(x.is_present(0) && !x.is_null(0) && !x.is_missing(0));
    assert!(!x.is_present(1) && x.is_null(1) && !x.is_missing(1));
    assert!(!x.is_present(2) && !x.is_null(2) && x.is_missing(2));

    let empty_f = view.field_table("all_null_or_missing").unwrap();
    assert_eq!(empty_f.present_doc_count(), 0);
    assert_eq!(empty_f.null_doc_count(), 2);
    assert_eq!(empty_f.missing_doc_count(), 4);
    assert_eq!(
        empty_f.iter_missing_doc_ids().collect::<Vec<_>>(),
        vec![0, 2, 3, 5]
    );
}

#[test]
fn multivalue_array_column_preserves_empty_arrays_and_deduplicated_keys() {
    // doc 0: ["action", "sci-fi"]
    // doc 1: [] (empty array -> PRESENT non-null, 0 key entries!)
    // doc 2: null (NULL)
    // doc 3: missing (MISSING)
    // doc 4: ["comedy", "sci-fi"]
    let docs: &[&[u8]] = &[
        br#"{"tags":["action","sci-fi"]}"#,
        br#"{"tags":[]}"#,
        br#"{"tags":null}"#,
        br#"{}"#,
        br#"{"tags":["comedy","sci-fi"]}"#,
    ];
    let mut present_bits = vec![0u8; bitmap_byte_len(5)];
    set_bitmap_bit(&mut present_bits, 0);
    set_bitmap_bit(&mut present_bits, 1); // empty array is present!
    set_bitmap_bit(&mut present_bits, 4);

    let mut null_bits = vec![0u8; bitmap_byte_len(5)];
    set_bitmap_bit(&mut null_bits, 2);

    let entries = [
        ("action", 0u32),
        ("comedy", 4),
        ("sci-fi", 0),
        ("sci-fi", 4),
    ];

    let bytes = write_sstable_parallel(
        DocInput::Slices(docs),
        &[FieldColumn::string("tags", &entries).with_flags(ColumnFlags {
            is_multivalue: true,
            null_bitmap: Some(&null_bits),
            present_bitmap: Some(&present_bits),
        })],
    )
    .unwrap();

    let (raw, tables, hdr, recs) = split_unified_bytes(bytes).unwrap();
    assert!(recs[0].is_multivalue());
    assert!(recs[0].has_null_bitmap());
    assert!(recs[0].has_present_bitmap());

    let view = SstableView::from_validated(&raw, &tables, hdr, &recs);
    let tags = view.field_table("tags").unwrap();
    assert!(tags.is_multivalue());
    assert_eq!(tags.iter_present_doc_ids().collect::<Vec<_>>(), vec![0, 1, 4]);
    assert_eq!(tags.iter_null_doc_ids().collect::<Vec<_>>(), vec![2]);
    assert_eq!(tags.iter_missing_doc_ids().collect::<Vec<_>>(), vec![3]);

    let st = tags.as_string().unwrap();
    assert_eq!(st.eq("sci-fi").to_vec(), vec![0, 4]);
    assert_eq!(st.eq("action").to_vec(), vec![0]);
}

#[test]
fn ne_in_not_in_ranges_work_across_all_types() {
    let mut w = SstableWriter::new();
    for i in 0..8 {
        w.add_doc(format!(r#"{{"i":{i}}}"#).as_bytes()).unwrap();
    }
    w.add_int_field(
        "i",
        &[(10, 0), (10, 1), (20, 2), (30, 3), (30, 4), (40, 5), (50, 6)],
    )
    .unwrap();
    w.add_float_field(
        "f",
        &[(-1.5, 0), (0.0, 1), (-0.0, 2), (2.5, 3), (5.0, 4), (f64::NAN, 5)],
    )
    .unwrap();
    w.add_bool_field("b", &[(false, 0), (false, 1), (true, 2), (true, 3)])
        .unwrap();
    w.add_string_field(
        "s",
        &[
            ("Alpha", 0),
            ("Beta", 1),
            ("Beta", 2),
            ("Delta", 3),
            ("Gamma", 4),
            ("Zeta", 5),
        ],
    )
    .unwrap();
    let bytes = w.finish();
    let view = SstableView::parse(&bytes).unwrap();

    // Int
    let it = view.field_table("i").unwrap().as_int().unwrap();
    let (l, r) = it.ne_ranges(30);
    assert_eq!(l, 0..3);
    assert_eq!(r, 5..7);
    assert_eq!(it.in_ranges_sorted(&[5, 10, 30, 50, 99]), vec![0..2, 3..5, 6..7]);
    assert_eq!(it.not_in_ranges_sorted(&[10, 30]), vec![2..3, 5..7]);

    // Float (NaN excluded from numeric complements)
    let ft = view.field_table("f").unwrap().as_float().unwrap();
    let (fl, fr) = ft.ne_ranges(0.0);
    assert_eq!(fl, 0..1);
    assert_eq!(fr, 3..5);
    assert_eq!(ft.in_ranges_sorted(&[-1.5, 2.5, 9.0]), vec![0..1, 3..4]);
    assert_eq!(ft.not_in_ranges_sorted(&[0.0, 5.0]), vec![0..1, 3..4]);

    // Bool
    let bt = view.field_table("b").unwrap().as_bool().unwrap();
    assert_eq!(bt.ne_ranges(false), (0..0, 2..4));
    assert_eq!(bt.in_ranges_sorted(&[true]), vec![2..4]);
    assert_eq!(bt.not_in_ranges_sorted(&[true]), vec![0..2]);

    // String
    let st = view.field_table("s").unwrap().as_string().unwrap();
    assert_eq!(st.ne_ranges("Beta"), (0..1, 3..6));
    assert_eq!(
        st.in_ranges_sorted(&["Alpha", "Beta", "Missing", "Zeta"]),
        vec![0..1, 1..3, 5..6]
    );
    assert_eq!(st.not_in_ranges_sorted(&["Beta", "Gamma"]), vec![0..1, 3..4, 5..6]);
}

#[test]
fn ilike_multi_branch_prefix_and_contains_swar_work() {
    let entries = [
        ("Alien", 1u32),
        ("Café Noir", 2),
        ("CAFÉ LATTE", 3),
        ("jumanji", 4),
        ("Jumanji: Welcome to the Jungle", 5),
        ("JUMANJI: THE NEXT LEVEL", 6),
        ("JuMaNjI 3", 7),
        ("The Matrix Reloaded", 8),
        ("x", 9),
    ];
    let mut sorted = entries.to_vec();
    sorted.sort_unstable();

    let mut w = SstableWriter::new();
    w.add_string_field("title", &sorted).unwrap();
    let bytes = w.finish();
    let view = SstableView::parse(&bytes).unwrap();
    let st = view.field_table("title").unwrap().as_string().unwrap();

    // Multi-branch prefix8 ILIKE (ASCII literal prefix)
    assert!(StringTable::ilike_uses_prefix_branches("jumanji*"));
    assert!(!StringTable::ilike_uses_prefix_branches("*matrix*"));
    let mut hits: Vec<u32> = st.ilike("jumanji*").collect();
    hits.sort_unstable();
    assert_eq!(hits, vec![4, 5, 6, 7]);

    let mut hits2: Vec<u32> = st.ilike("JUM*LEVEL").collect();
    hits2.sort_unstable();
    assert_eq!(hits2, vec![6]);

    // Leading wildcard & Unicode case-folding ILIKE
    let mut hits3: Vec<u32> = st.ilike("*matrix*").collect();
    hits3.sort_unstable();
    assert_eq!(hits3, vec![8]);

    let mut hits4: Vec<u32> = st.ilike("café*").collect();
    hits4.sort_unstable();
    assert_eq!(hits4, vec![2, 3]);

    let mut hits5: Vec<u32> = st.ilike("*").collect();
    hits5.sort_unstable();
    assert_eq!(hits5, vec![1, 2, 3, 4, 5, 6, 7, 8, 9]);

    // CONTAINS (SWAR + length pre-filter)
    assert_eq!(st.contains("Welcome").collect::<Vec<_>>(), vec![5]);
    assert_eq!(st.contains("Matrix").collect::<Vec<_>>(), vec![8]);
    assert_eq!(st.contains("NoSuchSubstring").collect::<Vec<_>>(), Vec::<u32>::new());
    assert_eq!(st.contains("").count(), entries.len());
    assert!(contains_bytes_swar(b"0123456789abcdef_needle_xyz", b"needle"));
    assert!(!contains_bytes_swar(b"0123456789abcdef_needl_xyz", b"needle"));
    assert!(contains_ci("Café Noir", "CAFÉ"));
}

#[test]
fn keyset_pagination_and_desc_tie_asc_and_key_runs_are_exact() {
    let mut w = SstableWriter::new();
    for i in 0..8 {
        w.add_doc(format!(r#"{{"v":{i}}}"#).as_bytes()).unwrap();
    }
    let int_entries = [
        (10i64, 2u32),
        (10, 5),
        (20, 1),
        (20, 4),
        (20, 7),
        (30, 0),
        (30, 3),
    ];
    let str_entries = [
        ("a", 2u32),
        ("a", 5),
        ("b", 1),
        ("b", 4),
        ("b", 7),
        ("c", 0),
    ];
    w.add_int_field("v", &int_entries).unwrap();
    w.add_string_field("s", &str_entries).unwrap();
    let bytes = w.finish();
    let view = SstableView::parse(&bytes).unwrap();

    // Int ASC keyset
    let it = view.field_table("v").unwrap().as_int().unwrap();
    let start_asc = it.keyset_start_asc(20, 4);
    assert_eq!(
        it.doc_ids().slice(start_asc..it.len()).to_vec(),
        vec![7, 0, 3]
    );

    // Int DESC with doc_id ASC tie-breaking: full sequence should be:
    // (30, 0), (30, 3), (20, 1), (20, 4), (20, 7), (10, 2), (10, 5)
    let mut full_desc = Vec::new();
    it.for_each_desc_tie_asc(0..it.len(), |idx, id| {
        full_desc.push((it.key_at(idx).unwrap(), id));
        true
    });
    assert_eq!(
        full_desc,
        vec![(30, 0), (30, 3), (20, 1), (20, 4), (20, 7), (10, 2), (10, 5)]
    );

    // Int DESC keyset after (20, 1) -> remaining of 20 is [4, 7], then 10 is [2, 5]!
    let (tail, smaller_end) = it.keyset_start_desc(20, 1);
    let mut paged_desc = it.doc_ids().slice(tail).to_vec();
    it.for_each_desc_tie_asc(0..smaller_end, |_, id| {
        paged_desc.push(id);
        true
    });
    assert_eq!(paged_desc, vec![4, 7, 2, 5]);

    // Int GROUP BY runs
    let mut runs = Vec::new();
    it.for_each_key_run(|k, ids| runs.push((k, ids.to_vec())));
    assert_eq!(
        runs,
        vec![(10, vec![2, 5]), (20, vec![1, 4, 7]), (30, vec![0, 3])]
    );

    // String DESC with doc_id ASC tie-breaking + runs
    let st = view.field_table("s").unwrap().as_string().unwrap();
    let (s_tail, s_end) = st.keyset_start_desc("b", 1);
    let mut s_paged = st.doc_ids().slice(s_tail).to_vec();
    st.for_each_desc_tie_asc(0..s_end, |_, id| {
        s_paged.push(id);
        true
    });
    assert_eq!(s_paged, vec![4, 7, 2, 5]);

    let mut s_runs = Vec::new();
    st.for_each_key_run(|k, ids| s_runs.push((k.to_string(), ids.to_vec())));
    assert_eq!(
        s_runs,
        vec![
            ("a".to_string(), vec![2, 5]),
            ("b".to_string(), vec![1, 4, 7]),
            ("c".to_string(), vec![0])
        ]
    );
}

#[test]
fn checksum64_streaming_parallel_and_split_block_parity() {
    let data: Vec<u8> = (0..512usize)
        .map(|i| ((i.wrapping_mul(131).wrapping_add(17)) & 0xFF) as u8)
        .collect();
    for len in [0, 1, 7, 32, 63, 64, 65, 255, 512] {
        let slice = &data[..len];
        let oneshot = checksum64(slice);
        for chunk_size in [1usize, 7, 31, 64, 100] {
            let mut h = Checksum64::new();
            for chunk in slice.chunks(chunk_size) {
                h.update(chunk);
            }
            assert_eq!(h.finish(), oneshot);
        }
    }

    let big: Vec<u8> = (0..(CHECKSUM_BLOCK_SIZE * 5 + 12345))
        .map(|i| ((i.wrapping_mul(73).wrapping_add(i >> 15)) & 0xFF) as u8)
        .collect();
    let par_digest = checksum64(&big);
    let mut streamed = Checksum64::new();
    for chunk in big.chunks(77_777) {
        streamed.update(chunk);
    }
    assert_eq!(streamed.finish(), par_digest);

    for raw_len in (CHECKSUM_BLOCK_SIZE - 8)..=(CHECKSUM_BLOCK_SIZE + 8) {
        let tables_off = align8_checked(raw_len).unwrap();
        let tables_len = CHECKSUM_BLOCK_SIZE * 3 + 120;
        let total_len = tables_off + tables_len;
        let mut full = vec![0u8; total_len];
        for (i, b) in full[..raw_len].iter_mut().enumerate() {
            *b = ((i.wrapping_mul(31).wrapping_add(7)) & 0xFF) as u8;
        }
        for (i, b) in full[tables_off..].iter_mut().enumerate() {
            *b = ((i.wrapping_mul(17).wrapping_add(3)) & 0xFF) as u8;
        }
        let expected = checksum64(&full);
        let n_blocks = total_len.div_ceil(CHECKSUM_BLOCK_SIZE);
        let mut acc = CS_PRIME5;
        for b in 0..n_blocks {
            let bh = hash_split_block(
                &full[..raw_len],
                tables_off,
                &full[tables_off..],
                total_len,
                b,
            );
            acc = cs_combine_block(acc, bh, b as u64);
        }
        assert_eq!(cs_avalanche(acc ^ (total_len as u64)), expected);
    }
}

#[test]
fn checksum_rejects_bit_flips_and_corrupt_metadata() {
    let mut w = SstableWriter::new();
    w.add_doc(br#"{"id":1,"t":"Caf\u00e9"}"#).unwrap();
    w.add_doc(br#"{"id":2,"t":"World"}"#).unwrap();
    w.add_int_field("id", &[(1, 0), (2, 1)]).unwrap();
    w.add_string_field("t", &[("Café", 0), ("World", 1)])
        .unwrap();
    let valid = w.finish();

    let footer_off = valid.len() - FOOTER_SIZE;
    let raw_len = read_u64_le(&valid, footer_off + 24) as usize;
    let tables_off = read_u64_le(&valid, footer_off + 32) as usize;
    let field_dir_abs = tables_off + read_u64_le(&valid, footer_off + 48) as usize;
    assert!(tables_off > raw_len);

    for pos in [
        0,
        raw_len / 2,
        raw_len,
        tables_off,
        field_dir_abs,
        footer_off,
        valid.len() - 1,
    ] {
        let mut bad = valid.clone();
        bad[pos] ^= 0x01;
        assert!(matches!(
            SstableView::parse(&bad),
            Err(Error::CorruptedChecksum { .. }) | Err(Error::InvalidFormat(_))
        ));
        assert!(split_unified_bytes(bad).is_err());
    }

    // Bad magic even with resealed checksum
    let mut bad_magic = valid.clone();
    bad_magic[footer_off] = b'X';
    reseal_checksum(&mut bad_magic);
    assert!(matches!(
        SstableView::parse(&bad_magic),
        Err(Error::InvalidFormat(_))
    ));

    // Mid-UTF-8-codepoint doc_offset rejected
    let mut mb = SstableWriter::new();
    mb.add_doc("éé".as_bytes()).unwrap();
    mb.add_doc("ok".as_bytes()).unwrap();
    let mut mb_bytes = mb.finish();
    let f_off = mb_bytes.len() - FOOTER_SIZE;
    let t_off = read_u64_le(&mb_bytes, f_off + 32) as usize;
    mb_bytes[t_off + 4..t_off + 8].copy_from_slice(&1u32.to_le_bytes());
    reseal_checksum(&mut mb_bytes);
    assert!(SstableView::parse(&mb_bytes).is_err());
}

#[test]
fn split_tables_raw_ref_trusted_with_meta_and_streaming_roundtrip() {
    let n = 35_000usize;
    let mut raw = String::with_capacity(n * 44);
    let mut spans = Vec::with_capacity(n);
    let mut ints = Vec::with_capacity(n);
    let mut short = Vec::with_capacity(n);
    let mut long = Vec::with_capacity(n);
    let esc = b"Escaped_Long_Title";

    for i in 0..n {
        let s = raw.len();
        let id_s = format!("{i:06}");
        let title_s = format!("SharedPrefix_{i:05}_Movie");
        raw.push_str(r#"{"i":""#);
        let id_off = raw.len() as u32;
        raw.push_str(&id_s);
        raw.push_str(r#"","t":""#);
        let t_off = raw.len() as u32;
        raw.push_str(&title_s);
        raw.push_str(r#""}"#);
        spans.push((s, raw.len()));
        ints.push(((i as i64) * 5, i as u32));
        short.push(CompactStrRef::raw(
            prefix8(id_s.as_bytes()),
            id_off,
            id_s.len() as u32,
            i as u32,
        ));
        if i == 0 {
            long.push(CompactStrRef::escaped(prefix8(esc), 0, esc.len() as u32, 0));
        } else {
            long.push(CompactStrRef::raw(
                prefix8(title_s.as_bytes()),
                t_off,
                title_s.len() as u32,
                i as u32,
            ));
        }
    }

    let raw_bytes = raw.as_bytes();
    let cols = [
        FieldColumn::int("n", &ints),
        FieldColumn::compact_string("id", raw_bytes, &[], &short),
        FieldColumn::compact_string("title", raw_bytes, esc, &long),
    ];

    let checked = write_tables_only_parallel(raw.len(), &spans, &cols, 4).unwrap();
    let (trusted, hdr, recs) =
        write_tables_only_parallel_trusted_with_meta(raw.len(), &spans, &cols, 4).unwrap();
    assert_eq!(trusted, checked);

    let (parsed_hdr, parsed_recs) = SstableView::parse_split_metadata(&raw, &trusted).unwrap();
    assert_eq!(hdr, parsed_hdr);
    assert_eq!(recs, parsed_recs);

    let view = SstableView::from_validated(&raw, &trusted, hdr, &recs);
    let mut streamed = Vec::new();
    stream_unified_sstable(&view, &mut streamed).unwrap();

    // Exercises parallel >1 MiB path in split_unified_bytes AND verifies zero
    // capacity leak on `opened_raw` (shrink_to_fit reclaims `tables_len`).
    let streamed_len = streamed.len();
    let (opened_raw, opened_tables, opened_hdr, opened_recs) =
        split_unified_bytes(streamed).unwrap();
    assert!(
        opened_raw.capacity() < streamed_len,
        "raw_docs leaked tables capacity: cap={} vs unified_len={streamed_len}",
        opened_raw.capacity()
    );
    assert!(
        opened_raw.capacity() <= opened_raw.len() + 64,
        "raw_docs capacity {} should shrink tightly to len {}",
        opened_raw.capacity(),
        opened_raw.len()
    );
    let opened = SstableView::from_validated(&opened_raw, &opened_tables, opened_hdr, &opened_recs);
    assert_eq!(opened.doc_str(12345), view.doc_str(12345));
    let opened_title = opened.field_table("title").unwrap().as_string().unwrap();
    let opened_id = opened.field_table("id").unwrap().as_string().unwrap();
    assert_eq!(
        opened_title.eq("SharedPrefix_12345_Movie").to_vec(),
        vec![12345]
    );
    // Covering-index O(1) value_for_doc on RawRef AND InlineShort string tables!
    assert_eq!(opened_title.value_for_doc(0), Some("Escaped_Long_Title"));
    assert_eq!(
        opened_title.value_for_doc(12345),
        Some("SharedPrefix_12345_Movie")
    );
    assert_eq!(opened_id.value_for_doc(12345), Some("012345"));
    assert_eq!(
        opened
            .field_table("n")
            .unwrap()
            .as_int()
            .unwrap()
            .value_for_doc(34_999),
        Some(34_999 * 5)
    );
}

#[test]
fn branchless_and_galloping_search_and_parallel_writer_parity() {
    for len in 0..=32usize {
        for split in 0..=len {
            assert_eq!(partition_point(len, |i| i < split), split);
            assert_eq!(galloping_partition_point(len, |i| i < split), split);
        }
    }

    let docs: Vec<Vec<u8>> = vec![
        br#"{"id":10,"title":"Beta"}"#.to_vec(),
        br#"{"id":5,"title":"Alpha"}"#.to_vec(),
    ];
    let ints = [(5i64, 1u32), (10, 0)];
    let strs = [("Alpha", 1u32), ("Beta", 0)];
    let cow_strs = [
        (prefix8(b"Alpha"), Cow::Borrowed("Alpha"), 1u32),
        (prefix8(b"Beta"), Cow::Borrowed("Beta"), 0),
    ];

    let mut serial = SstableWriter::new();
    for d in &docs {
        serial.add_doc(d).unwrap();
    }
    serial.add_int_field("id", &ints).unwrap();
    serial.add_string_field("title", &strs).unwrap();
    serial.add_prefixed_string_field("title2", &cow_strs).unwrap();
    let serial_bytes = serial.finish();

    let par_bytes = write_sstable_parallel(
        DocInput::Owned(&docs),
        &[
            FieldColumn::int("id", &ints),
            FieldColumn::string("title", &strs),
            FieldColumn::prefixed_string("title2", &cow_strs),
        ],
    )
    .unwrap();
    assert_eq!(par_bytes, serial_bytes);
}
