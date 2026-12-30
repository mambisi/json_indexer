//! Round-3 (`JIDX0005`) unit tests covering zero-leak `split_unified_bytes`,
//! lossless `MixedNumber` above `2^53`, Unicode `ILIKE`, covering-index
//! `value_for_doc` on all scalar types, `CompositeTable`, and full-text blobs.

use crate::error::Error;
use crate::num::NumberKey;

use super::*;

#[test]
fn split_unified_bytes_small_file_shrinks_raw_docs_capacity() {
    let mut w = SstableWriter::new();
    w.add_doc(br#"{"id":1,"s":"hello"}"#).unwrap();
    w.add_int_field("id", &[(1, 0)]).unwrap();
    w.add_string_field("s", &[("hello", 0)]).unwrap();
    let mut big_blob = vec![0xABu8; 4096];
    big_blob[0] = 0x42;
    w.add_fulltext_blob("s", &big_blob).unwrap();
    let unified = w.finish();
    assert!(unified.len() > 4096);
    let (raw_docs, tables, hdr, recs) = split_unified_bytes(unified).unwrap();
    assert!(
        raw_docs.capacity() <= raw_docs.len() + 64,
        "small file raw_docs leaked capacity: cap={} len={}",
        raw_docs.capacity(),
        raw_docs.len()
    );
    let view = SstableView::from_validated(&raw_docs, &tables, hdr, &recs);
    assert_eq!(view.fulltext_bytes("s"), Some(big_blob.as_slice()));
}

#[test]
fn mixed_number_column_preserves_exact_i64_precision_above_two_pow_53() {
    let two_53: i64 = 9_007_199_254_740_992;
    let two_53_plus_1: i64 = 9_007_199_254_740_993;
    let two_53_minus_1: i64 = 9_007_199_254_740_991;

    let docs: [&[u8]; 5] = [
        br#"{"v":1.5}"#,
        br#"{"v":9007199254740992}"#,
        br#"{"v":9007199254740993}"#,
        br#"{"v":9007199254740991}"#,
        br#"{"v":null}"#,
    ];
    let entries = [
        (NumberKey::Float(1.5), 0u32),
        (NumberKey::Int(two_53_minus_1), 3),
        (NumberKey::Int(two_53), 1),
        (NumberKey::Int(two_53_plus_1), 2),
    ];

    let mut w = SstableWriter::new();
    w.add_docs(docs).unwrap();
    w.add_mixed_number_field("v", &entries).unwrap();
    let serial_bytes = w.finish();

    let par_bytes = write_sstable_parallel(
        DocInput::Slices(&docs),
        &[FieldColumn::mixed_number("v", &entries)],
    )
    .unwrap();
    assert_eq!(serial_bytes, par_bytes);

    let view = SstableView::parse(&par_bytes).unwrap();
    let ft = view.field_table("v").unwrap().as_float().unwrap();
    assert!(ft.is_mixed());

    assert_eq!(ft.eq_number(NumberKey::Int(two_53)).to_vec(), vec![1]);
    assert_eq!(ft.eq_number(NumberKey::Int(two_53_plus_1)).to_vec(), vec![2]);
    assert_eq!(ft.eq(two_53 as f64).to_vec(), vec![1]);
    assert_eq!(ft.gt(two_53 as f64).to_vec(), vec![2]);
    assert_eq!(
        ft.lt_number(NumberKey::Int(two_53_plus_1)).to_vec(),
        vec![0, 3, 1]
    );
    assert_eq!(
        ft.between_number(NumberKey::Int(two_53), NumberKey::Int(two_53_plus_1))
            .to_vec(),
        vec![1, 2]
    );

    assert_eq!(ft.value_for_doc_number(0), Some(NumberKey::Float(1.5)));
    assert_eq!(ft.value_for_doc_number(1), Some(NumberKey::Int(two_53)));
    assert_eq!(ft.value_for_doc_number(2), Some(NumberKey::Int(two_53_plus_1)));
    assert_eq!(ft.value_for_doc_number(4), None);

    let mut desc = Vec::new();
    ft.for_each_desc_tie_asc(0..ft.len(), |_, id| {
        desc.push(id);
        true
    });
    assert_eq!(desc, vec![2, 1, 3, 0]);
}

#[test]
fn unicode_ilike_matches_kelvin_sign_and_exhaustive_non_ascii_lowercase_proof() {
    for c in '\u{0080}'..=char::MAX {
        if let Some(first) = c.to_lowercase().next()
            && first.is_ascii()
        {
            assert!(
                matches!(first, 'k' | 'i'),
                "unexpected non-ASCII char U+{:04X} ({c}) lowercasing to ASCII '{first}'",
                c as u32
            );
        }
    }

    let mut entries = vec![
        ("KITE", 0u32),
        ("Kite", 1),
        ("a\u{212A}ite", 2),
        ("apple", 3),
        ("kite", 4),
        ("\u{0130}stanbul", 5),
        ("\u{212A}ite", 6),
    ];
    entries.sort_by(|a, b| (a.0.as_bytes(), a.1).cmp(&(b.0.as_bytes(), b.1)));

    let mut w = SstableWriter::new();
    for i in 0..7 {
        w.add_doc(format!(r#"{{"id":{i}}}"#).as_bytes()).unwrap();
    }
    w.add_string_field("s", &entries).unwrap();
    let bytes = w.finish();
    let view = SstableView::parse(&bytes).unwrap();
    let st = view.field_table("s").unwrap().as_string().unwrap();

    let mut ki: Vec<u32> = st.ilike("ki*").collect();
    ki.sort_unstable();
    assert_eq!(ki, vec![0, 1, 4, 6]);

    let mut aki: Vec<u32> = st.ilike("aki*").collect();
    aki.sort_unstable();
    assert_eq!(aki, vec![2]);

    let mut ist: Vec<u32> = st.ilike("i*stanbul").collect();
    ist.sort_unstable();
    assert_eq!(ist, vec![5]);
}

#[test]
fn covering_index_value_for_doc_on_all_scalar_types_and_missing_nulls() {
    let docs: [&[u8]; 4] = [
        br#"{"i":100,"f":2.5,"b":true,"s":"Short","l":"LongerThanEightBytes"}"#,
        br#"{"i":200,"f":-1.25,"b":false,"s":"Tiny","l":"AnotherLongStringVal"}"#,
        br#"{"i":null,"b":null,"s":null,"l":null}"#,
        br#"{}"#,
    ];
    let mut null_bm = vec![0u8; bitmap_byte_len(4)];
    set_bitmap_bit(&mut null_bm, 2);
    let flags = ColumnFlags {
        is_multivalue: false,
        null_bitmap: Some(&null_bm),
        present_bitmap: None,
    };

    let bytes = write_sstable_parallel(
        DocInput::Slices(&docs),
        &[
            FieldColumn::int("i", &[(100, 0), (200, 1)]).with_flags(flags),
            FieldColumn::float("f", &[(-1.25, 1), (2.5, 0)]),
            FieldColumn::bool("b", &[(false, 1), (true, 0)]).with_flags(flags),
            FieldColumn::string("s", &[("Short", 0), ("Tiny", 1)]).with_flags(flags),
            FieldColumn::string(
                "l",
                &[("AnotherLongStringVal", 1), ("LongerThanEightBytes", 0)],
            )
            .with_flags(flags),
        ],
    )
    .unwrap();

    let view = SstableView::parse(&bytes).unwrap();
    let it = view.field_table("i").unwrap().as_int().unwrap();
    let ft = view.field_table("f").unwrap().as_float().unwrap();
    let bt = view.field_table("b").unwrap().as_bool().unwrap();
    let st_short = view.field_table("s").unwrap().as_string().unwrap();
    let st_long = view.field_table("l").unwrap().as_string().unwrap();

    assert!(it.has_rank_index());
    assert!(ft.has_rank_index());
    assert!(bt.has_rank_index());
    assert!(st_short.has_rank_index());
    assert!(st_long.has_rank_index());

    assert_eq!(it.value_for_doc(0), Some(100));
    assert_eq!(it.value_for_doc(2), None);
    assert_eq!(it.value_for_doc(3), None);
    assert_eq!(ft.value_for_doc(1), Some(-1.25));
    assert_eq!(ft.value_for_doc(3), None);
    assert_eq!(bt.value_for_doc(0), Some(true));
    assert_eq!(bt.value_for_doc(1), Some(false));
    assert_eq!(bt.value_for_doc(2), None);
    assert_eq!(st_short.value_for_doc(0), Some("Short"));
    assert_eq!(st_short.value_for_doc(1), Some("Tiny"));
    assert_eq!(st_short.value_for_doc(2), None);
    assert_eq!(st_long.value_for_doc(0), Some("LongerThanEightBytes"));
    assert_eq!(st_long.value_for_doc(1), Some("AnotherLongStringVal"));
    assert_eq!(st_long.value_for_doc(3), None);
}

#[test]
fn composite_multi_column_and_fulltext_extensions_roundtrip_and_checksum() {
    let docs: [&[u8]; 6] = [
        br#"{"region":"eu","lat":120,"ok":true}"#,
        br#"{"region":"us-east","lat":40,"ok":true}"#,
        br#"{"region":"us-east","lat":90,"ok":false}"#,
        br#"{"region":"us-east","lat":90,"ok":true}"#,
        br#"{"region":"us-east","lat":250,"ok":true}"#,
        br#"{"region":"us-west","lat":15,"ok":true}"#,
    ];

    let comp2_vals = [
        CompositeVal::Str("eu"),
        CompositeVal::Int(120),
        CompositeVal::Str("us-east"),
        CompositeVal::Int(40),
        CompositeVal::Str("us-east"),
        CompositeVal::Int(90),
        CompositeVal::Str("us-east"),
        CompositeVal::Int(90),
        CompositeVal::Str("us-east"),
        CompositeVal::Int(250),
        CompositeVal::Str("us-west"),
        CompositeVal::Int(15),
    ];
    let comp2_ids = [0u32, 1, 2, 3, 4, 5];
    let comp2 = CompositeColumn {
        name: "region_lat",
        fields: &["region", "lat"],
        field_types: &[FieldType::String, FieldType::Int],
        values: &comp2_vals,
        doc_ids: &comp2_ids,
    };

    let comp3_vals = [
        CompositeVal::Str("eu"),
        CompositeVal::Bool(true),
        CompositeVal::Int(120),
        CompositeVal::Str("us-east"),
        CompositeVal::Bool(false),
        CompositeVal::Int(90),
        CompositeVal::Str("us-east"),
        CompositeVal::Bool(true),
        CompositeVal::Int(40),
        CompositeVal::Str("us-east"),
        CompositeVal::Bool(true),
        CompositeVal::Int(90),
        CompositeVal::Str("us-east"),
        CompositeVal::Bool(true),
        CompositeVal::Int(250),
        CompositeVal::Str("us-west"),
        CompositeVal::Bool(true),
        CompositeVal::Int(15),
    ];
    let comp3_ids = [0u32, 2, 1, 3, 4, 5];
    let comp3 = CompositeColumn {
        name: "region_ok_lat",
        fields: &["region", "ok", "lat"],
        field_types: &[FieldType::String, FieldType::Bool, FieldType::Int],
        values: &comp3_vals,
        doc_ids: &comp3_ids,
    };

    let ft_blob = b"JFTX0001_opaque_payload_bytes_12345";

    let mut serial = SstableWriter::new();
    serial.add_docs(docs).unwrap();
    serial.add_composite_index(&comp2).unwrap();
    serial.add_composite_index(&comp3).unwrap();
    serial.add_fulltext_blob("body", ft_blob).unwrap();
    let serial_bytes = serial.finish();

    let par_bytes = write_sstable_parallel_v5(
        DocInput::Slices(&docs),
        &[],
        &[comp2, comp3],
        &[("body", ft_blob.as_slice())],
    )
    .unwrap();
    assert_eq!(serial_bytes, par_bytes);

    let (raw_docs, tables, hdr, recs) = split_unified_bytes(par_bytes.clone()).unwrap();
    let view = SstableView::from_validated(&raw_docs, &tables, hdr, &recs);
    assert_eq!(view.composite_count(), 2);
    assert_eq!(view.composite_names(), vec!["region_lat", "region_ok_lat"]);
    assert_eq!(view.fulltext_count(), 1);
    assert_eq!(view.fulltext_fields(), vec!["body"]);
    assert_eq!(view.fulltext_bytes("body"), Some(ft_blob.as_slice()));

    let ct = view.composite_table("region_lat").unwrap();
    assert_eq!(ct.fields(), vec!["region", "lat"]);
    assert_eq!(
        ct.doc_ids_in_range(ct.prefix_eq_range(&[CompositeVal::Str("us-east")]))
            .to_vec(),
        vec![1, 2, 3, 4]
    );
    let r = ct.prefix_eq_and_range(
        &[CompositeVal::Str("us-east")],
        CompositeRangeOp::Between,
        CompositeVal::Int(40),
        Some(CompositeVal::Int(100)),
    );
    assert_eq!(ct.doc_ids_in_range(r.clone()).to_vec(), vec![1, 2, 3]);
    let mut desc = Vec::new();
    ct.for_each_desc_tie_asc(r, |_, id| {
        desc.push(id);
        true
    });
    assert_eq!(desc, vec![2, 3, 1]);

    let ct3 = view.composite_table("region_ok_lat").unwrap();
    let r3 = ct3.prefix_eq_and_range(
        &[CompositeVal::Str("us-east"), CompositeVal::Bool(true)],
        CompositeRangeOp::Gte,
        CompositeVal::Int(90),
        None,
    );
    assert_eq!(ct3.doc_ids_in_range(r3).to_vec(), vec![3, 4]);

    let mut streamed = Vec::new();
    stream_unified_sstable(&view, &mut streamed).unwrap();
    assert_eq!(streamed, par_bytes);
    let mut corrupted = streamed;
    let ft_pos = corrupted
        .windows(ft_blob.len())
        .position(|w| w == ft_blob)
        .unwrap();
    corrupted[ft_pos + 3] ^= 0x80;
    assert!(matches!(
        SstableView::parse(&corrupted),
        Err(Error::CorruptedChecksum { .. })
    ));
}
