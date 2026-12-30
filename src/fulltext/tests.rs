use crate::error::Error;

use super::{
    Bm25Stats, FullTextView, FullTextWriter, LiveFullText, SegmentTermPostings,
    score_multi_segment_bm25, tokenize, tokenize_unique, tokenize_vec,
};

#[test]
fn tokenizer_handles_ascii_fast_path_unicode_and_positions() {
    let mut pairs = Vec::new();
    tokenize("Hello, WORLD! 2025 Café — 東京_rockets", |t, p| {
        pairs.push((t.to_string(), p));
    });
    assert_eq!(
        pairs,
        vec![
            ("hello".to_string(), 0),
            ("world".to_string(), 1),
            ("2025".to_string(), 2),
            ("café".to_string(), 3),
            ("東京".to_string(), 4),
            ("rockets".to_string(), 5),
        ]
    );

    assert_eq!(
        tokenize_vec("To be, or NOT to be!"),
        vec!["to", "be", "or", "not", "to", "be"]
    );
    assert_eq!(
        tokenize_unique("To be, or NOT to be!"),
        vec!["to", "be", "or", "not"]
    );
}

#[test]
fn inverted_sstable_roundtrip_match_all_any_and_exact_phrase() {
    let mut w = FullTextWriter::with_doc_count(5);
    w.add_doc(0, "Jumanji: Welcome to the Jungle");
    w.add_doc(1, "The Jungle Book welcomes every adventurer");
    w.add_doc(2, "Jumanji 3: The Next Level");
    w.add_doc(3, "To be, or not to be, that is the question");
    w.add_doc(4, ""); // empty doc

    let bytes = w.finish().unwrap();
    let view = FullTextView::parse(&bytes).unwrap();
    assert_eq!(view.doc_count(), 5);
    assert_eq!(view.non_empty_docs(), 4);
    assert_eq!(view.doc_len(0), 5);
    assert_eq!(view.doc_len(4), 0);

    // match_all (AND)
    assert_eq!(view.match_all("jumanji jungle"), vec![0]);
    assert_eq!(view.match_all("the jungle"), vec![0, 1]);
    assert_eq!(view.match_all("jumanji nonexistent"), Vec::<u32>::new());
    assert_eq!(view.match_all("   !!!   "), Vec::<u32>::new());

    // match_any (OR)
    assert_eq!(view.match_any("jumanji adventurer"), vec![0, 1, 2]);
    assert_eq!(view.match_any("question book"), vec![1, 3]);

    // match_phrase: adjacent match succeeds; non-adjacent tokens rejected!
    assert_eq!(view.match_phrase("welcome to the jungle"), vec![0]);
    assert_eq!(view.match_phrase("the jungle"), vec![0, 1]);
    assert_eq!(view.match_phrase("jumanji jungle"), Vec::<u32>::new()); // non-adjacent!
    assert_eq!(view.match_phrase("jungle the"), Vec::<u32>::new()); // wrong order!
    // Repeated tokens inside phrase:
    assert_eq!(view.match_phrase("not to be that"), vec![3]);
    assert_eq!(view.match_phrase("to be or not to be"), vec![3]);
    assert_eq!(view.match_phrase("jumanji"), vec![0, 2]);

    // Corrupt / truncated buffers rejected cleanly.
    assert!(matches!(
        FullTextView::parse(&bytes[..10]),
        Err(Error::InvalidFormat(_))
    ));
    let mut bad_magic = bytes.clone();
    bad_magic[0] = b'X';
    assert!(matches!(
        FullTextView::parse(&bad_magic),
        Err(Error::InvalidFormat(_))
    ));
}

#[test]
fn bm25_ranks_higher_tf_rarer_terms_and_shorter_docs_deterministically() {
    let mut w = FullTextWriter::with_doc_count(5);
    // Doc 0: mentions rust once in a long sentence
    w.add_doc(
        0,
        "rust is a modern systems programming language with many safety features and tooling",
    );
    // Doc 1: mentions rust 3 times in a short sentence (highest TF + short doc -> #1)
    w.add_doc(1, "rust rust rust");
    // Doc 2: mentions rust once in a short sentence (shorter than doc 0 -> beats doc 0)
    w.add_doc(2, "rust programming");
    // Doc 3 & 4: identical content for deterministic doc_id ASC tie-break
    w.add_doc(3, "python data science");
    w.add_doc(4, "python data science");

    let bytes = w.finish().unwrap();
    let view = FullTextView::parse(&bytes).unwrap();

    let hits = view.search_bm25("rust", 10, None);
    let ids: Vec<u64> = hits.iter().map(|h| h.doc_id).collect();
    assert_eq!(ids, vec![1, 2, 0]);
    assert!(hits[0].score > hits[1].score);
    assert!(hits[1].score > hits[2].score);

    // Filtered BM25 restricts candidates cleanly.
    let filtered = view.search_bm25("rust", 10, Some(&[0, 2]));
    assert_eq!(filtered.iter().map(|h| h.doc_id).collect::<Vec<_>>(), vec![2, 0]);

    // Deterministic tie-breaking by doc_id ASC.
    let tied = view.search_bm25("python", 10, None);
    assert_eq!(tied.len(), 2);
    assert_eq!(tied[0].doc_id, 3);
    assert_eq!(tied[1].doc_id, 4);
    assert_eq!(tied[0].score, tied[1].score);
}

#[test]
fn live_fulltext_supports_mutations_visibility_filtering_flush_and_multi_segment_bm25() {
    let live = LiveFullText::new();
    live.insert(0, "fast zero copy rust search engine");
    live.insert(1, "rust search engine");
    live.insert(2, "deleted rust search engine");

    // Visibility filter hides tombstoned doc 2.
    let is_live = |id: u32| id != 2;
    assert_eq!(live.match_all_filtered("rust search", is_live), vec![0, 1]);
    assert_eq!(
        live.match_phrase_filtered("search engine", is_live),
        vec![0, 1]
    );
    assert_eq!(
        live.match_phrase_filtered("fast engine", is_live),
        Vec::<u32>::new()
    );

    // Shorter doc 1 ranks above doc 0 for "rust search".
    let live_hits = live.search_bm25("rust search", 5, is_live);
    assert_eq!(
        live_hits.iter().map(|h| h.doc_id).collect::<Vec<_>>(),
        vec![1, 0]
    );

    // O(N) flush remapping live docs [0->0, 1->1, 2->None] produces exact FullTextView.
    let flushed = live
        .flush_to_bytes(|id| if id == 2 { None } else { Some(id) }, 2)
        .unwrap();
    let view = FullTextView::parse(&flushed).unwrap();
    assert_eq!(view.doc_count(), 2);
    assert_eq!(view.match_phrase("rust search engine"), vec![0, 1]);
    assert_eq!(view.match_phrase("zero copy rust"), vec![0]);
    assert_eq!(view.match_all("rust search"), vec![0, 1]);

    // Multi-segment BM25 combining `view` (docs 0..2) + a second `LiveFullText` (global doc 2).
    let live2 = LiveFullText::new();
    live2.insert(0, "rust rust rust search");

    let stats = Bm25Stats {
        total_docs: u64::from(view.doc_count()) + 1,
        total_tokens: view.total_tokens() + live2.total_tokens(),
    };
    let multi_hits = score_multi_segment_bm25("rust search", stats, 10, |term, out| {
        if let Some(tid) = view.find_term(term) {
            view.for_each_posting(tid, |p| {
                out.push(SegmentTermPostings {
                    doc_id: u64::from(p.doc_id),
                    tf: p.tf,
                    doc_len: view.doc_len(p.doc_id),
                });
            });
        }
        live2.for_each_live_posting(term, |_| true, |lid, tf, dl| {
            out.push(SegmentTermPostings {
                doc_id: 2 + u64::from(lid),
                tf,
                doc_len: dl,
            });
        });
    });
    assert_eq!(
        multi_hits.iter().map(|h| h.doc_id).collect::<Vec<_>>(),
        vec![2, 1, 0]
    );
}
