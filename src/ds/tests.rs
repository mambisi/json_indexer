use std::hash::{Hash, Hasher};

use super::{FlatMap, FlatSet, MaxHeap, MinHeap};

/// Key whose `Hash` always returns the same constant to stress linear-probing collision chains
/// and backward-shift deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct CollidingKey(u32);

impl Hash for CollidingKey {
    fn hash<H: Hasher>(&self, state: &mut H) {
        state.write_u32(42);
    }
}

#[test]
fn flat_map_borrow_entry_growth_and_remove_work() {
    let mut map: FlatMap<String, usize> = FlatMap::new();
    assert!(map.is_empty());
    assert_eq!(map.get("missing"), None);

    assert_eq!(map.insert("alpha".to_string(), 1), None);
    assert_eq!(map.insert("beta".to_string(), 2), None);
    assert_eq!(map.insert("alpha".to_string(), 10), Some(1));

    // Borrow<&str> lookup without allocating a String.
    assert_eq!(map.get("alpha"), Some(&10));
    assert_eq!(map.get("beta"), Some(&2));
    assert!(map.contains_key("beta"));
    assert!(!map.contains_key("gamma"));

    *map.get_mut("beta").unwrap() = 20;
    assert_eq!(map.get("beta"), Some(&20));

    // Entry API: or_insert, or_insert_with, and_modify, or_default.
    *map.entry("gamma".to_string()).or_insert_with(|| 30) += 5;
    assert_eq!(map.get("gamma"), Some(&35));
    map.entry("gamma".to_string())
        .and_modify(|v| *v += 1)
        .or_insert(0);
    assert_eq!(map.get("gamma"), Some(&36));
    assert_eq!(*map.entry("delta".to_string()).or_default(), 0);
    assert_eq!(map.len(), 4);

    // Removal + re-insertion.
    assert_eq!(map.remove("beta"), Some(20));
    assert_eq!(map.remove("beta"), None);
    assert_eq!(map.len(), 3);
    assert_eq!(map.get("alpha"), Some(&10));
    assert_eq!(map.get("gamma"), Some(&36));

    // Growth & rehash across 10,000 keys.
    let mut big: FlatMap<u64, u64> = FlatMap::with_capacity(4);
    for i in 0..10_000u64 {
        assert_eq!(big.insert(i, i * 3), None);
    }
    assert_eq!(big.len(), 10_000);
    for i in 0..10_000u64 {
        assert_eq!(big.get(&i), Some(&(i * 3)));
    }
    // Remove every even key and verify all odd keys remain reachable.
    for i in (0..10_000u64).step_by(2) {
        assert_eq!(big.remove(&i), Some(i * 3));
    }
    assert_eq!(big.len(), 5_000);
    for i in 0..10_000u64 {
        if i.is_multiple_of(2) {
            assert_eq!(big.get(&i), None);
        } else {
            assert_eq!(big.get(&i), Some(&(i * 3)));
        }
    }

    let mut pairs: Vec<(u64, u64)> = big.into_iter().collect();
    pairs.sort_unstable();
    assert_eq!(pairs.len(), 5_000);
    assert_eq!(pairs[0], (1, 3));
    assert_eq!(pairs[4_999], (9_999, 29_997));
}

#[test]
fn flat_map_handles_heavy_hash_collisions_and_backward_shift_removal() {
    let mut map: FlatMap<CollidingKey, u32> = FlatMap::new();
    for i in 0..64 {
        assert_eq!(map.insert(CollidingKey(i), i * 10), None);
    }
    for i in (0..64).step_by(3) {
        assert_eq!(map.remove(&CollidingKey(i)), Some(i * 10));
    }
    for i in 0..64u32 {
        if i.is_multiple_of(3) {
            assert_eq!(map.get(&CollidingKey(i)), None);
        } else {
            assert_eq!(map.get(&CollidingKey(i)), Some(&(i * 10)));
        }
    }
    map.clear();
    assert!(map.is_empty());
    assert_eq!(map.get(&CollidingKey(1)), None);
}

#[test]
fn flat_set_deduplicates_and_supports_borrowed_queries() {
    let mut set: FlatSet<String> = FlatSet::new();
    assert!(set.insert("action".to_string()));
    assert!(!set.insert("action".to_string()));
    assert!(set.insert("drama".to_string()));
    assert_eq!(set.len(), 2);
    assert!(set.contains("action"));
    assert!(!set.contains("comedy"));
    assert!(set.remove("action"));
    assert!(!set.contains("action"));
    assert_eq!(set.len(), 1);

    let collected: Vec<String> = set.into_iter().collect();
    assert_eq!(collected, vec!["drama".to_string()]);
}

#[test]
fn min_heap_and_max_heap_extract_10000_items_in_exact_order() {
    let mut min_h = MinHeap::with_capacity(10_000);
    let mut max_h = MaxHeap::with_capacity(10_000);

    // Deterministic pseudo-random sequence via LCG.
    let mut x = 0x1234_5678_9abc_def0u64;
    let mut expected = Vec::with_capacity(10_000);
    for _ in 0..10_000 {
        x = x
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        let v = (x >> 32) as u32;
        expected.push(v);
        min_h.push(v);
        max_h.push(v);
    }

    expected.sort_unstable();
    assert_eq!(min_h.peek(), Some(&expected[0]));
    assert_eq!(max_h.peek(), Some(&expected[expected.len() - 1]));

    let min_out = min_h.into_sorted_vec();
    assert_eq!(min_out, expected);

    let mut max_out = Vec::with_capacity(10_000);
    while let Some(v) = max_h.pop() {
        max_out.push(v);
    }
    expected.reverse();
    assert_eq!(max_out, expected);
}
