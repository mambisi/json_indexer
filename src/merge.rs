//! Merge sorted shards with one head per shard. Internal nodes record
//! the winner of their two children, so advancing one stream needs only
//! a logarithmic number of comparisons, regardless of the result limit.
pub(super) fn merge<T: Copy>(
    compare: impl Fn(&T, &T) -> std::cmp::Ordering,
    mut streams: Vec<impl Iterator<Item = T>>,
    mut send: impl FnMut(T) -> bool,
) {
    let n = streams.len();
    let mut heads = streams.iter_mut().map(Iterator::next).collect::<Vec<_>>();
    let mut winners = vec![0; n * 2];
    for (i, slot) in winners[n..].iter_mut().enumerate() {
        *slot = i;
    }
    let choose = |i: usize, tree: &[usize], heads: &[Option<T>]| {
        let a = tree[2 * i];
        let b = tree[2 * i + 1];
        match (heads[a], heads[b]) {
            (None, _) => b,
            (_, None) => a,
            (Some(x), Some(y)) if compare(&x, &y).is_gt() => b,
            _ => a,
        }
    };
    for i in (1..n).rev() {
        winners[i] = choose(i, &winners, &heads);
    }
    while let Some(c) = heads[winners[1]] {
        if !send(c) {
            break;
        }
        let next = winners[1];
        heads[next] = streams[next].next();
        let mut i = (n + next) / 2;
        while i > 0 {
            winners[i] = choose(i, &winners, &heads);
            i /= 2;
        }
    }
}
