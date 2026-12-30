//! Partition independent mutable slices within the caller's worker budget.
use crate::{Error, Result};

/// The caller processes the first chunk. The starting offset allows a
/// worker to read an aligned slice of immutable metadata. Join every job
/// before returning even when a worker reports an error.
pub(super) fn chunks<T: Send>(
    items: &mut [T],
    workers: usize,
    apply: impl Fn(usize, &mut [T]) -> Result<()> + Sync,
) -> Result<()> {
    if items.is_empty() {
        return Ok(());
    }
    if workers <= 1 || items.len() == 1 {
        return apply(0, items);
    }
    let stride = items.len().div_ceil(workers);
    let mut groups = items.chunks_mut(stride).enumerate();
    let (_, first) = groups.next().unwrap();
    let apply = &apply;
    std::thread::scope(|s| {
        let mut jobs = Vec::new();
        for (i, group) in groups {
            jobs.push(
                std::thread::Builder::new()
                    .spawn_scoped(s, move || apply(i * stride, group))
                    .map_err(|_| Error::WorkerFailed)?,
            );
        }
        let mut status = apply(0, first);
        for job in jobs {
            let result = job.join().unwrap_or(Err(Error::WorkerFailed));
            status = status.and(result);
        }
        status
    })
}
