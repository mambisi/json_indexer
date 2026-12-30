//! 0-indexed binary heaps ([`MinHeap`] and [`MaxHeap`]) over a flat `Vec<T>`.
//!
//! # Tree-in-Array Indexing and Sift Operations
//!
//! A binary heap stores a complete binary tree contiguously inside a `Vec<T>` with zero pointer
//! overhead:
//! - The root (minimum element in [`MinHeap`], maximum element in [`MaxHeap`]) sits at index `0`.
//! - For any node at index `i`:
//!   - **Left child**: `2 * i + 1`
//!   - **Right child**: `2 * i + 2`
//!   - **Parent** (for `i > 0`): `(i - 1) / 2`
//! - **Sift-up** (`push`): appends the new element at the end of the `Vec` and swaps it upward
//!   with its parent while the heap invariant is violated (`O(log N)`).
//! - **Sift-down** (`pop`): removes the root via `swap_remove(0)` (moving the last leaf to index
//!   `0`) and swaps it downward with its better child until the heap invariant is restored
//!   (`O(log N)`).

/// A 0-indexed binary **min-heap** that always exposes and pops the smallest element first.
#[derive(Debug, Clone)]
pub(crate) struct MinHeap<T> {
    data: Vec<T>,
}

impl<T> Default for MinHeap<T> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<T> MinHeap<T> {
    /// Creates an empty [`MinHeap`].
    #[inline]
    pub(crate) const fn new() -> Self {
        Self { data: Vec::new() }
    }

    /// Creates an empty [`MinHeap`] with pre-allocated capacity for `cap` elements.
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self {
            data: Vec::with_capacity(cap),
        }
    }

    /// Returns the number of elements currently in the heap.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns `true` if the heap contains no elements.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Returns a reference to the smallest element without removing it, or `None` if empty.
    #[inline]
    pub(crate) fn peek(&self) -> Option<&T> {
        self.data.first()
    }

    /// Removes all elements while retaining allocated capacity.
    #[inline]
    pub(crate) fn clear(&mut self) {
        self.data.clear();
    }

    /// Consumes the heap and returns its underlying `Vec<T>` in arbitrary heap order.
    #[inline]
    pub(crate) fn into_vec(self) -> Vec<T> {
        self.data
    }
}

impl<T: Ord> MinHeap<T> {
    /// Pushes `item` onto the heap and restores the min-heap invariant via sift-up (`O(log N)`).
    #[inline]
    pub(crate) fn push(&mut self, item: T) {
        let mut idx = self.data.len();
        self.data.push(item);
        while idx > 0 {
            let parent = (idx - 1) >> 1;
            if self.data[idx] < self.data[parent] {
                self.data.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    /// Removes and returns the smallest element, restoring the min-heap invariant via sift-down
    /// (`O(log N)`).
    #[inline]
    pub(crate) fn pop(&mut self) -> Option<T> {
        if self.data.is_empty() {
            return None;
        }
        let min = self.data.swap_remove(0);
        let len = self.data.len();
        let mut idx = 0usize;
        loop {
            let left = (idx << 1) + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let smallest = if right < len && self.data[right] < self.data[left] {
                right
            } else {
                left
            };
            if self.data[smallest] < self.data[idx] {
                self.data.swap(idx, smallest);
                idx = smallest;
            } else {
                break;
            }
        }
        Some(min)
    }

    /// Consumes the heap and returns all elements in ascending sorted order.
    pub(crate) fn into_sorted_vec(mut self) -> Vec<T> {
        let mut out = Vec::with_capacity(self.data.len());
        while let Some(v) = self.pop() {
            out.push(v);
        }
        out
    }
}

/// A 0-indexed binary **max-heap** that always exposes and pops the largest element first.
#[derive(Debug, Clone)]
pub(crate) struct MaxHeap<T> {
    data: Vec<T>,
}

impl<T> Default for MaxHeap<T> {
    #[inline]
    fn default() -> Self {
        Self::new()
    }
}

impl<T> MaxHeap<T> {
    /// Creates an empty [`MaxHeap`].
    #[inline]
    pub(crate) const fn new() -> Self {
        Self { data: Vec::new() }
    }

    /// Creates an empty [`MaxHeap`] with pre-allocated capacity for `cap` elements.
    #[inline]
    pub(crate) fn with_capacity(cap: usize) -> Self {
        Self {
            data: Vec::with_capacity(cap),
        }
    }

    /// Returns the number of elements currently in the heap.
    #[inline]
    pub(crate) fn len(&self) -> usize {
        self.data.len()
    }

    /// Returns `true` if the heap contains no elements.
    #[inline]
    pub(crate) fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    /// Returns a reference to the largest element without removing it, or `None` if empty.
    #[inline]
    pub(crate) fn peek(&self) -> Option<&T> {
        self.data.first()
    }

    /// Removes all elements while retaining allocated capacity.
    #[inline]
    pub(crate) fn clear(&mut self) {
        self.data.clear();
    }

    /// Consumes the heap and returns its underlying `Vec<T>` in arbitrary heap order.
    #[inline]
    pub(crate) fn into_vec(self) -> Vec<T> {
        self.data
    }
}

impl<T: Ord> MaxHeap<T> {
    /// Pushes `item` onto the heap and restores the max-heap invariant via sift-up (`O(log N)`).
    #[inline]
    pub(crate) fn push(&mut self, item: T) {
        let mut idx = self.data.len();
        self.data.push(item);
        while idx > 0 {
            let parent = (idx - 1) >> 1;
            if self.data[idx] > self.data[parent] {
                self.data.swap(idx, parent);
                idx = parent;
            } else {
                break;
            }
        }
    }

    /// Removes and returns the largest element, restoring the max-heap invariant via sift-down
    /// (`O(log N)`).
    #[inline]
    pub(crate) fn pop(&mut self) -> Option<T> {
        if self.data.is_empty() {
            return None;
        }
        let max = self.data.swap_remove(0);
        let len = self.data.len();
        let mut idx = 0usize;
        loop {
            let left = (idx << 1) + 1;
            if left >= len {
                break;
            }
            let right = left + 1;
            let largest = if right < len && self.data[right] > self.data[left] {
                right
            } else {
                left
            };
            if self.data[largest] > self.data[idx] {
                self.data.swap(idx, largest);
                idx = largest;
            } else {
                break;
            }
        }
        Some(max)
    }
}
