//! Parallel bulk-build pipeline, adaptive MSB radix sort, and `JIDX0005`
//! extension builders (composite multi-column indexes & full-text inverted
//! indexes) for [`crate::Index`].

mod extensions;
mod pipeline;
mod sort;

pub use self::pipeline::BuildTimings;
pub(crate) use self::extensions::{CompositeSpec, validate_extension_specs};
pub(crate) use self::pipeline::{
    FieldSpec, build_split_string, build_unified_from_owned_docs, validate_field_specs,
};
#[cfg(test)]
pub(crate) use self::sort::par_sort_by;
