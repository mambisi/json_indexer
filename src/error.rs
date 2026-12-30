//! Structured error types for `json_indexer_v2`.
//!
//! Every fallible public and internal operation across the crate returns [`Result<T>`], backed by
//! the structured [`Error`] enum rather than untyped strings. Callers can match directly on error
//! variants (such as [`Error::InvalidJson`], [`Error::CorruptedChecksum`], [`Error::TypeMismatch`],
//! or [`Error::Io`]) and inspect underlying I/O errors through [`std::error::Error::source`].

use std::fmt;
use std::io;

/// Crate-wide convenience alias for fallible operations returning [`Error`].
pub type Result<T> = std::result::Result<T, Error>;

/// Structured error returned by parsing, indexing, persistence, mutation, and query operations.
#[derive(Debug)]
pub enum Error {
    /// An underlying filesystem or stream I/O failure.
    Io(io::Error),
    /// Malformed RFC 8259 JSON syntax, invalid escape sequence, unpaired UTF-16 surrogate, or
    /// invalid UTF-8 input.
    InvalidJson(String),
    /// Invalid or truncated binary SSTable header, footer, directory, or table layout.
    InvalidFormat(String),
    /// Full-file 64-bit integrity checksum mismatch when opening or parsing an SSTable.
    CorruptedChecksum {
        /// Checksum recorded in the SSTable footer.
        expected: u64,
        /// Checksum computed over the file payload.
        actual: u64,
    },
    /// A document field value did not match the inferred or explicitly declared field type.
    TypeMismatch {
        /// Indexed field path where the conflict occurred.
        field: String,
        /// Document identifier (`0`-based) if known at the time of the error.
        doc_id: Option<u64>,
        /// Expected field type description.
        expected: String,
        /// Actual JSON value kind encountered.
        found: String,
    },
    /// Invalid index schema configuration (e.g. duplicate or malformed field definitions).
    InvalidSchema(String),
    /// Query or operation referenced a field name or identifier that is not indexed.
    UnknownField(String),
    /// Semantically invalid query specification (e.g. invalid cursor, operator/value mismatch, or
    /// incompatible aggregation target).
    InvalidQuery(String),
    /// An internal fixed-capacity limit (such as `u32::MAX` document count or arena capacity) was
    /// exceeded.
    CapacityExceeded(String),
}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "I/O error: {err}"),
            Self::InvalidJson(msg) => write!(f, "invalid JSON: {msg}"),
            Self::InvalidFormat(msg) => write!(f, "invalid SSTable format: {msg}"),
            Self::CorruptedChecksum { expected, actual } => write!(
                f,
                "corrupted SSTable checksum: expected 0x{expected:016x}, got 0x{actual:016x}"
            ),
            Self::TypeMismatch {
                field,
                doc_id,
                expected,
                found,
            } => match doc_id {
                Some(id) => write!(
                    f,
                    "type mismatch on field '{field}' at doc {id}: expected {expected}, found {found}"
                ),
                None => write!(
                    f,
                    "type mismatch on field '{field}': expected {expected}, found {found}"
                ),
            },
            Self::InvalidSchema(msg) => write!(f, "invalid schema: {msg}"),
            Self::UnknownField(field) => write!(f, "unknown field: '{field}'"),
            Self::InvalidQuery(msg) => write!(f, "invalid query: {msg}"),
            Self::CapacityExceeded(msg) => write!(f, "capacity exceeded: {msg}"),
        }
    }
}

impl std::error::Error for Error {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for Error {
    #[inline]
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::error::Error as StdError;

    #[test]
    fn error_display_source_and_io_conversion_work() {
        let io_err: Error = io::Error::new(io::ErrorKind::NotFound, "missing file").into();
        assert!(io_err.to_string().contains("missing file"));
        assert!(io_err.source().is_some());

        let json_err = Error::InvalidJson("unexpected EOF".into());
        assert_eq!(json_err.to_string(), "invalid JSON: unexpected EOF");
        assert!(json_err.source().is_none());

        let fmt_err = Error::InvalidFormat("bad magic".into());
        assert!(fmt_err.to_string().contains("bad magic"));

        let csum_err = Error::CorruptedChecksum {
            expected: 0x0123_4567_89ab_cdef,
            actual: 0xfedc_ba98_7654_3210,
        };
        assert!(csum_err.to_string().contains("0123456789abcdef"));
        assert!(csum_err.to_string().contains("fedcba9876543210"));

        let tm_with_doc = Error::TypeMismatch {
            field: "release_date".into(),
            doc_id: Some(42),
            expected: "Int".into(),
            found: "String".into(),
        };
        assert!(tm_with_doc.to_string().contains("doc 42"));

        let tm_no_doc = Error::TypeMismatch {
            field: "title".into(),
            doc_id: None,
            expected: "String".into(),
            found: "Int".into(),
        };
        assert!(tm_no_doc.to_string().contains("field 'title'"));

        assert!(Error::InvalidSchema("dup".into()).to_string().contains("dup"));
        assert!(Error::UnknownField("foo".into()).to_string().contains("foo"));
        assert!(Error::InvalidQuery("bad op".into()).to_string().contains("bad op"));
        assert!(
            Error::CapacityExceeded("full".into())
                .to_string()
                .contains("full")
        );
    }
}
