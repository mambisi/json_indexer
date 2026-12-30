/// Byte offsets in JSON errors refer to the original UTF-8 input.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    /// The document is invalid, an indexed number is out of range or a bulk ID is absent.
    Json {
        /// Zero-based byte offset in the input.
        offset: usize,
        /// What the parser expected at that position.
        reason: &'static str,
    },
    /// An index path is malformed or was specified twice.
    InvalidPath(String),
    /// The query names a path outside the index schema.
    UnknownField(String),
    /// A requested collection is absent from the store.
    UnknownIndex(String),
    /// The operand or pattern is invalid for this operation.
    InvalidQuery(&'static str),
    /// An aggregate exceeded the finite floating-point range.
    NumericOverflow,
    /// A row count or byte offset cannot fit in 32 bits.
    TooLarge,
    /// The requested worker or shard count is outside 1 through 256.
    InvalidWorkers,
    /// A writer panicked while holding an exclusive shard lock.
    Poisoned,
    /// A worker could not start or did not finish normally.
    WorkerFailed,
    /// The cached index failed format, integrity or ordering checks.
    InvalidSnapshot,
    /// File access failed. The kind and system message are preserved.
    Io(std::io::ErrorKind, String),
}
impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Json { offset, reason } => write!(f, "JSON byte {offset}: {reason}"),
            Self::InvalidPath(p) => write!(f, "Invalid or duplicate field {p:?}"),
            Self::UnknownIndex(name) => write!(f, "Unknown index {name:?}"),
            Self::UnknownField(p) => write!(f, "Unindexed field {p:?}"),
            Self::InvalidQuery(reason) => f.write_str(reason),
            Self::NumericOverflow => f.write_str("Numeric aggregate overflow"),
            Self::TooLarge => f.write_str("Input or row count exceeds the 32-bit index limit"),
            Self::InvalidWorkers => f.write_str("Choose between 1 and 256 workers or shards"),
            Self::Poisoned => f.write_str("A writer panicked while holding a shard"),
            Self::InvalidSnapshot => f.write_str("Invalid or incompatible index snapshot"),
            Self::Io(_, message) => f.write_str(message),
            Self::WorkerFailed => f.write_str("Could not run a build worker"),
        }
    }
}
impl std::error::Error for Error {}

impl Error {
    /// Corresponding I/O category, for callers handling snapshot files.
    pub fn kind(&self) -> std::io::ErrorKind {
        use std::io::ErrorKind;
        match self {
            Self::Io(kind, _) => *kind,
            Self::InvalidWorkers
            | Self::InvalidQuery(_)
            | Self::InvalidPath(_)
            | Self::UnknownIndex(_)
            | Self::UnknownField(_) => ErrorKind::InvalidInput,
            Self::WorkerFailed | Self::Poisoned => ErrorKind::Other,
            _ => ErrorKind::InvalidData,
        }
    }
}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        if let Some(inner) = e.get_ref().and_then(|inner| inner.downcast_ref::<Self>()) {
            return inner.clone();
        }
        Self::Io(e.kind(), e.to_string())
    }
}

/// A fallible index operation.
pub type Result<T> = std::result::Result<T, Error>;
