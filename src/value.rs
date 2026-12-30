use std::cmp::Ordering;

/// A query operand or a borrowed indexed field. Integers retain all 64 bits.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Value<'a> {
    /// Explicit JSON null. Missing fields are excluded from comparisons.
    Null,
    /// A JSON boolean. False sorts before true.
    Bool(bool),
    /// An exact signed integer.
    Int(i64),
    /// An exact unsigned integer.
    UInt(u64),
    /// A finite floating-point number, compared numerically with integers.
    Float(f64),
    /// Decoded text, compared in case-sensitive UTF-8 byte order.
    Text(&'a str),
}

macro_rules! convert {
    ($variant:ident: $($ty:ty),+) => {$(
        impl From<$ty> for Value<'_> {
            fn from(v: $ty) -> Self { Self::$variant(v.into()) }
        }
    )+};
}
convert!(Int: i8, i16, i32, i64);
convert!(UInt: u8, u16, u32, u64);
convert!(Float: f32, f64);
convert!(Bool: bool);

impl<'a> From<&'a str> for Value<'a> {
    fn from(v: &'a str) -> Self {
        Self::Text(v)
    }
}

impl<'a> From<&'a String> for Value<'a> {
    fn from(v: &'a String) -> Self {
        Self::Text(v)
    }
}

impl From<usize> for Value<'_> {
    fn from(v: usize) -> Self {
        Self::UInt(v as u64)
    }
}

impl<'a, T: Copy + Into<Value<'a>>> From<&T> for Value<'a> {
    fn from(v: &T) -> Self {
        (*v).into()
    }
}

// Never round an integer through f64. All supported integers fit exactly in i128.
// For floats outside this interval the saturating cast still preserves the order.
fn int_float(i: i128, f: f64) -> Ordering {
    i.cmp(&(f as i128))
        .then_with(|| 0.0_f64.partial_cmp(&f.fract()).unwrap())
}

impl Value<'_> {
    pub(crate) fn kind(self) -> u8 {
        match self {
            Self::Null => 0,
            Self::Bool(_) => 1,
            Self::Text(_) => 3,
            _ => 2,
        }
    }

    #[inline]
    pub(crate) fn compare(self, rhs: Value<'_>) -> Ordering {
        use Value::*;
        match (self, rhs) {
            (Text(a), Text(b)) => a.cmp(b),
            (Int(a), Int(b)) => a.cmp(&b),
            (UInt(a), UInt(b)) => a.cmp(&b),
            (Int(a), UInt(b)) => (a as i128).cmp(&(b as i128)),
            (UInt(a), Int(b)) => (a as i128).cmp(&(b as i128)),
            (Float(a), Float(b)) => a.partial_cmp(&b).unwrap(),
            (Int(a), Float(b)) => int_float(a.into(), b),
            (UInt(a), Float(b)) => int_float(a.into(), b),
            (Float(a), Int(b)) => int_float(b.into(), a).reverse(),
            (Float(a), UInt(b)) => int_float(b.into(), a).reverse(),
            (Bool(a), Bool(b)) => a.cmp(&b),
            _ => self.kind().cmp(&rhs.kind()),
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Span {
    pub start: u32,
    pub len: u32,
}

impl Span {
    pub fn new(start: usize, len: usize) -> Self {
        Self {
            start: start as u32,
            len: len as u32,
        }
    }
    pub fn get(self, text: &str) -> &str {
        let start = self.start as usize;
        &text[start..start + self.len as usize]
    }
}

// One slot per row per field. Plain strings point into their original document.
// Only escaped strings need a separate decoded representation.
#[derive(Clone, Debug)]
pub(crate) struct Array {
    pub raw: Span,
    pub items: Vec<Cell>,
}

#[derive(Default, Debug, Clone)]
pub(crate) enum Cell {
    #[default]
    Missing,
    Object(Span),
    // Only staged ingestion holds individual members. Once postings are
    // linked a live array needs just a span into the original document.
    Pending(Box<Array>),
    Array(Span),
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Text(Span, u32),
    #[allow(
        clippy::box_collection,
        reason = "Keep the common unescaped cell at 16 bytes"
    )]
    Decoded(Box<String>),
}

impl Cell {
    pub fn scalar(&self) -> bool {
        !matches!(
            self,
            Self::Missing | Self::Array(_) | Self::Object(_) | Self::Pending(_)
        )
    }

    // The four-byte prefix fits in the unused space of a scalar cell.
    #[inline]
    pub fn sort_key(&self, rows: &super::Rows, r: u32) -> Option<(u8, u32)> {
        if let Self::Text(_, prefix) = self {
            return Some((3, *prefix));
        }
        let value = self.read(rows, r)?;
        Some((value.kind(), value.hint()))
    }

    #[inline]
    pub fn read<'a>(&'a self, rows: &'a super::Rows, row: u32) -> Option<Value<'a>> {
        Some(match self {
            Self::Missing | Self::Object(_) | Self::Pending(_) | Self::Array(_) => return None,
            Self::Null => Value::Null,
            Self::Bool(x) => Value::Bool(*x),
            Self::Int(x) => Value::Int(*x),
            Self::UInt(x) => Value::UInt(*x),
            Self::Float(x) => Value::Float(*x),
            Self::Text(span, _) => Value::Text(span.get(rows.raw(row))),
            Self::Decoded(s) => Value::Text(s),
        })
    }
}

// An order-preserving hint, never a substitute for equality. Null and booleans
// fit below negative infinity. Numbers use the upper bits of sortable IEEE 754
// encoding and strings use a big-endian prefix. Ties use the original values.
impl Value<'_> {
    #[inline]
    pub(crate) fn hint(self) -> u32 {
        let n = match self {
            Self::Null => return 0,
            Self::Bool(b) => return 1 + u32::from(b),
            Self::Text(s) => return text_hint(s, 0),
            Self::Int(i) => i as f64,
            Self::UInt(i) => i as f64,
            Self::Float(f) => f,
        };
        let bits = if n == 0.0 { 0 } else { n.to_bits() };
        let ordered = if n < 0.0 { !bits } else { bits ^ (1 << 63) };
        (ordered >> 33) as u32
    }
}

#[inline]
pub(crate) fn text_hint(text: &str, pad: u8) -> u32 {
    (first_word(text.as_bytes(), pad) >> 1) | (1 << 31)
}

#[inline]
pub(crate) fn first_word(text: &[u8], pad: u8) -> u32 {
    if let Some(first) = text.first_chunk::<4>() {
        return u32::from_be_bytes(*first);
    }
    let mut bytes = [pad; 4];
    bytes[..text.len()].copy_from_slice(text);
    u32::from_be_bytes(bytes)
}

// Owned scalar keys survive releasing a read guard. Only finite floats may
// enter this type, and mixed integer/float comparisons retain integer precision.
#[derive(Clone, Debug)]
pub(crate) enum Key {
    Null,
    Bool(bool),
    Int(i64),
    UInt(u64),
    Float(f64),
    Text(Box<str>),
}
impl Key {
    pub fn own(value: Value<'_>) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Bool(v) => Self::Bool(v),
            Value::Int(v) => Self::Int(v),
            Value::UInt(v) => Self::UInt(v),
            Value::Float(v) => Self::Float(v),
            Value::Text(v) => Self::Text(v.into()),
        }
    }
    pub fn value(&self) -> Value<'_> {
        match self {
            Self::Null => Value::Null,
            Self::Bool(v) => Value::Bool(*v),
            Self::Int(v) => Value::Int(*v),
            Self::UInt(v) => Value::UInt(*v),
            Self::Float(v) => Value::Float(*v),
            Self::Text(v) => Value::Text(v),
        }
    }
}
impl PartialEq for Key {
    fn eq(&self, rhs: &Self) -> bool {
        self.cmp(rhs).is_eq()
    }
}
impl Eq for Key {}
impl Ord for Key {
    fn cmp(&self, rhs: &Self) -> Ordering {
        self.value().compare(rhs.value())
    }
}
impl PartialOrd for Key {
    fn partial_cmp(&self, rhs: &Self) -> Option<Ordering> {
        Some(self.cmp(rhs))
    }
}
