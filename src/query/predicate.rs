use super::{Error, Index, Query, Result, Value};
use crate::{Cell, glob::Glob, value::Key};
use std::ops::Range;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Predicate on one indexed path. Comparisons are restricted to one JSON type.
pub enum Op {
    /// Equal to the operand.
    Eq,
    /// Present and unequal, including values of other JSON types.
    Ne,
    /// The field is present, including null and containers. Operand ignored.
    Exists,
    /// The path is absent. Operand ignored.
    IsMissing,
    /// The field is explicitly null. Operand ignored.
    IsNull,
    /// Text contains the literal operand.
    Contains,
    /// Glob match after applying Unicode lowercase to each character.
    ILike,
    /// An array contains the scalar operand at its top level.
    ArrayContains,
    /// Less than the operand.
    Lt,
    /// Less than or equal to the operand.
    Le,
    /// Greater than the operand.
    Gt,
    /// Greater than or equal to the operand.
    Ge,
    /// Text begins with the literal operand.
    Prefix,
    /// Text matches the entire glob pattern with *, ?, and character classes.
    Like,
}

#[inline]
pub(super) fn interval(index: &Index, column: usize, op: Op, x: Value<'_>) -> Range<usize> {
    let c = &index.columns[column];
    let order = &c.order;
    let text = |r| crate::order::text_bytes(&index.rows, &c.cells, r);
    let hint = order.hint(x);
    // A text hint can collide only with another text hint. Compare
    // already validated slices directly, including decoded escapes.
    let cmp = |r| match x {
        Value::Text(s) => text(r).cmp(s.as_bytes()),
        _ => c.value(&index.rows, r).compare(x),
    };
    let lower = || order.bound(hint, |r| cmp(r).is_lt());
    let upper = || order.bound(hint, |r| !cmp(r).is_gt());
    let kind = order.kind_range(x.kind());
    match op {
        Op::Eq => order.interval(lower(), hint, |r| !cmp(r).is_gt()),
        Op::Le => kind.start..upper(),
        Op::Lt => kind.start..lower(),
        Op::Gt => upper()..kind.end,
        Op::Ge => lower()..kind.end,
        Op::Prefix => {
            let Value::Text(prefix) = x else {
                unreachable!()
            };
            if prefix.is_empty() {
                return kind;
            }
            if let [byte] = prefix.as_bytes()
                && let Some(range) = order.first_byte(*byte)
            {
                return range;
            }
            order.interval(lower(), order.prefix_end(prefix), |r| {
                let bytes = text(r);
                &bytes[..bytes.len().min(prefix.len())] <= prefix.as_bytes()
            })
        }
        _ => unreachable!("only scalar intervals have bounds"),
    }
}

// The base test always rejects absent paths. Keeping the two negations
// distinct lets us form the scalar complement and the missing set separately.
pub(super) struct Filter<'q> {
    pub column: usize,
    pub test: Test<'q>,
    pub exclude: bool,
    pub negated: bool,
}

pub(super) enum Test<'q> {
    Scalar(Op, Value<'q>),
    Present,
    Set(Box<[Value<'q>]>),
    Array(Box<[Key]>),
    Glob(&'q str, Glob),
    Search(Search<'q>, u64),
    Words(crate::inverted::Words),
}

pub(super) enum Search<'q> {
    Literal(&'q str),
    Folded(Glob),
}

fn finite(v: Value<'_>) -> Result<()> {
    if matches!(v,Value::Float(x) if !x.is_finite()) {
        Err(Error::InvalidQuery("Expected a finite number"))
    } else {
        Ok(())
    }
}

impl<'q> Filter<'q> {
    #[inline]
    fn new(column: usize, op: Op, value: Value<'q>) -> Result<Self> {
        finite(value)?;
        let test = match op {
            Op::Exists | Op::IsMissing => Test::Present,
            Op::IsNull => Test::Scalar(Op::Eq, Value::Null),
            Op::Ne => Test::Scalar(Op::Eq, value),
            Op::ArrayContains => Test::Array(Box::new([Key::own(value)])),
            Op::Prefix | Op::Like | Op::ILike | Op::Contains => {
                let Value::Text(pattern) = value else {
                    return Err(Error::InvalidQuery("Pattern requires text"));
                };
                match op {
                    Op::Contains if pattern.is_empty() => Test::Scalar(Op::Prefix, value),
                    Op::Contains => Test::Search(
                        Search::Literal(pattern),
                        crate::text::signature(pattern, None),
                    ),
                    Op::ILike => {
                        let folded: String = pattern.chars().flat_map(char::to_lowercase).collect();
                        let g = Glob::compile(&folded)?;
                        let sig = g.signature(None);
                        Test::Search(Search::Folded(g), sig)
                    }
                    Op::Prefix => Test::Scalar(op, value),
                    _ => match pattern.find(['*', '?', '[']) {
                        None => Test::Scalar(Op::Eq, value),
                        Some(i) if &pattern[i..] == "*" => {
                            Test::Scalar(Op::Prefix, Value::Text(&pattern[..i]))
                        }
                        Some(i) => Test::Glob(&pattern[..i], Glob::compile(&pattern[i..])?),
                    },
                }
            }
            _ => Test::Scalar(op, value),
        };
        Ok(Self {
            column,
            test,
            exclude: op == Op::Ne,
            negated: op == Op::IsMissing,
        })
    }

    pub fn complement(&self) -> bool {
        self.exclude != self.negated
    }

    #[inline]
    pub fn is_interval(&self) -> bool {
        !self.exclude && !self.negated && matches!(self.test, Test::Scalar(..))
    }

    #[inline]
    pub fn bounds(&self, index: &Index) -> Range<usize> {
        match self.test {
            Test::Scalar(op, value) => interval(index, self.column, op, value),
            Test::Glob(prefix, _) => interval(index, self.column, Op::Prefix, Value::Text(prefix)),
            _ => unreachable!("not a contiguous scalar predicate"),
        }
    }

    pub fn mapped_signature(&self, map: &[u8]) -> u64 {
        match &self.test {
            Test::Search(Search::Literal(s), _) => crate::text::signature(s, Some(map)),
            Test::Search(Search::Folded(g), _) => g.signature(Some(map)),
            _ => unreachable!("only text filters request a signature"),
        }
    }

    pub fn matches(&self, index: &Index, r: u32) -> bool {
        let c = &index.columns[self.column];
        let cell = &c.cells[r as usize];
        if matches!(cell, Cell::Missing) {
            return self.negated;
        }
        let v = cell.read(&index.rows, r);
        let hit = match &self.test {
            Test::Words(words) => c.inverted(&index.rows).matches(words, r),
            Test::Present => true,
            Test::Array(keys) => {
                matches!(cell, Cell::Array(_))
                    && keys
                        .iter()
                        .all(|k| c.posting(k).is_some_and(|ids| ids.contains(r)))
            }
            Test::Set(set) => v.is_some_and(|x| set.binary_search_by(|y| y.compare(x)).is_ok()),
            Test::Glob(prefix, glob) => match v {
                Some(Value::Text(s)) => s
                    .strip_prefix(prefix)
                    .is_some_and(|tail| glob.matches(tail)),
                _ => false,
            },
            Test::Search(search, _) => match (v, search) {
                (Some(Value::Text(s)), Search::Literal(needle)) => s.contains(needle),
                (Some(Value::Text(s)), Search::Folded(glob)) => glob.matches_folded(s),
                _ => false,
            },
            Test::Scalar(op, x) => v.is_some_and(|v| scalar_matches(v, *op, *x)),
        };
        hit != self.complement()
    }
}

fn scalar_matches(value: Value<'_>, op: Op, operand: Value<'_>) -> bool {
    if value.kind() != operand.kind() {
        return false;
    }
    match op {
        Op::Eq => value.compare(operand).is_eq(),
        Op::Le => value.compare(operand).is_le(),
        Op::Lt => value.compare(operand).is_lt(),
        Op::Ge => value.compare(operand).is_ge(),
        Op::Gt => value.compare(operand).is_gt(),
        Op::Prefix => match (value, operand) {
            (Value::Text(s), Value::Text(prefix)) => s.starts_with(prefix),
            _ => false,
        },
        _ => unreachable!("scalar predicates are normalized at construction"),
    }
}

impl<'a, 'q> Query<'a, 'q> {
    #[inline]
    pub(super) fn push(mut self, filter: Filter<'q>) -> Self {
        if self.or_next && self.current.first.is_some() {
            self.previous.push(std::mem::take(&mut self.current));
        }
        self.or_next = false;
        if self.current.first.is_none() {
            self.current.first = Some(filter);
        } else {
            self.current.rest.push(filter);
        }
        self
    }

    /// Require a predicate in the current AND group.
    #[inline]
    pub fn filter(self, path: &str, op: Op, value: impl Into<Value<'q>>) -> Result<Self> {
        let column = self.scope.at(0).schema.field(path)?;
        Ok(self.push(Filter::new(column, op, value.into())?))
    }

    /// Start a new OR group with the next predicate. Works with every query verb.
    pub fn or(mut self) -> Self {
        self.or_next = true;
        self
    }

    /// Complement a predicate over all live rows, including missing paths.
    pub fn not(self, path: &str, op: Op, value: impl Into<Value<'q>>) -> Result<Self> {
        self.filter(path, op, value)?.negate()
    }

    /// Invert the most recent predicate, including set and array predicates.
    pub fn negate(mut self) -> Result<Self> {
        let f = self
            .current
            .rest
            .last_mut()
            .or(self.current.first.as_mut())
            .ok_or(Error::InvalidQuery("NOT requires a predicate"))?;
        f.negated = !f.negated;
        Ok(self)
    }

    /// Match a present field unequal to this scalar. Missing fields are excluded.
    pub fn ne(self, path: &str, value: impl Into<Value<'q>>) -> Result<Self> {
        self.filter(path, Op::Ne, value)
    }

    /// Test whether a path resolves, including null, arrays and objects.
    pub fn exists(self, path: &str) -> Result<Self> {
        self.filter(path, Op::Exists, Value::Null)
    }

    /// Test whether a path is absent, excluding explicit null.
    pub fn is_missing(self, path: &str) -> Result<Self> {
        self.filter(path, Op::IsMissing, Value::Null)
    }

    /// Match explicit JSON null only.
    pub fn is_null(self, path: &str) -> Result<Self> {
        self.filter(path, Op::IsNull, Value::Null)
    }

    /// Look for a case-sensitive substring in decoded text.
    pub fn contains(self, path: &str, needle: &'q str) -> Result<Self> {
        self.filter(path, Op::Contains, needle)
    }

    /// Match a whole glob after Unicode lowercase expansion of pattern and text.
    pub fn ilike(self, path: &str, pattern: &'q str) -> Result<Self> {
        self.filter(path, Op::ILike, pattern)
    }

    /// Match any of the supplied scalar keys. Numeric equivalents count once.
    pub fn is_in(
        self,
        path: &str,
        values: impl IntoIterator<Item = impl Into<Value<'q>>>,
    ) -> Result<Self> {
        self.set(path, values, false, false)
    }

    /// Match present fields outside the supplied set. An empty set matches all present fields.
    pub fn not_in(
        self,
        path: &str,
        values: impl IntoIterator<Item = impl Into<Value<'q>>>,
    ) -> Result<Self> {
        self.set(path, values, true, false)
    }

    /// Match arrays with this direct scalar element.
    pub fn array_contains(self, path: &str, key: impl Into<Value<'q>>) -> Result<Self> {
        self.filter(path, Op::ArrayContains, key)
    }

    /// Match arrays containing every distinct scalar key. An empty request matches every array.
    pub fn array_contains_all(
        self,
        path: &str,
        values: impl IntoIterator<Item = impl Into<Value<'q>>>,
    ) -> Result<Self> {
        self.set(path, values, false, true)
    }

    fn set(
        self,
        path: &str,
        values: impl IntoIterator<Item = impl Into<Value<'q>>>,
        exclude: bool,
        array: bool,
    ) -> Result<Self> {
        let column = self.scope.at(0).schema.field(path)?;
        let mut keys: Vec<Value<'q>> = values.into_iter().map(Into::into).collect();
        for &key in &keys {
            finite(key)?;
        }
        keys.sort_unstable_by(|a, b| a.compare(*b));
        keys.dedup_by(|a, b| a.compare(*b).is_eq());
        let test = if array {
            Test::Array(keys.into_iter().map(Key::own).collect())
        } else {
            Test::Set(keys.into_boxed_slice())
        };
        Ok(self.push(Filter {
            column,
            test,
            exclude,
            negated: false,
        }))
    }
}
