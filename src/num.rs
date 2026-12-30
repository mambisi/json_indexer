//! Shared numeric encoding and lossless cross-type comparison primitives.
//!
//! This module is the single source of truth for numeric ordering across the SSTable format,
//! in-memory SkipList `MemTable`, and query/sort engine:
//!
//! - **Order-preserving IEEE-754 float encoding ([`encode_f64`] / [`decode_f64`])**: bijectively
//!   maps `f64` values onto `u64` keys whose standard unsigned integer ordering matches mathematical
//!   numeric order across negative infinity, finite negatives, canonicalized zero (`-0.0 == +0.0`),
//!   finite positives, positive infinity, and canonicalized `NaN` (sorted last).
//! - **Lossless `i64` vs `f64` comparison ([`cmp_int_float`])**: compares signed 64-bit integers
//!   against double-precision floats without ever rounding `i64` to `f64`, preserving exact
//!   ordering above `2^53` (where `f64` loses 1-ULP integer precision).
//! - **Unified numeric sort key ([`NumberKey`] / [`TotalNumber`])**: total ordering over mixed
//!   `Int(i64)` and `Float(f64)` values for sorting, aggregations, and keyset cursors.

use std::cmp::Ordering;

/// Encodes an IEEE-754 `f64` into an **order-preserving sortable `u64`**.
///
/// # How IEEE-754 Order-Preserving Bit Flipping Works
///
/// IEEE-754 binary64 stores `(sign: 1 bit, exponent: 11 bits, mantissa: 52 bits)` in sign-magnitude
/// representation rather than two's complement:
/// - **Positive numbers** (`sign == 0`) already sort in ascending order when interpreted as `u64`,
///   so flipping only the sign bit (`bits ^ (1 << 63)`) places them in the upper half
///   `0x8000_0000_0000_0000..=0xFFFF_FFFF_FFFF_FFFF` (`+0.0 < ... < +inf < NaN`).
/// - **Negative numbers** (`sign == 1`) have magnitude bits in *reverse* order (more negative has
///   larger raw bits). Bitwise-inverting all 64 bits (`!bits`) clears the sign bit and reverses
///   the magnitude, placing them in the lower half `0x0000_0000_0000_0000..0x8000_0000_0000_0000`
///   (`-inf < -max < ... < -min_subnormal < +0.0`).
/// - **`-0.0`** is canonicalized to `+0.0` so `-0.0` and `+0.0` encode to the identical key
///   (`0x8000_0000_0000_0000`) and compare equal.
/// - **`NaN`** (any payload/sign) is canonicalized to quiet positive `f64::NAN`, sorting strictly
///   after `+inf` so it never pollutes finite or infinite range queries.
#[inline]
pub fn encode_f64(v: f64) -> u64 {
    let canonical = if v == 0.0 {
        0.0_f64
    } else if v.is_nan() {
        f64::NAN
    } else {
        v
    };
    let bits = canonical.to_bits();
    if (bits >> 63) != 0 {
        !bits
    } else {
        bits ^ (1u64 << 63)
    }
}

/// Decodes an order-preserving `u64` produced by [`encode_f64`] back into an `f64`.
///
/// For all finite and infinite values (other than `-0.0`, which canonicalizes to `+0.0`),
/// `decode_f64(encode_f64(v)).to_bits() == v.to_bits()`.
#[inline]
pub fn decode_f64(u: u64) -> f64 {
    let bits = if (u >> 63) != 0 {
        u ^ (1u64 << 63)
    } else {
        !u
    };
    f64::from_bits(bits)
}

/// Compares a signed 64-bit integer `i` against an IEEE-754 `f64` `f` with **exact mathematical
/// precision** (never rounding `i` through `f64`).
///
/// Above `2^53` (`9_007_199_254_740_992`), `f64` can no longer represent every consecutive `i64`.
/// Instead of casting `i as f64` (which silently equates `2^53` and `2^53 + 1`), this function
/// handles `NaN` (ordered after `+inf`, matching [`encode_f64`]), infinities, and out-of-range
/// floats (`< -2^63` or `>= 2^63`), then splits any in-range finite `f` into its exact integer
/// truncation (`f.trunc() as i128`) and fractional part (`f.fract()`).
#[inline]
pub fn cmp_int_float(i: i64, f: f64) -> Ordering {
    if f.is_nan() {
        return Ordering::Less;
    }
    if f.is_infinite() {
        return if f.is_sign_positive() {
            Ordering::Less
        } else {
            Ordering::Greater
        };
    }
    const MIN_I64_F64: f64 = -9_223_372_036_854_775_808.0; // -2^63 (exact in f64)
    const TWO_POW_63: f64 = 9_223_372_036_854_775_808.0; // +2^63 (exact in f64)
    if f < MIN_I64_F64 {
        return Ordering::Greater;
    }
    if f >= TWO_POW_63 {
        return Ordering::Less;
    }
    let trunc = f.trunc() as i128;
    let frac = f.fract();
    match (i as i128).cmp(&trunc) {
        Ordering::Less => Ordering::Less,
        Ordering::Greater => Ordering::Greater,
        Ordering::Equal => {
            if frac > 0.0 {
                Ordering::Less
            } else if frac < 0.0 {
                Ordering::Greater
            } else {
                Ordering::Equal
            }
        }
    }
}

/// A typed numeric value (`Int(i64)` or `Float(f64)`) supporting lossless total ordering across
/// mixed integer and floating-point values.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum NumberKey {
    /// Exact 64-bit signed integer.
    Int(i64),
    /// IEEE-754 double-precision floating-point number.
    Float(f64),
}

#[allow(dead_code)]
impl NumberKey {
    /// Compares two [`NumberKey`] values under a strict mathematical total order consistent with
    /// [`encode_f64`] and [`cmp_int_float`]:
    /// - `-0.0` equals `+0.0` and `Int(0)`.
    /// - `Int(a)` vs `Int(b)` compares exact `i64` values with zero precision loss.
    /// - `Int(i)` vs `Float(f)` uses [`cmp_int_float`].
    /// - `NaN` sorts strictly after `+inf` and compares equal to `NaN`.
    #[inline]
    pub fn cmp_total(&self, other: &Self) -> Ordering {
        match (*self, *other) {
            (Self::Int(a), Self::Int(b)) => a.cmp(&b),
            (Self::Int(a), Self::Float(b)) => cmp_int_float(a, b),
            (Self::Float(a), Self::Int(b)) => cmp_int_float(b, a).reverse(),
            (Self::Float(a), Self::Float(b)) => encode_f64(a).cmp(&encode_f64(b)),
        }
    }

    /// Returns `true` if `self` and `other` compare equal under [`Self::cmp_total`].
    #[inline]
    pub fn eq_total(&self, other: &Self) -> bool {
        self.cmp_total(other) == Ordering::Equal
    }

    /// Converts this numeric key into an `f64` (used for floating-point statistics such as `avg`).
    #[inline]
    pub fn as_f64(self) -> f64 {
        match self {
            Self::Int(i) => i as f64,
            Self::Float(f) => f,
        }
    }
}

impl From<i64> for NumberKey {
    #[inline]
    fn from(v: i64) -> Self {
        Self::Int(v)
    }
}

impl From<f64> for NumberKey {
    #[inline]
    fn from(v: f64) -> Self {
        Self::Float(v)
    }
}

/// Newtype wrapper around [`NumberKey`] implementing standard [`Eq`] and [`Ord`] via
/// [`NumberKey::cmp_total`], suitable for sorting, `BTreeMap` keys, and heap structures.
#[allow(dead_code)]
#[derive(Debug, Clone, Copy)]
pub struct TotalNumber(pub NumberKey);

impl PartialEq for TotalNumber {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_total(&other.0)
    }
}

impl Eq for TotalNumber {}

impl PartialOrd for TotalNumber {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for TotalNumber {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.0.cmp_total(&other.0)
    }
}

impl From<NumberKey> for TotalNumber {
    #[inline]
    fn from(k: NumberKey) -> Self {
        Self(k)
    }
}

impl From<i64> for TotalNumber {
    #[inline]
    fn from(v: i64) -> Self {
        Self(NumberKey::Int(v))
    }
}

impl From<f64> for TotalNumber {
    #[inline]
    fn from(v: f64) -> Self {
        Self(NumberKey::Float(v))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_decode_f64_preserves_total_order_and_roundtrips() {
        let ordered = [
            f64::NEG_INFINITY,
            f64::MIN,
            -1e100,
            -1.0,
            -f64::MIN_POSITIVE,
            -f64::from_bits(1),
            0.0,
            f64::from_bits(1),
            f64::MIN_POSITIVE,
            1.0,
            1e100,
            f64::MAX,
            f64::INFINITY,
            f64::NAN,
        ];

        assert_eq!(encode_f64(-0.0), encode_f64(0.0));
        assert_eq!(encode_f64(-f64::NAN), encode_f64(f64::NAN));

        let mut prev = None;
        for &v in &ordered {
            let enc = encode_f64(v);
            if let Some(p) = prev {
                assert!(p < enc, "expected {p:#x} < {enc:#x} for {v}");
            }
            prev = Some(enc);

            let dec = decode_f64(enc);
            if v.is_nan() {
                assert!(dec.is_nan());
            } else {
                assert_eq!(dec.to_bits(), v.to_bits());
            }
        }
    }

    #[test]
    fn cmp_int_float_is_exact_above_two_pow_53_and_at_boundaries() {
        let a: i64 = 9_007_199_254_740_992; // 2^53 (exact in f64)
        let b: i64 = 9_007_199_254_740_993; // 2^53 + 1 (not exact in f64)
        assert_eq!(cmp_int_float(a, a as f64), Ordering::Equal);
        assert_eq!(cmp_int_float(b, a as f64), Ordering::Greater);
        assert_eq!(cmp_int_float(a - 1, a as f64), Ordering::Less);

        // Fractional values around zero and negatives.
        assert_eq!(cmp_int_float(0, -0.0), Ordering::Equal);
        assert_eq!(cmp_int_float(0, 0.5), Ordering::Less);
        assert_eq!(cmp_int_float(0, -0.5), Ordering::Greater);
        assert_eq!(cmp_int_float(-1, -1.5), Ordering::Greater);
        assert_eq!(cmp_int_float(-2, -1.5), Ordering::Less);

        // Extreme boundaries: i64::MIN, i64::MAX, +-2^63, +-inf, NaN.
        assert_eq!(cmp_int_float(i64::MIN, -9_223_372_036_854_775_808.0), Ordering::Equal);
        assert_eq!(cmp_int_float(i64::MIN, -1e20), Ordering::Greater);
        assert_eq!(cmp_int_float(i64::MAX, 9_223_372_036_854_775_808.0), Ordering::Less);
        assert_eq!(cmp_int_float(i64::MAX, 1e20), Ordering::Less);
        assert_eq!(cmp_int_float(0, f64::NEG_INFINITY), Ordering::Greater);
        assert_eq!(cmp_int_float(0, f64::INFINITY), Ordering::Less);
        assert_eq!(cmp_int_float(i64::MAX, f64::NAN), Ordering::Less);
    }

    #[test]
    fn number_key_and_total_number_sort_mixed_values_losslessly() {
        let mut vals = [
            TotalNumber::from(f64::NAN),
            TotalNumber::from(9_007_199_254_740_993_i64),
            TotalNumber::from(9_007_199_254_740_992.0_f64),
            TotalNumber::from(9_007_199_254_740_991_i64),
            TotalNumber::from(-0.5_f64),
            TotalNumber::from(0_i64),
            TotalNumber::from(f64::NEG_INFINITY),
            TotalNumber::from(i64::MIN),
            TotalNumber::from(i64::MAX),
            TotalNumber::from(f64::INFINITY),
        ];
        vals.sort();

        assert_eq!(vals[0].0.as_f64(), f64::NEG_INFINITY);
        assert_eq!(vals[1], TotalNumber::from(i64::MIN));
        assert_eq!(vals[2], TotalNumber::from(-0.5_f64));
        assert_eq!(vals[3], TotalNumber::from(0_i64));
        assert_eq!(vals[4], TotalNumber::from(9_007_199_254_740_991_i64));
        assert_eq!(vals[5], TotalNumber::from(9_007_199_254_740_992_i64));
        assert_eq!(vals[6], TotalNumber::from(9_007_199_254_740_993_i64));
        assert_eq!(vals[7], TotalNumber::from(i64::MAX));
        assert_eq!(vals[8].0.as_f64(), f64::INFINITY);
        assert!(vals[9].0.as_f64().is_nan());
    }
}
