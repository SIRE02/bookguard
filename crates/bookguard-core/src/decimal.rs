use std::cmp::Ordering;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::str::FromStr;

use crate::error::BookError;

/// Maximum supported fractional digits for [`Decimal`].
///
/// Bounding scale to 18 guarantees that `10^scale <= 10^18`, so decomposing any
/// `u128` mantissa into integer and fractional parts allows exact, overflow-free
/// comparisons across the entire `u128` domain.
pub const MAX_SCALE: u8 = 18;

/// Exact non-negative base-10 decimal that preserves original fractional scale.
///
/// Two `Decimal` values compare equal (`Eq`, `Ord`, `Hash`) by exact numerical
/// value (`"95000.10" == "95000.1"`), while [`Display`](fmt::Display) preserves
/// the exact parsed scale (`"95000.10"` vs `"95000.1"`) required by Kraken WS v2
/// CRC32 checksum calculation.
#[derive(Debug, Clone, Copy)]
pub struct Decimal {
    mantissa: u128,
    scale: u8,
}

impl Decimal {
    /// Zero with scale `0` (formats as `"0"`).
    pub const ZERO: Self = Self {
        mantissa: 0,
        scale: 0,
    };

    /// Constructs a [`Decimal`] directly from a raw `u128` mantissa and scale.
    pub fn from_parts(mantissa: u128, scale: u8) -> Result<Self, BookError> {
        if scale > MAX_SCALE {
            return Err(BookError::DecimalScaleTooLarge {
                scale: usize::from(scale),
                max_scale: MAX_SCALE,
            });
        }
        Ok(Self { mantissa, scale })
    }

    /// Parses a strict canonical non-negative base-10 decimal string.
    ///
    /// Accepts integers (`"0"`, `"95000"`) and fractional decimals
    /// (`"0.00450"`, `"95000.10"`). Rejects empty strings, whitespace, signs
    /// (`-`, `+`), `NaN`, `Inf`, scientific notation, leading/trailing dots,
    /// multi-leading-zero integer parts (`"00"`, `"01.5"`), excessive scale,
    /// and `u128` overflow.
    ///
    /// Every accepted string round-trips identically through [`Display`](fmt::Display).
    pub fn parse(input: &str) -> Result<Self, BookError> {
        if input.is_empty() {
            return Err(BookError::EmptyDecimal);
        }

        let (int_part, frac_part) = match input.split_once('.') {
            Some((int_s, frac_s)) => {
                if int_s.is_empty() || frac_s.is_empty() || frac_s.contains('.') {
                    return Err(BookError::InvalidDecimal {
                        input: input.to_owned(),
                    });
                }
                (int_s, frac_s)
            }
            None => (input, ""),
        };

        if !int_part.bytes().all(|b| b.is_ascii_digit())
            || !frac_part.bytes().all(|b| b.is_ascii_digit())
        {
            return Err(BookError::InvalidDecimal {
                input: input.to_owned(),
            });
        }

        // Disallow non-canonical leading zeros like "00" or "01.5" so that
        // Display round-trips every accepted string verbatim.
        if int_part.len() > 1 && int_part.starts_with('0') {
            return Err(BookError::InvalidDecimal {
                input: input.to_owned(),
            });
        }

        if frac_part.len() > usize::from(MAX_SCALE) {
            return Err(BookError::DecimalScaleTooLarge {
                scale: frac_part.len(),
                max_scale: MAX_SCALE,
            });
        }

        let mut mantissa: u128 = 0;
        for byte in int_part.bytes().chain(frac_part.bytes()) {
            let digit = u128::from(byte - b'0');
            mantissa = mantissa
                .checked_mul(10)
                .and_then(|v| v.checked_add(digit))
                .ok_or(BookError::DecimalOverflow)?;
        }

        // Safe cast: frac_part.len() <= MAX_SCALE (18) <= u8::MAX.
        let scale = frac_part.len() as u8;
        Ok(Self { mantissa, scale })
    }

    /// Returns the unscaled integer mantissa (`value * 10^scale`).
    #[must_use]
    pub const fn mantissa(self) -> u128 {
        self.mantissa
    }

    /// Returns the number of fractional digits preserved by this value.
    #[must_use]
    pub const fn scale(self) -> u8 {
        self.scale
    }

    /// Returns `true` when the numerical value is zero (regardless of scale).
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.mantissa == 0
    }

    /// Returns `(mantissa, scale)` with trailing fractional zeros stripped.
    /// Zero always normalizes to `(0, 0)`.
    #[must_use]
    pub const fn normalized_parts(self) -> (u128, u8) {
        if self.mantissa == 0 {
            return (0, 0);
        }
        let mut m = self.mantissa;
        let mut s = self.scale;
        while s > 0 && m % 10 == 0 {
            m /= 10;
            s -= 1;
        }
        (m, s)
    }

    /// Exact checked addition preserving `max(self.scale, rhs.scale)`.
    #[must_use]
    pub fn checked_add(self, rhs: Self) -> Option<Self> {
        let target_scale = self.scale.max(rhs.scale);
        let divisor = pow10(target_scale);
        let (int1, rem1) = self.split_scaled(target_scale);
        let (int2, rem2) = rhs.split_scaled(target_scale);

        let rem_sum = rem1 + rem2;
        let (carry, rem_final) = if rem_sum >= divisor {
            (1u128, rem_sum - divisor)
        } else {
            (0u128, rem_sum)
        };

        let int_sum = int1.checked_add(int2)?.checked_add(carry)?;
        let mantissa = int_sum.checked_mul(divisor)?.checked_add(rem_final)?;
        Some(Self {
            mantissa,
            scale: target_scale,
        })
    }

    /// Exact checked subtraction (`self - rhs`) preserving `max(self.scale, rhs.scale)`.
    /// Returns `None` if `self < rhs` or if the rescaled result overflows `u128`.
    #[must_use]
    pub fn checked_sub(self, rhs: Self) -> Option<Self> {
        if self < rhs {
            return None;
        }
        let target_scale = self.scale.max(rhs.scale);
        let divisor = pow10(target_scale);
        let (int1, rem1) = self.split_scaled(target_scale);
        let (int2, rem2) = rhs.split_scaled(target_scale);

        let (int_diff, rem_diff) = if rem1 >= rem2 {
            (int1 - int2, rem1 - rem2)
        } else {
            (int1 - int2 - 1, divisor + rem1 - rem2)
        };

        let mantissa = int_diff.checked_mul(divisor)?.checked_add(rem_diff)?;
        Some(Self {
            mantissa,
            scale: target_scale,
        })
    }

    /// Splits `self` into `(integer_part, fractional_part_at_target_scale)`.
    /// Requires `target_scale >= self.scale` and `target_scale <= MAX_SCALE`.
    #[inline]
    const fn split_scaled(self, target_scale: u8) -> (u128, u128) {
        let own_div = pow10(self.scale);
        let int_part = self.mantissa / own_div;
        let rem_part = self.mantissa % own_div;
        let scaled_rem = rem_part * pow10(target_scale - self.scale);
        (int_part, scaled_rem)
    }
}

#[inline]
const fn pow10(exp: u8) -> u128 {
    10u128.pow(exp as u32)
}

impl FromStr for Decimal {
    type Err = BookError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for Decimal {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.scale == 0 {
            return write!(f, "{}", self.mantissa);
        }
        let divisor = pow10(self.scale);
        let int_part = self.mantissa / divisor;
        let frac_part = self.mantissa % divisor;
        let width = usize::from(self.scale);
        write!(f, "{int_part}.{frac_part:0width$}")
    }
}

impl Ord for Decimal {
    fn cmp(&self, other: &Self) -> Ordering {
        let target_scale = self.scale.max(other.scale);
        let (int1, rem1) = self.split_scaled(target_scale);
        let (int2, rem2) = other.split_scaled(target_scale);
        int1.cmp(&int2).then_with(|| rem1.cmp(&rem2))
    }
}

impl PartialOrd for Decimal {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl PartialEq for Decimal {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}

impl Eq for Decimal {}

impl Hash for Decimal {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.normalized_parts().hash(state);
    }
}

#[cfg(test)]
mod tests {
    use std::collections::hash_map::DefaultHasher;

    use super::*;

    fn hash_of(d: Decimal) -> u64 {
        let mut hasher = DefaultHasher::new();
        d.hash(&mut hasher);
        hasher.finish()
    }

    #[test]
    fn parses_and_round_trips_exact_scale_and_trailing_zeros() {
        let cases = [
            ("0", 0u128, 0u8),
            ("0.0", 0, 1),
            ("0.00", 0, 2),
            ("0.00450", 450, 5),
            ("95000.10", 9_500_010, 2),
            ("95000.1", 950_001, 1),
            ("123456789", 123_456_789, 0),
            ("0.000000000000000001", 1, 18),
        ];

        for (raw, expected_mantissa, expected_scale) in cases {
            let parsed = Decimal::parse(raw).unwrap_or_else(|e| panic!("failed on {raw:?}: {e}"));
            assert_eq!(parsed.mantissa(), expected_mantissa, "input={raw}");
            assert_eq!(parsed.scale(), expected_scale, "input={raw}");
            assert_eq!(parsed.to_string(), raw, "round-trip failed for {raw}");
        }
    }

    #[test]
    fn rejects_nan_inf_negative_and_malformed_inputs() {
        assert_eq!(Decimal::parse(""), Err(BookError::EmptyDecimal));

        let invalid = [
            " ",
            " 1.0",
            "1.0 ",
            "NaN",
            "nan",
            "Inf",
            "inf",
            "-Inf",
            "Infinity",
            "-0",
            "-0.0",
            "-1",
            "-95000.10",
            "+1",
            "+1.0",
            ".",
            ".5",
            "5.",
            "1.2.3",
            "1e5",
            "1E-5",
            "1_000",
            "00",
            "01",
            "00.5",
            "01.50",
            "abc",
            "1.abc",
            "1.abcdefghijklmnopqrst",
        ];

        for raw in invalid {
            assert_eq!(
                Decimal::parse(raw),
                Err(BookError::InvalidDecimal {
                    input: raw.to_owned()
                }),
                "expected InvalidDecimal for {raw:?}"
            );
        }
    }

    #[test]
    fn rejects_scale_above_max_and_mantissa_overflow() {
        let too_many_frac = "0.0000000000000000001"; // 19 fractional digits
        assert_eq!(
            Decimal::parse(too_many_frac),
            Err(BookError::DecimalScaleTooLarge {
                scale: 19,
                max_scale: MAX_SCALE
            })
        );
        assert_eq!(
            Decimal::from_parts(1, 19),
            Err(BookError::DecimalScaleTooLarge {
                scale: 19,
                max_scale: MAX_SCALE
            })
        );

        let huge = "9999999999999999999999999999999999999999"; // 40 nines > u128::MAX
        assert_eq!(Decimal::parse(huge), Err(BookError::DecimalOverflow));
    }

    #[test]
    fn numerical_equality_ordering_and_hash_consistency_across_scales() {
        let a = Decimal::parse("95000.10").unwrap();
        let b = Decimal::parse("95000.1").unwrap();
        let c = Decimal::parse("95000.1000").unwrap();

        assert_eq!(a, b);
        assert_eq!(b, c);
        assert_eq!(a.cmp(&b), Ordering::Equal);
        assert_eq!(hash_of(a), hash_of(b));
        assert_eq!(hash_of(b), hash_of(c));

        // Formatting still preserves original scale.
        assert_eq!(a.to_string(), "95000.10");
        assert_eq!(b.to_string(), "95000.1");
        assert_eq!(c.to_string(), "95000.1000");

        let z0 = Decimal::parse("0").unwrap();
        let z4 = Decimal::parse("0.0000").unwrap();
        assert_eq!(z0, z4);
        assert_eq!(hash_of(z0), hash_of(z4));
        assert!(z0.is_zero());
        assert!(z4.is_zero());

        let small = Decimal::parse("0.00450").unwrap();
        let smaller = Decimal::parse("0.00449999").unwrap();
        assert!(smaller < small);
        assert!(small < Decimal::parse("0.00451").unwrap());
    }

    #[test]
    fn comparison_never_overflows_near_u128_max() {
        let max_scale0 = Decimal::from_parts(u128::MAX, 0).unwrap();
        let max_scale18 = Decimal::from_parts(u128::MAX, MAX_SCALE).unwrap();
        assert!(max_scale18 < max_scale0);
        assert_eq!(max_scale0.cmp(&max_scale0), Ordering::Equal);
        assert_eq!(max_scale18.cmp(&max_scale18), Ordering::Equal);
    }

    #[test]
    fn checked_add_and_sub_preserve_precision() {
        let bid = Decimal::parse("95000.10").unwrap();
        let ask = Decimal::parse("95000.25").unwrap();
        let spread = ask.checked_sub(bid).unwrap();
        assert_eq!(spread.to_string(), "0.15");

        // Borrow across integer boundary with differing scales.
        let hi = Decimal::parse("100.0").unwrap();
        let lo = Decimal::parse("99.995").unwrap();
        let diff = hi.checked_sub(lo).unwrap();
        assert_eq!(diff.to_string(), "0.005");
        assert_eq!(lo.checked_add(diff).unwrap().to_string(), "100.000");

        // Underflow returns None.
        assert_eq!(bid.checked_sub(ask), None);
        assert_eq!(bid.checked_sub(bid).unwrap().to_string(), "0.00");

        // Overflow on rescaled add/sub returns None instead of panicking.
        let huge = Decimal::from_parts(u128::MAX, 0).unwrap();
        let tiny = Decimal::from_parts(1, MAX_SCALE).unwrap();
        assert_eq!(huge.checked_add(tiny), None);
        assert_eq!(huge.checked_sub(tiny), None);
        assert_eq!(huge.checked_add(Decimal::from_parts(1, 0).unwrap()), None);
    }
}
