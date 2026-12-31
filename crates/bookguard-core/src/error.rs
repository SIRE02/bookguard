use std::error::Error;
use std::fmt;

use crate::book::Side;

/// Errors produced when parsing or mutating BookGuard core domain types.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BookError {
    /// Decimal string was empty.
    EmptyDecimal,
    /// Decimal string violated canonical non-negative decimal syntax (e.g. NaN, Inf, negative, whitespace, malformed dots).
    InvalidDecimal { input: String },
    /// Decimal fractional scale exceeded [`crate::decimal::MAX_SCALE`].
    DecimalScaleTooLarge { scale: usize, max_scale: u8 },
    /// Decimal mantissa overflowed `u128`.
    DecimalOverflow,
    /// Price must be strictly greater than zero.
    NonPositivePrice { value: String },
    /// Instrument symbol was empty.
    EmptySymbol,
    /// Instrument symbol contained invalid characters or structure.
    InvalidSymbol { input: String },
    /// Configured maximum book depth must be at least 1.
    InvalidDepth { depth: usize },
    /// Snapshot contained a level with zero quantity.
    ZeroQuantityInSnapshot { price: String },
    /// Snapshot contained more than one entry at the same numerical price on a side.
    DuplicateLevelInSnapshot { side: Side, price: String },
}

impl fmt::Display for BookError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::EmptyDecimal => write!(f, "decimal string must not be empty"),
            Self::InvalidDecimal { input } => {
                write!(f, "invalid non-negative decimal string: {input:?}")
            }
            Self::DecimalScaleTooLarge { scale, max_scale } => write!(
                f,
                "decimal scale {scale} exceeds maximum supported scale {max_scale}"
            ),
            Self::DecimalOverflow => write!(f, "decimal value overflows 128-bit mantissa"),
            Self::NonPositivePrice { value } => {
                write!(f, "price must be strictly positive, got {value:?}")
            }
            Self::EmptySymbol => write!(f, "symbol must not be empty"),
            Self::InvalidSymbol { input } => write!(f, "invalid symbol: {input:?}"),
            Self::InvalidDepth { depth } => {
                write!(f, "book max_depth must be at least 1, got {depth}")
            }
            Self::ZeroQuantityInSnapshot { price } => {
                write!(f, "snapshot level at price {price} has zero quantity")
            }
            Self::DuplicateLevelInSnapshot { side, price } => {
                write!(f, "duplicate {side} price level in snapshot: {price}")
            }
        }
    }
}

impl Error for BookError {}
