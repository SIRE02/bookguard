use std::error::Error;
use std::fmt;

use crc32fast::Hasher;

use crate::book::OrderBook;
use crate::decimal::Decimal;

/// Kraken WS v2 always computes book checksums over at most the top 10 asks
/// (ascending) followed by at most the top 10 bids (descending), regardless of
/// subscribed book depth.
pub const KRAKEN_CHECKSUM_DEPTH: usize = 10;

/// Mismatch between an exchange-supplied CRC32 checksum and the locally computed
/// order-book CRC32 checksum.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChecksumMismatch {
    pub expected: u32,
    pub actual: u32,
}

impl fmt::Display for ChecksumMismatch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "Kraken CRC32 checksum mismatch: expected {}, actual {}",
            self.expected, self.actual
        )
    }
}

impl Error for ChecksumMismatch {}

/// Formats a single [`Decimal`] into Kraken WS v2 checksum digit form:
/// remove `.` and strip all leading `'0'` characters while preserving trailing
/// fractional zeros.
///
/// For `Decimal::parse("0.00450")`, returns `"450"`.
/// For `Decimal::parse("95000.10")`, returns `"9500010"`.
/// For zero (`"0"`, `"0.00"`), returns `""` (empty string).
#[must_use]
pub fn format_decimal_digits(value: Decimal) -> String {
    if value.is_zero() {
        return String::new();
    }
    value.mantissa().to_string()
}

/// Builds the exact concatenated ASCII payload hashed by Kraken WS v2 CRC32:
/// top 10 asks (low → high), then top 10 bids (high → low), appending
/// `price_digits + qty_digits` for each level.
#[must_use]
pub fn kraken_checksum_payload(book: &OrderBook) -> String {
    let mut payload = String::with_capacity(512);
    let mut buf = [0u8; 39];

    for level in book.top_asks(KRAKEN_CHECKSUM_DEPTH) {
        push_digits(&mut payload, &mut buf, level.price.as_decimal());
        push_digits(&mut payload, &mut buf, level.qty.as_decimal());
    }

    for level in book.top_bids(KRAKEN_CHECKSUM_DEPTH) {
        push_digits(&mut payload, &mut buf, level.price.as_decimal());
        push_digits(&mut payload, &mut buf, level.qty.as_decimal());
    }

    payload
}

/// Computes Kraken's WS v2 IEEE CRC32 checksum directly over the top 10 asks
/// (low → high) and top 10 bids (high → low) with zero heap allocations.
#[must_use]
pub fn kraken_crc32(book: &OrderBook) -> u32 {
    let mut hasher = Hasher::new();
    let mut buf = [0u8; 39];

    for level in book.top_asks(KRAKEN_CHECKSUM_DEPTH) {
        hash_digits(&mut hasher, &mut buf, level.price.as_decimal());
        hash_digits(&mut hasher, &mut buf, level.qty.as_decimal());
    }

    for level in book.top_bids(KRAKEN_CHECKSUM_DEPTH) {
        hash_digits(&mut hasher, &mut buf, level.price.as_decimal());
        hash_digits(&mut hasher, &mut buf, level.qty.as_decimal());
    }

    hasher.finalize()
}

/// Verifies that the local [`OrderBook`] matches the expected Kraken WS v2 CRC32
/// checksum.
pub fn verify_kraken_crc32(book: &OrderBook, expected: u32) -> Result<(), ChecksumMismatch> {
    let actual = kraken_crc32(book);
    if actual == expected {
        Ok(())
    } else {
        Err(ChecksumMismatch { expected, actual })
    }
}

/// Formats `value.mantissa()` into `buf` as base-10 ASCII digits with no
/// leading zeros (`&[]` when zero). `u128::MAX` has 39 decimal digits.
#[inline]
fn encode_decimal_digits(value: Decimal, buf: &mut [u8; 39]) -> &[u8] {
    let mut n = value.mantissa();
    if n == 0 {
        return &[];
    }
    let mut idx = buf.len();
    while n > 0 {
        idx -= 1;
        buf[idx] = b'0' + (n % 10) as u8;
        n /= 10;
    }
    &buf[idx..]
}

#[inline]
fn push_digits(out: &mut String, buf: &mut [u8; 39], value: Decimal) {
    let bytes = encode_decimal_digits(value, buf);
    for &b in bytes {
        out.push(char::from(b));
    }
}

#[inline]
pub(crate) fn hash_digits(hasher: &mut Hasher, buf: &mut [u8; 39], value: Decimal) {
    let bytes = encode_decimal_digits(value, buf);
    if !bytes.is_empty() {
        hasher.update(bytes);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::book::{Level, Symbol};

    fn literal_kraken_digits(value: Decimal) -> String {
        value
            .to_string()
            .replace('.', "")
            .trim_start_matches('0')
            .to_owned()
    }

    #[test]
    fn fast_digit_encoding_matches_literal_string_stripping() {
        let samples = [
            "0",
            "0.0",
            "0.00",
            "0.00450",
            "0.00000010",
            "0.00100000",
            "0.10000000",
            "45285.2",
            "45281.0",
            "95000.10",
            "1371",
            "340282366920938463463374607431768211455", // u128::MAX (39 digits)
        ];

        for raw in samples {
            let dec = Decimal::parse(raw).unwrap();
            let expected = literal_kraken_digits(dec);
            assert_eq!(format_decimal_digits(dec), expected, "input={raw}");

            let mut buf = [0u8; 39];
            let encoded = std::str::from_utf8(encode_decimal_digits(dec, &mut buf)).unwrap();
            assert_eq!(encoded, expected, "stack encode mismatch for input={raw}");
        }
    }

    #[test]
    fn streaming_crc32_matches_payload_hash_and_detects_mismatch() {
        let mut book = OrderBook::with_depth(Symbol::parse("BTC/USD").unwrap(), 10).unwrap();
        book.apply_snapshot(
            [Level::parse("95000.10", "1.2500").unwrap()],
            [Level::parse("95000.20", "0.00450").unwrap()],
        )
        .unwrap();

        let payload = kraken_checksum_payload(&book);
        assert_eq!(payload, "9500020450950001012500");

        let expected = crc32fast::hash(payload.as_bytes());
        assert_eq!(kraken_crc32(&book), expected);
        assert_eq!(verify_kraken_crc32(&book, expected), Ok(()));
        assert_eq!(
            verify_kraken_crc32(&book, expected ^ 1),
            Err(ChecksumMismatch {
                expected: expected ^ 1,
                actual: expected
            })
        );
    }

    #[test]
    fn empty_book_hashes_empty_string_to_zero() {
        let book = OrderBook::unbounded(Symbol::parse("BTC/USD").unwrap());
        assert_eq!(kraken_checksum_payload(&book), "");
        assert_eq!(kraken_crc32(&book), 0);
    }

    #[test]
    fn trailing_zero_difference_changes_checksum() {
        let mut book_a = OrderBook::unbounded(Symbol::parse("BTC/USD").unwrap());
        book_a
            .apply_snapshot(
                [Level::parse("45281.0", "0.10000000").unwrap()],
                [Level::parse("45285.2", "0.00100000").unwrap()],
            )
            .unwrap();

        let mut book_b = OrderBook::unbounded(Symbol::parse("BTC/USD").unwrap());
        book_b
            .apply_snapshot(
                [Level::parse("45281.0", "0.1").unwrap()],
                [Level::parse("45285.2", "0.00100000").unwrap()],
            )
            .unwrap();

        assert_ne!(kraken_crc32(&book_a), kraken_crc32(&book_b));
    }
}
