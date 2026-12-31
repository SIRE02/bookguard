use std::cmp::Reverse;
use std::collections::BTreeMap;
use std::fmt;
use std::str::FromStr;

use crate::decimal::Decimal;
use crate::error::BookError;

/// Maximum permitted byte length for a normalized instrument [`Symbol`].
pub const MAX_SYMBOL_LEN: usize = 32;

/// Book side (`Bid` or `Ask`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Side {
    Bid,
    Ask,
}

impl fmt::Display for Side {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Bid => write!(f, "bid"),
            Self::Ask => write!(f, "ask"),
        }
    }
}

/// Validated canonical instrument symbol (e.g. `"BTC/USD"`, `"ETH/USD"`).
///
/// Accepts uppercase ASCII alphanumerics (`A-Z`, `0-9`) with single interior
/// separators (`/`, `-`, `_`, `.`), up to [`MAX_SYMBOL_LEN`] bytes.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Symbol(String);

impl Symbol {
    /// Parses and validates an instrument symbol.
    pub fn parse(input: &str) -> Result<Self, BookError> {
        if input.is_empty() {
            return Err(BookError::EmptySymbol);
        }
        if input.len() > MAX_SYMBOL_LEN {
            return Err(BookError::InvalidSymbol {
                input: input.to_owned(),
            });
        }

        let bytes = input.as_bytes();
        let is_alnum = |b: u8| b.is_ascii_uppercase() || b.is_ascii_digit();
        let is_sep = |b: u8| matches!(b, b'/' | b'-' | b'_' | b'.');

        if !is_alnum(bytes[0]) || !is_alnum(bytes[bytes.len() - 1]) {
            return Err(BookError::InvalidSymbol {
                input: input.to_owned(),
            });
        }

        let mut prev_sep = false;
        for &b in bytes {
            if is_alnum(b) {
                prev_sep = false;
            } else if is_sep(b) && !prev_sep {
                prev_sep = true;
            } else {
                return Err(BookError::InvalidSymbol {
                    input: input.to_owned(),
                });
            }
        }

        Ok(Self(input.to_owned()))
    }

    /// Returns the symbol string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl FromStr for Symbol {
    type Err = BookError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for Symbol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Strictly positive order-book price preserving exact wire scale.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Price(Decimal);

impl Price {
    /// Creates a [`Price`] from a [`Decimal`], rejecting zero.
    pub fn new(value: Decimal) -> Result<Self, BookError> {
        if value.is_zero() {
            return Err(BookError::NonPositivePrice {
                value: value.to_string(),
            });
        }
        Ok(Self(value))
    }

    /// Parses a strictly positive price string.
    pub fn parse(input: &str) -> Result<Self, BookError> {
        let dec = Decimal::parse(input)?;
        Self::new(dec)
    }

    /// Returns the underlying exact [`Decimal`].
    #[must_use]
    pub const fn as_decimal(self) -> Decimal {
        self.0
    }
}

impl FromStr for Price {
    type Err = BookError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for Price {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Non-negative order-book quantity preserving exact wire scale (`0` signals deletion in deltas).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Quantity(Decimal);

impl Quantity {
    /// Creates a [`Quantity`] from a non-negative [`Decimal`].
    #[must_use]
    pub const fn new(value: Decimal) -> Self {
        Self(value)
    }

    /// Parses a non-negative quantity string.
    pub fn parse(input: &str) -> Result<Self, BookError> {
        Ok(Self(Decimal::parse(input)?))
    }

    /// Returns `true` when the quantity is zero (deletion sentinel in L2 deltas).
    #[must_use]
    pub const fn is_zero(self) -> bool {
        self.0.is_zero()
    }

    /// Returns the underlying exact [`Decimal`].
    #[must_use]
    pub const fn as_decimal(self) -> Decimal {
        self.0
    }
}

impl FromStr for Quantity {
    type Err = BookError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::parse(s)
    }
}

impl fmt::Display for Quantity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Single L2 price level with exact wire precision preserved for both price and quantity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Level {
    pub price: Price,
    pub qty: Quantity,
}

impl Level {
    /// Constructs a level from validated [`Price`] and [`Quantity`].
    #[must_use]
    pub const fn new(price: Price, qty: Quantity) -> Self {
        Self { price, qty }
    }

    /// Parses a level from raw price and quantity strings.
    pub fn parse(price: &str, qty: &str) -> Result<Self, BookError> {
        Ok(Self {
            price: Price::parse(price)?,
            qty: Quantity::parse(qty)?,
        })
    }
}

/// Deterministic top-N (or unbounded) L2 order book.
///
/// - Bids are stored strictly descending by numerical price (highest bid first).
/// - Asks are stored strictly ascending by numerical price (lowest ask first).
/// - Storing [`Level`] as the map value ensures that updating an existing
///   numerically equal price (e.g. `"95000.10"` updated by `"95000.1"`) refreshes
///   both price and quantity scale without creating duplicate price levels.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderBook {
    symbol: Symbol,
    max_depth: Option<usize>,
    bids: BTreeMap<Reverse<Price>, Level>,
    asks: BTreeMap<Price, Level>,
}

impl OrderBook {
    /// Creates an empty [`OrderBook`] with an optional maximum depth per side.
    pub fn new(symbol: Symbol, max_depth: Option<usize>) -> Result<Self, BookError> {
        if let Some(0) = max_depth {
            return Err(BookError::InvalidDepth { depth: 0 });
        }
        Ok(Self {
            symbol,
            max_depth,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        })
    }

    /// Creates an empty [`OrderBook`] bounded to `max_depth` levels per side.
    pub fn with_depth(symbol: Symbol, max_depth: usize) -> Result<Self, BookError> {
        Self::new(symbol, Some(max_depth))
    }

    /// Creates an empty [`OrderBook`] with no depth truncation.
    #[must_use]
    pub fn unbounded(symbol: Symbol) -> Self {
        Self {
            symbol,
            max_depth: None,
            bids: BTreeMap::new(),
            asks: BTreeMap::new(),
        }
    }

    /// Returns the book's instrument [`Symbol`].
    #[must_use]
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// Returns the configured maximum depth per side, if any.
    #[must_use]
    pub const fn max_depth(&self) -> Option<usize> {
        self.max_depth
    }

    /// Removes all bid and ask levels.
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Returns `true` when both bids and asks are empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    /// Number of active bid price levels.
    #[must_use]
    pub fn bid_depth(&self) -> usize {
        self.bids.len()
    }

    /// Number of active ask price levels.
    #[must_use]
    pub fn ask_depth(&self) -> usize {
        self.asks.len()
    }

    /// Iterates active bid levels in descending price order (best bid first).
    pub fn bids(&self) -> impl Iterator<Item = &Level> {
        self.bids.values()
    }

    /// Iterates active ask levels in ascending price order (best ask first).
    pub fn asks(&self) -> impl Iterator<Item = &Level> {
        self.asks.values()
    }

    /// Iterates up to `n` best bid levels in descending price order.
    pub fn top_bids(&self, n: usize) -> impl Iterator<Item = &Level> {
        self.bids.values().take(n)
    }

    /// Iterates up to `n` best ask levels in ascending price order.
    pub fn top_asks(&self, n: usize) -> impl Iterator<Item = &Level> {
        self.asks.values().take(n)
    }

    /// Returns the highest bid level, if any.
    #[must_use]
    pub fn best_bid(&self) -> Option<&Level> {
        self.bids.first_key_value().map(|(_, level)| level)
    }

    /// Returns the lowest ask level, if any.
    #[must_use]
    pub fn best_ask(&self) -> Option<&Level> {
        self.asks.first_key_value().map(|(_, level)| level)
    }

    /// Returns `true` when both sides are present and `best_bid >= best_ask`
    /// (locked or inverted book).
    #[must_use]
    pub fn is_crossed(&self) -> bool {
        matches!(
            (self.best_bid(), self.best_ask()),
            (Some(bid), Some(ask)) if bid.price >= ask.price
        )
    }

    /// Returns `best_ask - best_bid` when both sides exist, `best_ask >= best_bid`,
    /// and the difference fits in `u128` at `max(ask.scale, bid.scale)`.
    ///
    /// Returns `None` if either side is empty, if the book is strictly inverted
    /// (`best_bid > best_ask`), or if rescaling the difference to the wider scale
    /// overflows `u128` (e.g. ask `u128::MAX` at scale `0` vs bid `1.0` at scale `1`).
    /// On a locked book (`best_bid == best_ask`), this returns `Some(0)` while
    /// [`OrderBook::is_crossed`] returns `true`.
    #[must_use]
    pub fn spread(&self) -> Option<Decimal> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        ask.price.as_decimal().checked_sub(bid.price.as_decimal())
    }

    /// Atomically replaces book state from a full snapshot.
    ///
    /// Rejects zero-quantity levels and duplicate prices on the same side
    /// without mutating existing book state if validation fails. Truncates both
    /// sides to `max_depth` when configured.
    pub fn apply_snapshot(
        &mut self,
        bids: impl IntoIterator<Item = Level>,
        asks: impl IntoIterator<Item = Level>,
    ) -> Result<(), BookError> {
        let mut next_bids: BTreeMap<Reverse<Price>, Level> = BTreeMap::new();
        for level in bids {
            if level.qty.is_zero() {
                return Err(BookError::ZeroQuantityInSnapshot {
                    price: level.price.to_string(),
                });
            }
            if next_bids.insert(Reverse(level.price), level).is_some() {
                return Err(BookError::DuplicateLevelInSnapshot {
                    side: Side::Bid,
                    price: level.price.to_string(),
                });
            }
        }

        let mut next_asks: BTreeMap<Price, Level> = BTreeMap::new();
        for level in asks {
            if level.qty.is_zero() {
                return Err(BookError::ZeroQuantityInSnapshot {
                    price: level.price.to_string(),
                });
            }
            if next_asks.insert(level.price, level).is_some() {
                return Err(BookError::DuplicateLevelInSnapshot {
                    side: Side::Ask,
                    price: level.price.to_string(),
                });
            }
        }

        if let Some(limit) = self.max_depth {
            truncate_map(&mut next_bids, limit);
            truncate_map(&mut next_asks, limit);
        }

        self.bids = next_bids;
        self.asks = next_asks;
        Ok(())
    }

    /// Applies an incremental L2 delta update.
    ///
    /// For each level:
    /// - `qty == 0` deletes the price level (no-op if absent).
    /// - `qty > 0` inserts or replaces the price level (refreshing stored precision).
    ///
    /// Depth truncation (when `max_depth` is configured) runs after all updates
    /// in the batch are applied so a delete + insert in the same delta never
    /// prematurely evicts a valid level.
    pub fn apply_delta(
        &mut self,
        bids: impl IntoIterator<Item = Level>,
        asks: impl IntoIterator<Item = Level>,
    ) {
        for level in bids {
            let key = Reverse(level.price);
            if level.qty.is_zero() {
                self.bids.remove(&key);
            } else {
                self.bids.insert(key, level);
            }
        }

        for level in asks {
            let key = level.price;
            if level.qty.is_zero() {
                self.asks.remove(&key);
            } else {
                self.asks.insert(key, level);
            }
        }

        if let Some(limit) = self.max_depth {
            truncate_map(&mut self.bids, limit);
            truncate_map(&mut self.asks, limit);
        }
    }
}

fn truncate_map<K: Ord, V>(map: &mut BTreeMap<K, V>, limit: usize) {
    while map.len() > limit {
        map.pop_last();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lvl(price: &str, qty: &str) -> Level {
        Level::parse(price, qty).expect("valid test level")
    }

    #[test]
    fn symbol_validation_accepts_canonical_and_rejects_invalid() {
        for valid in ["BTC/USD", "XBT/USD", "ETH-USD", "SOL_USDT", "BRK.B", "A1"] {
            let sym = Symbol::parse(valid).unwrap_or_else(|e| panic!("{valid:?} failed: {e}"));
            assert_eq!(sym.as_str(), valid);
        }

        assert_eq!(Symbol::parse(""), Err(BookError::EmptySymbol));

        for invalid in [
            " ",
            " BTC/USD",
            "BTC/USD ",
            "btc/usd",
            "/BTC",
            "BTC/",
            "BTC//USD",
            "BTC/-USD",
            "BTC USD",
            "BTC/USD\n",
            "ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456", // 33 chars > MAX_SYMBOL_LEN
        ] {
            assert_eq!(
                Symbol::parse(invalid),
                Err(BookError::InvalidSymbol {
                    input: invalid.to_owned()
                }),
                "expected InvalidSymbol for {invalid:?}"
            );
        }
    }

    #[test]
    fn price_rejects_zero_and_negative_while_quantity_allows_zero() {
        assert_eq!(
            Price::parse("0"),
            Err(BookError::NonPositivePrice {
                value: "0".to_owned()
            })
        );
        assert_eq!(
            Price::parse("0.00"),
            Err(BookError::NonPositivePrice {
                value: "0.00".to_owned()
            })
        );
        assert!(Price::parse("-1.0").is_err());
        assert!(Quantity::parse("-0.1").is_err());

        let zero_qty = Quantity::parse("0.0000").unwrap();
        assert!(zero_qty.is_zero());
        assert_eq!(zero_qty.to_string(), "0.0000");
    }

    #[test]
    fn rejects_zero_max_depth() {
        let sym = Symbol::parse("BTC/USD").unwrap();
        assert_eq!(
            OrderBook::with_depth(sym, 0),
            Err(BookError::InvalidDepth { depth: 0 })
        );
    }

    #[test]
    fn snapshot_orders_bids_descending_asks_ascending_and_computes_spread() {
        let mut book = OrderBook::with_depth(Symbol::parse("BTC/USD").unwrap(), 10).unwrap();
        book.apply_snapshot(
            [
                lvl("95000.10", "1.50"),
                lvl("95002.00", "0.75"),
                lvl("94999.50", "3.00"),
            ],
            [
                lvl("95005.00", "2.00"),
                lvl("95002.50", "0.40"),
                lvl("95003.25", "1.10"),
            ],
        )
        .unwrap();

        let bid_prices: Vec<String> = book.bids().map(|l| l.price.to_string()).collect();
        let ask_prices: Vec<String> = book.asks().map(|l| l.price.to_string()).collect();
        assert_eq!(bid_prices, vec!["95002.00", "95000.10", "94999.50"]);
        assert_eq!(ask_prices, vec!["95002.50", "95003.25", "95005.00"]);

        assert_eq!(book.best_bid().unwrap().price.to_string(), "95002.00");
        assert_eq!(book.best_ask().unwrap().price.to_string(), "95002.50");
        assert!(!book.is_crossed());
        assert_eq!(book.spread().unwrap().to_string(), "0.50");
    }

    #[test]
    fn snapshot_replaces_existing_state_and_is_atomic_on_error() {
        let mut book = OrderBook::unbounded(Symbol::parse("BTC/USD").unwrap());
        book.apply_snapshot([lvl("100.0", "1.0")], [lvl("101.0", "1.0")])
            .unwrap();

        // Zero-quantity entry in snapshot fails without touching existing state.
        let err = book
            .apply_snapshot([lvl("200.0", "0.0")], [lvl("201.0", "1.0")])
            .unwrap_err();
        assert_eq!(
            err,
            BookError::ZeroQuantityInSnapshot {
                price: "200.0".to_owned()
            }
        );
        assert_eq!(book.best_bid().unwrap().price.to_string(), "100.0");

        // Numerically duplicate price in snapshot ("200.0" and "200.00") fails atomically.
        let dup_err = book
            .apply_snapshot(
                [lvl("200.0", "1.0"), lvl("200.00", "2.0")],
                [lvl("201.0", "1.0")],
            )
            .unwrap_err();
        assert_eq!(
            dup_err,
            BookError::DuplicateLevelInSnapshot {
                side: Side::Bid,
                price: "200.00".to_owned()
            }
        );
        assert_eq!(book.best_bid().unwrap().price.to_string(), "100.0");

        // Valid replacement clears old levels completely.
        book.apply_snapshot([lvl("300.00", "4.0")], [lvl("301.00", "5.0")])
            .unwrap();
        assert_eq!(book.bid_depth(), 1);
        assert_eq!(book.ask_depth(), 1);
        assert_eq!(book.best_bid().unwrap().price.to_string(), "300.00");
        assert_eq!(book.best_ask().unwrap().price.to_string(), "301.00");
    }

    #[test]
    fn delta_upserts_refreshes_scale_deletes_and_truncates_depth() {
        let mut book = OrderBook::with_depth(Symbol::parse("BTC/USD").unwrap(), 3).unwrap();
        book.apply_snapshot(
            [
                lvl("100.10", "1.00"),
                lvl("99.50", "2.00"),
                lvl("99.00", "3.00"),
            ],
            [
                lvl("101.00", "1.00"),
                lvl("102.00", "2.00"),
                lvl("103.00", "3.00"),
            ],
        )
        .unwrap();

        // Update numerically equal price with different scale ("100.1"), delete missing
        // level ("98.0"), delete existing level ("99.50"), insert two new levels ->
        // depth stays truncated to top 3 bids.
        book.apply_delta(
            [
                lvl("100.1", "4.250"),
                lvl("98.00", "0"),
                lvl("99.5", "0.00"),
                lvl("100.50", "0.50"),
                lvl("98.50", "9.00"),
            ],
            [
                lvl("100.80", "0.75"),
                lvl("101.0", "0"),
                lvl("104.00", "5.00"),
            ],
        );

        let bids: Vec<(String, String)> = book
            .bids()
            .map(|l| (l.price.to_string(), l.qty.to_string()))
            .collect();
        assert_eq!(
            bids,
            vec![
                ("100.50".to_owned(), "0.50".to_owned()),
                ("100.1".to_owned(), "4.250".to_owned()),
                ("99.00".to_owned(), "3.00".to_owned()),
            ]
        );

        let asks: Vec<(String, String)> = book
            .asks()
            .map(|l| (l.price.to_string(), l.qty.to_string()))
            .collect();
        assert_eq!(
            asks,
            vec![
                ("100.80".to_owned(), "0.75".to_owned()),
                ("102.00".to_owned(), "2.00".to_owned()),
                ("103.00".to_owned(), "3.00".to_owned()),
            ]
        );
    }

    #[test]
    fn detects_locked_and_inverted_crossed_books() {
        let mut book = OrderBook::unbounded(Symbol::parse("BTC/USD").unwrap());

        // Empty and one-sided books are never crossed.
        assert!(!book.is_crossed());
        assert_eq!(book.spread(), None);

        book.apply_snapshot([lvl("100.00", "1.0")], []).unwrap();
        assert!(!book.is_crossed());
        assert_eq!(book.spread(), None);

        // Locked book: best_bid == best_ask -> crossed is true, spread is 0.
        book.apply_delta([], [lvl("100.0", "2.0")]);
        assert!(book.is_crossed());
        assert_eq!(book.spread().unwrap().to_string(), "0.00");

        // Strictly inverted book: best_bid > best_ask -> crossed is true, spread is None.
        book.apply_delta([lvl("100.50", "1.0")], []);
        assert!(book.is_crossed());
        assert_eq!(book.spread(), None);

        // Removing the offending bid recovers an uncrossed book.
        book.apply_delta(
            [lvl("100.50", "0"), lvl("100.00", "0"), lvl("99.90", "1.0")],
            [],
        );
        assert!(!book.is_crossed());
        assert_eq!(book.spread().unwrap().to_string(), "0.10");
    }

    #[test]
    fn snapshot_truncates_when_exceeding_configured_max_depth() {
        let mut book = OrderBook::with_depth(Symbol::parse("ETH/USD").unwrap(), 2).unwrap();
        book.apply_snapshot(
            [lvl("2000.0", "1"), lvl("2002.0", "1"), lvl("2001.0", "1")],
            [lvl("2005.0", "1"), lvl("2003.0", "1"), lvl("2004.0", "1")],
        )
        .unwrap();

        assert_eq!(book.bid_depth(), 2);
        assert_eq!(book.ask_depth(), 2);
        assert_eq!(
            book.bids().map(|l| l.price.to_string()).collect::<Vec<_>>(),
            vec!["2002.0", "2001.0"]
        );
        assert_eq!(
            book.asks().map(|l| l.price.to_string()).collect::<Vec<_>>(),
            vec!["2003.0", "2004.0"]
        );
    }

    #[test]
    fn delta_batch_order_top_n_views_and_clear() {
        let mut book = OrderBook::with_depth(Symbol::parse("BTC/USD").unwrap(), 2).unwrap();
        assert!(book.is_empty());

        // Same-batch upsert then delete leaves price absent; delete then upsert leaves it present.
        book.apply_delta(
            [
                lvl("100.0", "1.0"),
                lvl("100.0", "0.0"),
                lvl("99.0", "0.0"),
                lvl("99.0", "2.5"),
                lvl("98.0", "3.0"),
                lvl("97.0", "4.0"),
            ],
            [
                lvl("101.0", "1.0"),
                lvl("102.0", "2.0"),
                lvl("103.0", "3.0"),
            ],
        );

        assert!(!book.is_empty());
        assert_eq!(book.bid_depth(), 2);
        assert_eq!(book.ask_depth(), 2);
        assert_eq!(
            book.top_bids(1)
                .map(|l| (l.price.to_string(), l.qty.to_string()))
                .collect::<Vec<_>>(),
            vec![("99.0".to_owned(), "2.5".to_owned())]
        );
        assert_eq!(
            book.top_asks(1)
                .map(|l| (l.price.to_string(), l.qty.to_string()))
                .collect::<Vec<_>>(),
            vec![("101.0".to_owned(), "1.0".to_owned())]
        );

        book.clear();
        assert!(book.is_empty());
        assert_eq!(book.bid_depth(), 0);
        assert_eq!(book.ask_depth(), 0);
        assert_eq!(book.best_bid(), None);
        assert_eq!(book.best_ask(), None);
    }

    #[test]
    fn spread_returns_none_when_rescaled_difference_overflows_u128() {
        let mut book = OrderBook::unbounded(Symbol::parse("BTC/USD").unwrap());
        let max_ask = Price::new(Decimal::from_parts(u128::MAX, 0).unwrap()).unwrap();
        let bid = Price::parse("1.0").unwrap();
        let qty = Quantity::parse("1.0").unwrap();

        book.apply_snapshot([Level::new(bid, qty)], [Level::new(max_ask, qty)])
            .unwrap();

        assert!(!book.is_crossed());
        assert_eq!(book.spread(), None);
    }
}
