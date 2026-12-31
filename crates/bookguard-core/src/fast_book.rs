use std::cmp::Ordering;
use std::collections::HashSet;

use crc32fast::Hasher as Crc32Hasher;

use crate::book::{Level, Price, Side, Symbol};
use crate::checksum::{KRAKEN_CHECKSUM_DEPTH, hash_digits};
use crate::decimal::Decimal;
use crate::error::BookError;

/// Cache-friendly, contiguous fixed-depth L2 order book (`#![forbid(unsafe_code)]`).
///
/// Designed for bounded depth feeds (e.g., Kraken depth 10 / 25) where storing sorted
/// levels in pre-allocated contiguous `Vec<Level>` slices eliminates `BTreeMap` node
/// pointer chasing and avoids per-delta heap allocations while preserving 100%
/// identical semantics to [`crate::book::OrderBook`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompactOrderBook {
    symbol: Symbol,
    max_depth: Option<usize>,
    /// Strictly descending by [`Price`] (`bids[0]` is best bid).
    bids: Vec<Level>,
    /// Strictly ascending by [`Price`] (`asks[0]` is best ask).
    asks: Vec<Level>,
}

impl CompactOrderBook {
    /// Creates an empty [`CompactOrderBook`] with pre-allocated contiguous storage.
    pub fn new(symbol: Symbol, max_depth: Option<usize>) -> Result<Self, BookError> {
        if max_depth == Some(0) {
            return Err(BookError::InvalidDepth { depth: 0 });
        }
        // Pre-allocate small slack (+4) above `max_depth` so typical delta batches
        // inserting a few better levels before post-batch truncation never reallocate.
        let cap = max_depth.map_or(32, |d| d.min(1_024).saturating_add(4));
        Ok(Self {
            symbol,
            max_depth,
            bids: Vec::with_capacity(cap),
            asks: Vec::with_capacity(cap),
        })
    }

    /// Returns the instrument symbol for this book.
    #[must_use]
    pub fn symbol(&self) -> &Symbol {
        &self.symbol
    }

    /// Returns the configured maximum depth per side, if bounded.
    #[must_use]
    pub const fn max_depth(&self) -> Option<usize> {
        self.max_depth
    }

    /// Returns `true` when both bids and asks are empty.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.bids.is_empty() && self.asks.is_empty()
    }

    /// Number of active bid levels.
    #[must_use]
    pub fn bid_depth(&self) -> usize {
        self.bids.len()
    }

    /// Number of active ask levels.
    #[must_use]
    pub fn ask_depth(&self) -> usize {
        self.asks.len()
    }

    /// Highest bid level, if any.
    #[must_use]
    pub fn best_bid(&self) -> Option<Level> {
        self.bids.first().copied()
    }

    /// Lowest ask level, if any.
    #[must_use]
    pub fn best_ask(&self) -> Option<Level> {
        self.asks.first().copied()
    }

    /// Contiguous slice of all bid levels ordered highest price first.
    #[must_use]
    pub fn bids(&self) -> &[Level] {
        &self.bids
    }

    /// Contiguous slice of all ask levels ordered lowest price first.
    #[must_use]
    pub fn asks(&self) -> &[Level] {
        &self.asks
    }

    /// Contiguous slice of up to `n` best bids (highest price first).
    #[must_use]
    pub fn top_bids(&self, n: usize) -> &[Level] {
        &self.bids[..self.bids.len().min(n)]
    }

    /// Contiguous slice of up to `n` best asks (lowest price first).
    #[must_use]
    pub fn top_asks(&self, n: usize) -> &[Level] {
        &self.asks[..self.asks.len().min(n)]
    }

    /// Returns `true` if `best_bid >= best_ask` (locked or inverted book).
    #[must_use]
    pub fn is_crossed(&self) -> bool {
        match (self.best_bid(), self.best_ask()) {
            (Some(bid), Some(ask)) => bid.price >= ask.price,
            _ => false,
        }
    }

    /// Exact spread (`best_ask - best_bid`) whenever both sides exist and
    /// `best_bid <= best_ask` (returns `Some(0)` on locked books; `None` on
    /// inverted books, missing sides, or `u128` scale-alignment overflow).
    #[must_use]
    pub fn spread(&self) -> Option<Decimal> {
        let bid = self.best_bid()?;
        let ask = self.best_ask()?;
        if ask.price < bid.price {
            return None;
        }
        ask.price.as_decimal().checked_sub(bid.price.as_decimal())
    }

    /// Removes all bids and asks while retaining allocated buffer capacity.
    pub fn clear(&mut self) {
        self.bids.clear();
        self.asks.clear();
    }

    /// Atomically validates and replaces the entire book from a snapshot.
    ///
    /// Rejects zero-quantity levels and duplicate same-side prices in input order
    /// (matching [`crate::book::OrderBook::apply_snapshot`] error precedence)
    /// without mutating the existing book state.
    pub fn apply_snapshot(
        &mut self,
        bids: impl IntoIterator<Item = Level>,
        asks: impl IntoIterator<Item = Level>,
    ) -> Result<(), BookError> {
        let mut next_bids: Vec<Level> = Vec::with_capacity(self.bids.capacity());
        let mut seen_bids: HashSet<Price> = HashSet::with_capacity(self.bids.capacity());
        for level in bids {
            if level.qty.is_zero() {
                return Err(BookError::ZeroQuantityInSnapshot {
                    price: level.price.to_string(),
                });
            }
            if !seen_bids.insert(level.price) {
                return Err(BookError::DuplicateLevelInSnapshot {
                    side: Side::Bid,
                    price: level.price.to_string(),
                });
            }
            next_bids.push(level);
        }
        next_bids.sort_by_key(|l| std::cmp::Reverse(l.price));
        if let Some(limit) = self.max_depth {
            next_bids.truncate(limit);
        }

        let mut next_asks: Vec<Level> = Vec::with_capacity(self.asks.capacity());
        let mut seen_asks: HashSet<Price> = HashSet::with_capacity(self.asks.capacity());
        for level in asks {
            if level.qty.is_zero() {
                return Err(BookError::ZeroQuantityInSnapshot {
                    price: level.price.to_string(),
                });
            }
            if !seen_asks.insert(level.price) {
                return Err(BookError::DuplicateLevelInSnapshot {
                    side: Side::Ask,
                    price: level.price.to_string(),
                });
            }
            next_asks.push(level);
        }
        next_asks.sort_by_key(|l| l.price);
        if let Some(limit) = self.max_depth {
            next_asks.truncate(limit);
        }

        self.bids = next_bids;
        self.asks = next_asks;
        Ok(())
    }

    /// Applies an incremental batch of bid and ask updates, refreshing exact wire
    /// scale on upserts, removing zero-quantity levels, and truncating to `max_depth`
    /// strictly **after** the entire batch completes (100% parity with [`crate::book::OrderBook`]).
    pub fn apply_delta(
        &mut self,
        bids: impl IntoIterator<Item = Level>,
        asks: impl IntoIterator<Item = Level>,
    ) {
        for level in bids {
            // `self.bids` is strictly descending by Price.
            let pos = self
                .bids
                .binary_search_by(|existing| level.price.cmp(&existing.price));
            match pos {
                Ok(idx) => {
                    if level.qty.is_zero() {
                        self.bids.remove(idx);
                    } else {
                        self.bids[idx] = level;
                    }
                }
                Err(idx) => {
                    if !level.qty.is_zero() {
                        self.bids.insert(idx, level);
                    }
                }
            }
        }

        for level in asks {
            // `self.asks` is strictly ascending by Price.
            let pos = self
                .asks
                .binary_search_by(|existing| existing.price.cmp(&level.price));
            match pos {
                Ok(idx) => {
                    if level.qty.is_zero() {
                        self.asks.remove(idx);
                    } else {
                        self.asks[idx] = level;
                    }
                }
                Err(idx) => {
                    if !level.qty.is_zero() {
                        self.asks.insert(idx, level);
                    }
                }
            }
        }

        if let Some(limit) = self.max_depth {
            self.bids.truncate(limit);
            self.asks.truncate(limit);
        }
    }

    /// Streaming zero-allocation Kraken WS v2 IEEE CRC32 over top-10 asks (asc)
    /// followed by top-10 bids (desc) from contiguous slice storage.
    #[must_use]
    pub fn kraken_crc32(&self) -> u32 {
        let mut hasher = Crc32Hasher::new();
        let mut buf = [0u8; 39];

        for level in self.top_asks(KRAKEN_CHECKSUM_DEPTH) {
            hash_digits(&mut hasher, &mut buf, level.price.as_decimal());
            hash_digits(&mut hasher, &mut buf, level.qty.as_decimal());
        }
        for level in self.top_bids(KRAKEN_CHECKSUM_DEPTH) {
            hash_digits(&mut hasher, &mut buf, level.price.as_decimal());
            hash_digits(&mut hasher, &mut buf, level.qty.as_decimal());
        }
        hasher.finalize()
    }

    /// Compares bid/ask top-of-book and all levels with an [`crate::book::OrderBook`]
    /// for diagnostic parity verification.
    #[must_use]
    pub fn matches_order_book(&self, other: &crate::book::OrderBook) -> bool {
        let bids_match = self.bids.len() == other.bid_depth()
            && self.bids.iter().zip(other.bids()).all(|(a, b)| {
                a.price.cmp(&b.price) == Ordering::Equal
                    && a.price.as_decimal().scale() == b.price.as_decimal().scale()
                    && a.qty.as_decimal() == b.qty.as_decimal()
                    && a.qty.as_decimal().scale() == b.qty.as_decimal().scale()
            });
        let asks_match = self.asks.len() == other.ask_depth()
            && self.asks.iter().zip(other.asks()).all(|(a, b)| {
                a.price.cmp(&b.price) == Ordering::Equal
                    && a.price.as_decimal().scale() == b.price.as_decimal().scale()
                    && a.qty.as_decimal() == b.qty.as_decimal()
                    && a.qty.as_decimal().scale() == b.qty.as_decimal().scale()
            });
        bids_match && asks_match && self.is_crossed() == other.is_crossed()
    }

    /// Total heap bytes currently allocated by this book's contiguous bid and ask vectors.
    #[must_use]
    pub fn allocated_level_bytes(&self) -> usize {
        (self.bids.capacity() + self.asks.capacity()) * std::mem::size_of::<Level>()
    }

    /// Looks up a bid level's price (helper for diagnostics/tests).
    #[must_use]
    pub fn contains_bid(&self, price: Price) -> bool {
        self.bids
            .binary_search_by(|existing| price.cmp(&existing.price))
            .is_ok()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::book::OrderBook;
    use crate::checksum::kraken_crc32;

    #[test]
    fn compact_book_matches_btree_order_book_across_snapshots_deltas_truncation_and_crc32() {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let mut baseline = OrderBook::new(sym.clone(), Some(3)).unwrap();
        let mut compact = CompactOrderBook::new(sym, Some(3)).unwrap();

        let snap_bids = [
            Level::parse("95000.10", "1.25000000").unwrap(),
            Level::parse("94999.50", "2.50000000").unwrap(),
            Level::parse("94999.00", "3.00000000").unwrap(),
            Level::parse("94998.50", "4.00000000").unwrap(),
        ];
        let snap_asks = [
            Level::parse("95000.20", "0.00450000").unwrap(),
            Level::parse("95001.00", "3.00000000").unwrap(),
            Level::parse("95001.50", "1.00000000").unwrap(),
            Level::parse("95002.00", "2.00000000").unwrap(),
        ];

        baseline
            .apply_snapshot(snap_bids.iter().copied(), snap_asks.iter().copied())
            .unwrap();
        compact
            .apply_snapshot(snap_bids.iter().copied(), snap_asks.iter().copied())
            .unwrap();

        assert!(compact.matches_order_book(&baseline));
        assert_eq!(compact.kraken_crc32(), kraken_crc32(&baseline));
        assert_eq!(compact.spread(), baseline.spread());

        // Batch containing simultaneous insertions, scale refreshes, and deletions:
        // must truncate strictly post-batch.
        let delta_bids = [
            Level::parse("95000.15", "0.50000000").unwrap(),
            Level::parse("95000.100", "1.75000000").unwrap(), // scale refresh on equal price
            Level::parse("94999.50", "0").unwrap(),           // delete interior level
        ];
        let delta_asks = [
            Level::parse("95000.20", "0.00000000").unwrap(), // delete best ask
            Level::parse("95000.80", "2.25000000").unwrap(),
        ];
        baseline.apply_delta(delta_bids.iter().copied(), delta_asks.iter().copied());
        compact.apply_delta(delta_bids.iter().copied(), delta_asks.iter().copied());

        assert!(compact.matches_order_book(&baseline));
        assert_eq!(compact.kraken_crc32(), kraken_crc32(&baseline));
        assert_eq!(compact.spread(), baseline.spread());
        assert_eq!(compact.bid_depth(), 3);
        assert_eq!(compact.ask_depth(), 3);
    }

    #[test]
    fn compact_book_snapshot_is_atomic_on_duplicate_or_zero_qty() {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let mut compact = CompactOrderBook::new(sym, Some(10)).unwrap();
        compact
            .apply_snapshot(
                [Level::parse("100.00", "1.0").unwrap()],
                [Level::parse("101.00", "1.0").unwrap()],
            )
            .unwrap();
        let before = compact.clone();

        // Duplicate numerically equal price with different scale.
        assert!(
            compact
                .apply_snapshot(
                    [
                        Level::parse("200.0", "5.0").unwrap(),
                        Level::parse("200.00", "6.0").unwrap(),
                    ],
                    [Level::parse("201.0", "5.0").unwrap()],
                )
                .is_err()
        );
        assert_eq!(compact, before);

        // Zero quantity in snapshot.
        assert!(
            compact
                .apply_snapshot(
                    [Level::parse("200.0", "0.0").unwrap()],
                    [Level::parse("201.0", "5.0").unwrap()],
                )
                .is_err()
        );
        assert_eq!(compact, before);

        // Input-order error precedence parity with OrderBook: duplicate BEFORE zero-qty
        // must return DuplicateLevelInSnapshot (not ZeroQuantityInSnapshot).
        let mut baseline = OrderBook::new(Symbol::parse("BTC/USD").unwrap(), Some(10)).unwrap();
        let dup_then_zero = [
            Level::parse("200.0", "1.0").unwrap(),
            Level::parse("200.00", "2.0").unwrap(),
            Level::parse("199.0", "0.0").unwrap(),
        ];
        let base_err = baseline
            .apply_snapshot(dup_then_zero.iter().copied(), std::iter::empty())
            .unwrap_err();
        let fast_err = compact
            .apply_snapshot(dup_then_zero.iter().copied(), std::iter::empty())
            .unwrap_err();
        assert_eq!(fast_err, base_err);
        assert!(matches!(
            fast_err,
            BookError::DuplicateLevelInSnapshot {
                side: Side::Bid,
                ..
            }
        ));
        assert_eq!(compact, before);
    }
}
