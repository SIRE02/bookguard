use std::fmt;
use std::time::Duration;

/// Exchange-reported event timestamp in nanoseconds since the Unix epoch.
///
/// Kept as a distinct type from [`ReceiptTimeNs`] so exchange timestamps and
/// local receipt timestamps can never be accidentally swapped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ExchangeTimeNs(u64);

/// Local receipt timestamp in nanoseconds since the Unix epoch (or monotonic clock origin).
///
/// Kept as a distinct type from [`ExchangeTimeNs`] so local receipt timestamps
/// and exchange timestamps can never be accidentally swapped.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ReceiptTimeNs(u64);

macro_rules! impl_timestamp_newtype {
    ($name:ident) => {
        impl $name {
            /// Creates a timestamp from a raw nanosecond count.
            #[must_use]
            pub const fn new(nanos: u64) -> Self {
                Self(nanos)
            }

            /// Returns the underlying nanosecond value.
            #[must_use]
            pub const fn as_nanos(self) -> u64 {
                self.0
            }

            /// Returns the elapsed duration since `earlier`, or `None` if `self < earlier`.
            #[must_use]
            pub const fn checked_duration_since(self, earlier: Self) -> Option<Duration> {
                match self.0.checked_sub(earlier.0) {
                    Some(delta) => Some(Duration::from_nanos(delta)),
                    None => None,
                }
            }

            /// Returns the elapsed duration since `earlier`, saturating at zero if `self < earlier`.
            #[must_use]
            pub const fn saturating_duration_since(self, earlier: Self) -> Duration {
                Duration::from_nanos(self.0.saturating_sub(earlier.0))
            }

            /// Advances the timestamp by `duration`, returning `None` on `u64` nanosecond overflow.
            #[must_use]
            pub const fn checked_add(self, duration: Duration) -> Option<Self> {
                let nanos = duration.as_nanos();
                if nanos > u64::MAX as u128 {
                    return None;
                }
                match self.0.checked_add(nanos as u64) {
                    Some(sum) => Some(Self(sum)),
                    None => None,
                }
            }

            /// Subtracts `duration` from the timestamp, returning `None` on underflow.
            #[must_use]
            pub const fn checked_sub(self, duration: Duration) -> Option<Self> {
                let nanos = duration.as_nanos();
                if nanos > u64::MAX as u128 {
                    return None;
                }
                match self.0.checked_sub(nanos as u64) {
                    Some(diff) => Some(Self(diff)),
                    None => None,
                }
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                write!(f, "{}ns", self.0)
            }
        }
    };
}

impl_timestamp_newtype!(ExchangeTimeNs);
impl_timestamp_newtype!(ReceiptTimeNs);

/// Paired exchange and local receipt timestamps for an ingested market-data event.
///
/// Swapping [`ExchangeTimeNs`] and [`ReceiptTimeNs`] is rejected at compile time:
///
/// ```compile_fail
/// use bookguard_core::{EventTimestamps, ExchangeTimeNs, ReceiptTimeNs};
///
/// let ex = ExchangeTimeNs::new(100);
/// let rx = ReceiptTimeNs::new(200);
/// let _swapped = EventTimestamps::new(rx, ex);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct EventTimestamps {
    pub exchange: ExchangeTimeNs,
    pub receipt: ReceiptTimeNs,
}

impl EventTimestamps {
    /// Creates a new paired timestamp record.
    #[must_use]
    pub const fn new(exchange: ExchangeTimeNs, receipt: ReceiptTimeNs) -> Self {
        Self { exchange, receipt }
    }

    /// Signed difference `receipt - exchange` in nanoseconds.
    ///
    /// Negative values indicate local clock skew behind the exchange clock.
    #[must_use]
    pub const fn signed_transit_ns(self) -> i128 {
        (self.receipt.as_nanos() as i128) - (self.exchange.as_nanos() as i128)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exchange_and_receipt_timestamps_support_checked_arithmetic() {
        let t1 = ExchangeTimeNs::new(1_700_000_000_000_000_000);
        let t2 = t1
            .checked_add(Duration::from_millis(250))
            .expect("should not overflow");
        assert_eq!(
            t2.checked_duration_since(t1),
            Some(Duration::from_millis(250))
        );
        assert_eq!(t1.checked_duration_since(t2), None);
        assert_eq!(t1.saturating_duration_since(t2), Duration::ZERO);
        assert_eq!(t2.checked_sub(Duration::from_millis(250)), Some(t1));

        let r1 = ReceiptTimeNs::new(1_700_000_000_005_000_000);
        let r2 = ReceiptTimeNs::new(1_700_000_000_020_000_000);
        assert_eq!(
            r2.checked_duration_since(r1),
            Some(Duration::from_millis(15))
        );
        assert_eq!(r1.to_string(), "1700000000005000000ns");
    }

    #[test]
    fn overflow_and_underflow_are_rejected() {
        let max = ReceiptTimeNs::new(u64::MAX);
        assert_eq!(max.checked_add(Duration::from_nanos(1)), None);
        assert_eq!(
            ReceiptTimeNs::new(0).checked_add(Duration::from_secs(u64::MAX)),
            None
        );

        let zero = ExchangeTimeNs::new(0);
        assert_eq!(zero.checked_sub(Duration::from_nanos(1)), None);
    }

    #[test]
    fn paired_event_timestamps_compute_positive_and_negative_skew() {
        let ex = ExchangeTimeNs::new(1_000_000);
        let rx_after = ReceiptTimeNs::new(1_250_000);
        let rx_before = ReceiptTimeNs::new(900_000);

        assert_eq!(
            EventTimestamps::new(ex, rx_after).signed_transit_ns(),
            250_000
        );
        assert_eq!(
            EventTimestamps::new(ex, rx_before).signed_transit_ns(),
            -100_000
        );
    }
}
