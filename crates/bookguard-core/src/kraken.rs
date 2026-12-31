use std::borrow::Cow;
use std::error::Error;
use std::fmt;

use serde::Deserialize;
use serde_json::Value;
use serde_json::value::RawValue;

use crate::book::{Level, Price, Quantity, Symbol};
use crate::decimal::Decimal;
use crate::error::BookError;
use crate::state::EngineEvent;
use crate::time::{EventTimestamps, ExchangeTimeNs, ReceiptTimeNs};

/// Official public read-only Kraken WebSocket v2 endpoint (unauthenticated).
pub const KRAKEN_WS_V2_URL: &str = "wss://ws.kraken.com/v2";

/// Official book depths supported by Kraken WebSocket v2 `book` channel.
pub const KRAKEN_SUPPORTED_DEPTHS: [usize; 5] = [10, 25, 100, 500, 1000];

/// Errors produced when parsing or validating Kraken WebSocket v2 wire messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrakenWireError {
    InvalidJson(String),
    InvalidField { field: &'static str, detail: String },
    InvalidTimestamp { input: String },
    UnsupportedDepth { depth: usize },
    Book(BookError),
}

impl fmt::Display for KrakenWireError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::InvalidJson(detail) => write!(f, "invalid Kraken WS v2 JSON: {detail}"),
            Self::InvalidField { field, detail } => {
                write!(f, "invalid Kraken WS v2 field `{field}`: {detail}")
            }
            Self::InvalidTimestamp { input } => {
                write!(f, "invalid RFC3339 timestamp: {input:?}")
            }
            Self::UnsupportedDepth { depth } => write!(
                f,
                "unsupported Kraken WS v2 book depth {depth} (expected one of 10, 25, 100, 500, 1000)"
            ),
            Self::Book(err) => write!(f, "Kraken WS v2 book domain error: {err}"),
        }
    }
}

impl Error for KrakenWireError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Book(err) => Some(err),
            _ => None,
        }
    }
}

impl From<BookError> for KrakenWireError {
    fn from(err: BookError) -> Self {
        Self::Book(err)
    }
}

/// Validates that `depth` is one of Kraken WS v2's supported book depths.
pub fn validate_kraken_depth(depth: usize) -> Result<usize, KrakenWireError> {
    if KRAKEN_SUPPORTED_DEPTHS.contains(&depth) {
        Ok(depth)
    } else {
        Err(KrakenWireError::UnsupportedDepth { depth })
    }
}

/// Builds a read-only Kraken WS v2 `book` channel subscription JSON message.
pub fn kraken_subscribe_request(symbol: &Symbol, depth: usize) -> Result<String, KrakenWireError> {
    let depth = validate_kraken_depth(depth)?;
    Ok(format!(
        r#"{{"method":"subscribe","params":{{"channel":"book","symbol":["{}"],"depth":{},"snapshot":true}}}}"#,
        symbol.as_str(),
        depth
    ))
}

/// Builds a read-only Kraken WS v2 `book` channel unsubscription JSON message
/// used during automatic resync after invalidation.
pub fn kraken_unsubscribe_request(
    symbol: &Symbol,
    depth: usize,
) -> Result<String, KrakenWireError> {
    let depth = validate_kraken_depth(depth)?;
    Ok(format!(
        r#"{{"method":"unsubscribe","params":{{"channel":"book","symbol":["{}"],"depth":{}}}}}"#,
        symbol.as_str(),
        depth
    ))
}

/// Parsed Kraken WS v2 `book` snapshot or incremental update payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KrakenBookPayload {
    pub symbol: Symbol,
    pub bids: Vec<Level>,
    pub asks: Vec<Level>,
    pub checksum: u32,
    pub exchange_time: Option<ExchangeTimeNs>,
}

impl KrakenBookPayload {
    /// Converts this wire payload into a core [`EngineEvent::Snapshot`] or [`EngineEvent::Delta`].
    ///
    /// When Kraken omits `timestamp` (common on initial `snapshot` frames), falls back
    /// deterministically to `receipt.as_nanos()` for `exchange` time.
    #[must_use]
    pub fn into_engine_event(self, is_snapshot: bool, receipt: ReceiptTimeNs) -> EngineEvent {
        let exchange = self
            .exchange_time
            .unwrap_or_else(|| ExchangeTimeNs::new(receipt.as_nanos()));
        let timestamps = EventTimestamps::new(exchange, receipt);
        if is_snapshot {
            EngineEvent::Snapshot {
                symbol: self.symbol,
                timestamps,
                bids: self.bids,
                asks: self.asks,
                checksum: self.checksum,
            }
        } else {
            EngineEvent::Delta {
                symbol: self.symbol,
                timestamps,
                bids: self.bids,
                asks: self.asks,
                checksum: self.checksum,
            }
        }
    }
}

/// Decoded Kraken WebSocket v2 message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrakenBookMessage {
    Snapshot(KrakenBookPayload),
    Update(KrakenBookPayload),
    Heartbeat,
    Status {
        system: Option<String>,
    },
    Ack {
        method: String,
        success: bool,
        error: Option<String>,
    },
    Ignored,
}

/// Lightweight parsed header for zero-allocation hot-path [`parse_kraken_v2_typed_into`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KrakenBookHeader {
    Snapshot {
        symbol: Symbol,
        checksum: u32,
        exchange_time: Option<ExchangeTimeNs>,
    },
    Update {
        symbol: Symbol,
        checksum: u32,
        exchange_time: Option<ExchangeTimeNs>,
    },
    Heartbeat,
    Status {
        system: Option<String>,
    },
    Ack {
        method: String,
        success: bool,
        error: Option<String>,
    },
    Ignored,
}

/// Parses an RFC3339 timestamp (`YYYY-MM-DDTHH:MM:SS(.frac)?(Z|±HH:MM)`) into
/// UTC nanoseconds since the Unix epoch (`1970-01-01T00:00:00Z`) using exact
/// integer calendar math with zero external date/time crates.
pub fn parse_rfc3339_utc_ns(input: &str) -> Result<ExchangeTimeNs, KrakenWireError> {
    let bytes = input.as_bytes();
    if bytes.len() < 20 {
        return Err(KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        });
    }

    let parse_u32 = |range: std::ops::Range<usize>| -> Result<u32, KrakenWireError> {
        let slice = &bytes[range];
        if !slice.iter().all(u8::is_ascii_digit) {
            return Err(KrakenWireError::InvalidTimestamp {
                input: input.to_owned(),
            });
        }
        let mut acc = 0u32;
        for &b in slice {
            acc = acc * 10 + u32::from(b - b'0');
        }
        Ok(acc)
    };

    if bytes[4] != b'-'
        || bytes[7] != b'-'
        || (bytes[10] != b'T' && bytes[10] != b't')
        || bytes[13] != b':'
        || bytes[16] != b':'
    {
        return Err(KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        });
    }

    let year = parse_u32(0..4)? as i64;
    let month = parse_u32(5..7)?;
    let day = parse_u32(8..10)?;
    let hour = parse_u32(11..13)?;
    let minute = parse_u32(14..16)?;
    let second = parse_u32(17..19)?;

    if !(1..=12).contains(&month) || hour > 23 || minute > 59 || second > 59 {
        return Err(KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        });
    }

    let max_day = days_in_month(year, month);
    if day < 1 || day > max_day {
        return Err(KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        });
    }

    let mut pos = 19usize;
    let mut nanos: u64 = 0;

    if pos < bytes.len() && bytes[pos] == b'.' {
        pos += 1;
        let frac_start = pos;
        while pos < bytes.len() && bytes[pos].is_ascii_digit() {
            pos += 1;
        }
        let frac_len = pos - frac_start;
        if frac_len == 0 || frac_len > 9 {
            return Err(KrakenWireError::InvalidTimestamp {
                input: input.to_owned(),
            });
        }
        let mut scale = 100_000_000u64;
        for &b in &bytes[frac_start..pos] {
            nanos += u64::from(b - b'0') * scale;
            scale /= 10;
        }
    }

    let offset_secs: i64 = match bytes.get(pos) {
        Some(b'Z' | b'z') if pos + 1 == bytes.len() => 0,
        Some(sign @ (b'+' | b'-')) if pos + 6 == bytes.len() && bytes[pos + 3] == b':' => {
            let off_h = parse_u32((pos + 1)..(pos + 3))?;
            let off_m = parse_u32((pos + 4)..(pos + 6))?;
            if off_h > 23 || off_m > 59 {
                return Err(KrakenWireError::InvalidTimestamp {
                    input: input.to_owned(),
                });
            }
            let total = i64::from(off_h) * 3_600 + i64::from(off_m) * 60;
            if *sign == b'+' { total } else { -total }
        }
        _ => {
            return Err(KrakenWireError::InvalidTimestamp {
                input: input.to_owned(),
            });
        }
    };

    let days = days_from_civil(year, month, day);
    let secs_local = days
        .checked_mul(86_400)
        .and_then(|s| {
            s.checked_add(i64::from(hour) * 3_600 + i64::from(minute) * 60 + i64::from(second))
        })
        .ok_or_else(|| KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        })?;
    let secs_utc =
        secs_local
            .checked_sub(offset_secs)
            .ok_or_else(|| KrakenWireError::InvalidTimestamp {
                input: input.to_owned(),
            })?;
    if secs_utc < 0 {
        return Err(KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        });
    }

    let total_ns = (secs_utc as u64)
        .checked_mul(1_000_000_000)
        .and_then(|s| s.checked_add(nanos))
        .ok_or_else(|| KrakenWireError::InvalidTimestamp {
            input: input.to_owned(),
        })?;

    Ok(ExchangeTimeNs::new(total_ns))
}

fn is_leap_year(year: i64) -> bool {
    (year % 4 == 0 && year % 100 != 0) || (year % 400 == 0)
}

fn days_in_month(year: i64, month: u32) -> u32 {
    match month {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 => {
            if is_leap_year(year) {
                29
            } else {
                28
            }
        }
        _ => 0,
    }
}

/// Howard Hinnant's exact civil-date to days-since-Unix-epoch (`1970-01-01 = 0`) formula.
fn days_from_civil(year: i64, month: u32, day: u32) -> i64 {
    let y = year - i64::from(month <= 2);
    let era = y.div_euclid(400);
    let yoe = y - era * 400; // [0, 399]
    let m = i64::from(month);
    let doy = (153 * (m + if m > 2 { -3 } else { 9 }) + 2) / 5 + i64::from(day) - 1; // [0, 365]
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy; // [0, 146096]
    era * 146_097 + doe - 719_468
}

// ============================================================================
// Baseline Parser (`serde_json::Value` + `arbitrary_precision`)
// ============================================================================

fn parse_value_decimal(val: &Value, field: &'static str) -> Result<Decimal, KrakenWireError> {
    match val {
        Value::Number(n) => Ok(Decimal::parse(n.as_str())?),
        Value::String(s) => Ok(Decimal::parse(s)?),
        other => Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected decimal number or string, found {other}"),
        }),
    }
}

fn parse_value_levels(
    val: Option<&Value>,
    field: &'static str,
) -> Result<Vec<Level>, KrakenWireError> {
    let Some(v) = val else {
        return Ok(Vec::new());
    };
    let arr = v.as_array().ok_or_else(|| KrakenWireError::InvalidField {
        field,
        detail: "expected JSON array of levels".to_owned(),
    })?;
    let mut out = Vec::with_capacity(arr.len());
    for item in arr {
        let obj = item
            .as_object()
            .ok_or_else(|| KrakenWireError::InvalidField {
                field,
                detail: "expected level object with `price` and `qty`".to_owned(),
            })?;
        let price_val = obj
            .get("price")
            .ok_or_else(|| KrakenWireError::InvalidField {
                field: "price",
                detail: "missing level price".to_owned(),
            })?;
        let qty_val = obj
            .get("qty")
            .ok_or_else(|| KrakenWireError::InvalidField {
                field: "qty",
                detail: "missing level qty".to_owned(),
            })?;
        let price = Price::new(parse_value_decimal(price_val, "price")?)?;
        let qty = Quantity::new(parse_value_decimal(qty_val, "qty")?);
        out.push(Level::new(price, qty));
    }
    Ok(out)
}

fn parse_value_u32(val: &Value, field: &'static str) -> Result<u32, KrakenWireError> {
    let n = val.as_u64().ok_or_else(|| KrakenWireError::InvalidField {
        field,
        detail: format!("expected non-negative integer, found {val}"),
    })?;
    u32::try_from(n).map_err(|_| KrakenWireError::InvalidField {
        field,
        detail: format!("integer {n} overflows u32"),
    })
}

/// **Baseline parser:** parses a raw Kraken WS v2 JSON frame through a dynamic
/// `serde_json::Value` tree (with `arbitrary_precision` preserving exact trailing zeros).
pub fn parse_kraken_v2_value(raw: &str) -> Result<KrakenBookMessage, KrakenWireError> {
    let root: Value =
        serde_json::from_str(raw).map_err(|e| KrakenWireError::InvalidJson(e.to_string()))?;
    let obj = root
        .as_object()
        .ok_or_else(|| KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        })?;

    if let Some(method_val) = obj.get("method") {
        let method = method_val
            .as_str()
            .ok_or_else(|| KrakenWireError::InvalidField {
                field: "method",
                detail: "expected string".to_owned(),
            })?
            .to_owned();
        let success = obj.get("success").and_then(Value::as_bool).ok_or_else(|| {
            KrakenWireError::InvalidField {
                field: "success",
                detail: "missing boolean `success` on method ack".to_owned(),
            }
        })?;
        let error = match obj.get("error") {
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Null) | None => None,
            Some(other) => {
                return Err(KrakenWireError::InvalidField {
                    field: "error",
                    detail: format!("expected string error message, found {other}"),
                });
            }
        };
        return Ok(KrakenBookMessage::Ack {
            method,
            success,
            error,
        });
    }

    let Some(channel_val) = obj.get("channel") else {
        return Ok(KrakenBookMessage::Ignored);
    };
    let channel = channel_val
        .as_str()
        .ok_or_else(|| KrakenWireError::InvalidField {
            field: "channel",
            detail: "expected string".to_owned(),
        })?;

    match channel {
        "heartbeat" => Ok(KrakenBookMessage::Heartbeat),
        "status" => {
            let system = obj
                .get("data")
                .and_then(Value::as_array)
                .and_then(|arr| arr.first())
                .and_then(Value::as_object)
                .and_then(|entry| entry.get("system"))
                .and_then(Value::as_str)
                .map(ToOwned::to_owned);
            Ok(KrakenBookMessage::Status { system })
        }
        "book" => {
            let msg_type = obj.get("type").and_then(Value::as_str).ok_or_else(|| {
                KrakenWireError::InvalidField {
                    field: "type",
                    detail: "missing string `type` on book message".to_owned(),
                }
            })?;
            let is_snapshot = match msg_type {
                "snapshot" => true,
                "update" => false,
                other => {
                    return Err(KrakenWireError::InvalidField {
                        field: "type",
                        detail: format!("unexpected book message type {other:?}"),
                    });
                }
            };

            let data = obj.get("data").and_then(Value::as_array).ok_or_else(|| {
                KrakenWireError::InvalidField {
                    field: "data",
                    detail: "missing `data` array on book message".to_owned(),
                }
            })?;
            if data.len() != 1 {
                return Err(KrakenWireError::InvalidField {
                    field: "data",
                    detail: format!("expected exactly 1 book entry, found {}", data.len()),
                });
            }
            let entry = data[0]
                .as_object()
                .ok_or_else(|| KrakenWireError::InvalidField {
                    field: "data[0]",
                    detail: "expected book entry object".to_owned(),
                })?;

            let sym_str = entry.get("symbol").and_then(Value::as_str).ok_or_else(|| {
                KrakenWireError::InvalidField {
                    field: "symbol",
                    detail: "missing string `symbol`".to_owned(),
                }
            })?;
            let symbol = Symbol::parse(sym_str)?;

            let checksum_val =
                entry
                    .get("checksum")
                    .ok_or_else(|| KrakenWireError::InvalidField {
                        field: "checksum",
                        detail: "missing integer `checksum`".to_owned(),
                    })?;
            let checksum = parse_value_u32(checksum_val, "checksum")?;

            let exchange_time = match entry.get("timestamp") {
                Some(Value::String(ts)) => Some(parse_rfc3339_utc_ns(ts)?),
                Some(Value::Null) | None => None,
                Some(other) => {
                    return Err(KrakenWireError::InvalidField {
                        field: "timestamp",
                        detail: format!("expected RFC3339 string, found {other}"),
                    });
                }
            };

            let bids = parse_value_levels(entry.get("bids"), "bids")?;
            let asks = parse_value_levels(entry.get("asks"), "asks")?;

            let payload = KrakenBookPayload {
                symbol,
                bids,
                asks,
                checksum,
                exchange_time,
            };
            if is_snapshot {
                Ok(KrakenBookMessage::Snapshot(payload))
            } else {
                Ok(KrakenBookMessage::Update(payload))
            }
        }
        _ => Ok(KrakenBookMessage::Ignored),
    }
}

// ============================================================================
// Optimized Typed Parser (Zero-`Value` Borrowed `&RawValue`)
// ============================================================================

#[derive(Deserialize)]
struct RawEnvelope<'a> {
    #[serde(borrow)]
    channel: Option<Cow<'a, str>>,
    #[serde(rename = "type", borrow)]
    msg_type: Option<Cow<'a, str>>,
    #[serde(borrow)]
    method: Option<Cow<'a, str>>,
    success: Option<bool>,
    #[serde(borrow)]
    error: Option<Cow<'a, str>>,
    #[serde(borrow)]
    data: Option<&'a RawValue>,
}

#[derive(Deserialize)]
struct RawStatusEntry<'a> {
    #[serde(borrow)]
    system: Option<Cow<'a, str>>,
}

#[derive(Deserialize)]
struct RawLevel<'a> {
    #[serde(borrow)]
    price: &'a RawValue,
    #[serde(borrow)]
    qty: &'a RawValue,
}

#[derive(Deserialize)]
struct RawBookEntry<'a> {
    #[serde(borrow)]
    symbol: Cow<'a, str>,
    #[serde(default, borrow)]
    bids: Vec<RawLevel<'a>>,
    #[serde(default, borrow)]
    asks: Vec<RawLevel<'a>>,
    checksum: u64,
    #[serde(default, borrow)]
    timestamp: Option<Cow<'a, str>>,
}

fn parse_raw_decimal(raw: &RawValue, field: &'static str) -> Result<Decimal, KrakenWireError> {
    let token = raw.get().trim();
    if let Some(stripped) = token.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        if stripped.contains('\\') {
            return Err(KrakenWireError::InvalidField {
                field,
                detail: format!("unexpected escape sequence in decimal string {token}"),
            });
        }
        Ok(Decimal::parse(stripped)?)
    } else if token.starts_with(|c: char| c.is_ascii_digit()) {
        Ok(Decimal::parse(token)?)
    } else {
        Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected decimal number or string, found {token}"),
        })
    }
}

fn decode_raw_levels(
    raw_levels: &[RawLevel<'_>],
    out: &mut Vec<Level>,
) -> Result<(), KrakenWireError> {
    out.clear();
    if out.capacity() < raw_levels.len() {
        out.reserve(raw_levels.len() - out.capacity());
    }
    for rl in raw_levels {
        let price = Price::new(parse_raw_decimal(rl.price, "price")?)?;
        let qty = Quantity::new(parse_raw_decimal(rl.qty, "qty")?);
        out.push(Level::new(price, qty));
    }
    Ok(())
}

/// **Optimized typed parser (buffer-reusing hot path):** deserializes a raw Kraken WS v2
/// JSON frame directly with borrowed `&RawValue` numeric slices (zero `serde_json::Value`
/// AST allocation, zero `String` allocation per price/qty), writing parsed levels into
/// caller-owned reusable `bids_out` / `asks_out` buffers.
pub fn parse_kraken_v2_typed_into(
    raw: &str,
    bids_out: &mut Vec<Level>,
    asks_out: &mut Vec<Level>,
) -> Result<KrakenBookHeader, KrakenWireError> {
    bids_out.clear();
    asks_out.clear();

    let env: RawEnvelope<'_> =
        serde_json::from_str(raw).map_err(|e| KrakenWireError::InvalidJson(e.to_string()))?;

    if let Some(method) = env.method {
        let success = env.success.ok_or_else(|| KrakenWireError::InvalidField {
            field: "success",
            detail: "missing boolean `success` on method ack".to_owned(),
        })?;
        return Ok(KrakenBookHeader::Ack {
            method: method.into_owned(),
            success,
            error: env.error.map(Cow::into_owned),
        });
    }

    let Some(channel) = env.channel else {
        return Ok(KrakenBookHeader::Ignored);
    };

    match channel.as_ref() {
        "heartbeat" => Ok(KrakenBookHeader::Heartbeat),
        "status" => {
            let system = env
                .data
                .and_then(|d| serde_json::from_str::<Vec<RawStatusEntry<'_>>>(d.get()).ok())
                .and_then(|mut v| v.drain(..).next())
                .and_then(|e| e.system)
                .map(Cow::into_owned);
            Ok(KrakenBookHeader::Status { system })
        }
        "book" => {
            let msg_type =
                env.msg_type
                    .as_deref()
                    .ok_or_else(|| KrakenWireError::InvalidField {
                        field: "type",
                        detail: "missing string `type` on book message".to_owned(),
                    })?;
            let is_snapshot = match msg_type {
                "snapshot" => true,
                "update" => false,
                other => {
                    return Err(KrakenWireError::InvalidField {
                        field: "type",
                        detail: format!("unexpected book message type {other:?}"),
                    });
                }
            };

            let data_raw = env.data.ok_or_else(|| KrakenWireError::InvalidField {
                field: "data",
                detail: "missing `data` array on book message".to_owned(),
            })?;
            let entries: Vec<RawBookEntry<'_>> =
                serde_json::from_str(data_raw.get()).map_err(|e| {
                    KrakenWireError::InvalidField {
                        field: "data",
                        detail: e.to_string(),
                    }
                })?;
            if entries.len() != 1 {
                return Err(KrakenWireError::InvalidField {
                    field: "data",
                    detail: format!("expected exactly 1 book entry, found {}", entries.len()),
                });
            }
            let entry = &entries[0];
            let symbol = Symbol::parse(entry.symbol.as_ref())?;
            let checksum =
                u32::try_from(entry.checksum).map_err(|_| KrakenWireError::InvalidField {
                    field: "checksum",
                    detail: format!("integer {} overflows u32", entry.checksum),
                })?;
            let exchange_time = match entry.timestamp.as_deref() {
                Some(ts) => Some(parse_rfc3339_utc_ns(ts)?),
                None => None,
            };

            decode_raw_levels(&entry.bids, bids_out)?;
            decode_raw_levels(&entry.asks, asks_out)?;

            if is_snapshot {
                Ok(KrakenBookHeader::Snapshot {
                    symbol,
                    checksum,
                    exchange_time,
                })
            } else {
                Ok(KrakenBookHeader::Update {
                    symbol,
                    checksum,
                    exchange_time,
                })
            }
        }
        _ => Ok(KrakenBookHeader::Ignored),
    }
}

/// **Optimized typed parser:** ergonomic wrapper around [`parse_kraken_v2_typed_into`]
/// returning an owned [`KrakenBookMessage`] strictly equivalent to [`parse_kraken_v2_value`].
pub fn parse_kraken_v2_typed(raw: &str) -> Result<KrakenBookMessage, KrakenWireError> {
    let mut bids = Vec::new();
    let mut asks = Vec::new();
    match parse_kraken_v2_typed_into(raw, &mut bids, &mut asks)? {
        KrakenBookHeader::Snapshot {
            symbol,
            checksum,
            exchange_time,
        } => Ok(KrakenBookMessage::Snapshot(KrakenBookPayload {
            symbol,
            bids,
            asks,
            checksum,
            exchange_time,
        })),
        KrakenBookHeader::Update {
            symbol,
            checksum,
            exchange_time,
        } => Ok(KrakenBookMessage::Update(KrakenBookPayload {
            symbol,
            bids,
            asks,
            checksum,
            exchange_time,
        })),
        KrakenBookHeader::Heartbeat => Ok(KrakenBookMessage::Heartbeat),
        KrakenBookHeader::Status { system } => Ok(KrakenBookMessage::Status { system }),
        KrakenBookHeader::Ack {
            method,
            success,
            error,
        } => Ok(KrakenBookMessage::Ack {
            method,
            success,
            error,
        }),
        KrakenBookHeader::Ignored => Ok(KrakenBookMessage::Ignored),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::book::OrderBook;
    use crate::checksum::verify_kraken_crc32;

    #[test]
    fn value_and_typed_parsers_preserve_exact_trailing_zeros_on_json_numbers_and_match_crc32() {
        // Real Kraken WS v2 numeric JSON encoding (unquoted JSON numbers with trailing zeros).
        let snap_json = r#"{
            "channel": "book",
            "type": "snapshot",
            "data": [{
                "symbol": "BTC/USD",
                "bids": [
                    {"price": 95000.10, "qty": 1.25000000},
                    {"price": 94999.50, "qty": 2.50000000}
                ],
                "asks": [
                    {"price": 95000.20, "qty": 0.00450000},
                    {"price": 95001.00, "qty": 3.00000000}
                ],
                "checksum": 1918262007,
                "timestamp": "2026-03-30T12:34:56.789123Z"
            }]
        }"#;

        let msg_val = parse_kraken_v2_value(snap_json).expect("value parser should succeed");
        let msg_typed = parse_kraken_v2_typed(snap_json).expect("typed parser should succeed");
        assert_eq!(msg_val, msg_typed);

        let KrakenBookMessage::Snapshot(payload) = msg_typed else {
            panic!("expected Snapshot");
        };
        // Exact trailing zeros must be preserved verbatim.
        assert_eq!(payload.bids[0].price.to_string(), "95000.10");
        assert_eq!(payload.bids[0].qty.to_string(), "1.25000000");
        assert_eq!(payload.asks[0].price.to_string(), "95000.20");
        assert_eq!(payload.asks[0].qty.to_string(), "0.00450000");

        let mut book = OrderBook::new(payload.symbol.clone(), Some(10)).unwrap();
        book.apply_snapshot(payload.bids, payload.asks).unwrap();
        assert!(verify_kraken_crc32(&book, payload.checksum).is_ok());
    }

    #[test]
    fn parses_update_with_omitted_side_heartbeat_status_and_ack_identically() {
        let update_json = r#"{
            "channel": "book",
            "type": "update",
            "data": [{
                "symbol": "BTC/USD",
                "bids": [{"price": 95000.15, "qty": 0.0}],
                "checksum": 42,
                "timestamp": "2026-03-30T12:34:57.000000001Z"
            }]
        }"#;
        let hb_json = r#"{"channel":"heartbeat"}"#;
        let status_json = r#"{"channel":"status","type":"update","data":[{"system":"online"}]}"#;
        let ack_json = r#"{"method":"subscribe","success":true,"result":{"channel":"book"}}"#;
        let err_ack_json =
            r#"{"method":"subscribe","success":false,"error":"Currency pair not supported"}"#;

        for raw in [update_json, hb_json, status_json, ack_json, err_ack_json] {
            let a = parse_kraken_v2_value(raw).unwrap();
            let b = parse_kraken_v2_typed(raw).unwrap();
            assert_eq!(a, b);
        }

        assert_eq!(
            parse_kraken_v2_typed(hb_json).unwrap(),
            KrakenBookMessage::Heartbeat
        );
        assert_eq!(
            parse_kraken_v2_typed(status_json).unwrap(),
            KrakenBookMessage::Status {
                system: Some("online".to_owned())
            }
        );
    }

    #[test]
    fn rfc3339_utc_timestamp_parser_handles_leap_years_fractions_offsets_and_rejects_invalid() {
        assert_eq!(
            parse_rfc3339_utc_ns("1970-01-01T00:00:00Z").unwrap(),
            ExchangeTimeNs::new(0)
        );
        assert_eq!(
            parse_rfc3339_utc_ns("1970-01-01T00:00:01.5Z").unwrap(),
            ExchangeTimeNs::new(1_500_000_000)
        );
        assert_eq!(
            parse_rfc3339_utc_ns("2024-02-29T00:00:00.123456789Z").unwrap(),
            ExchangeTimeNs::new(1_709_164_800_123_456_789)
        );
        // Offset +05:30 equals UTC minus 5h30m.
        assert_eq!(
            parse_rfc3339_utc_ns("1970-01-01T05:30:00+05:30").unwrap(),
            ExchangeTimeNs::new(0)
        );

        for bad in [
            "2023-02-29T00:00:00Z",            // non-leap year
            "2026-13-01T00:00:00Z",            // bad month
            "2026-01-01T24:00:00Z",            // bad hour
            "2026-01-01T00:00:00.1234567890Z", // >9 fractional digits
            "2026-01-01 00:00:00Z",            // missing T
            "1969-12-31T23:59:59Z",            // pre-epoch
        ] {
            assert!(
                parse_rfc3339_utc_ns(bad).is_err(),
                "expected invalid timestamp {bad:?} to fail"
            );
        }
    }

    #[test]
    fn subscribe_and_unsubscribe_builders_validate_depth() {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let sub = kraken_subscribe_request(&sym, 10).unwrap();
        assert!(sub.contains(r#""method":"subscribe""#));
        assert!(sub.contains(r#""symbol":["BTC/USD"]"#));
        assert!(sub.contains(r#""depth":10"#));
        assert!(sub.contains(r#""snapshot":true"#));

        let unsub = kraken_unsubscribe_request(&sym, 25).unwrap();
        assert!(unsub.contains(r#""method":"unsubscribe""#));
        assert!(unsub.contains(r#""depth":25"#));

        assert!(matches!(
            kraken_subscribe_request(&sym, 15),
            Err(KrakenWireError::UnsupportedDepth { depth: 15 })
        ));
    }
}
