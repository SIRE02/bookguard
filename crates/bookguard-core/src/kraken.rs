use std::borrow::Cow;
use std::error::Error;
use std::fmt;

use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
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

/// Builds a read-only Kraken WS v2 `book` channel subscription JSON message with an
/// explicit `req_id` for strict acknowledgement correlation.
pub fn kraken_subscribe_request_with_id(
    symbol: &Symbol,
    depth: usize,
    req_id: u64,
) -> Result<String, KrakenWireError> {
    let depth = validate_kraken_depth(depth)?;
    Ok(format!(
        r#"{{"method":"subscribe","params":{{"channel":"book","symbol":["{}"],"depth":{},"snapshot":true}},"req_id":{}}}"#,
        symbol.as_str(),
        depth,
        req_id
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

/// Builds a read-only Kraken WS v2 `book` channel unsubscription JSON message with an
/// explicit `req_id` for strict acknowledgement correlation.
pub fn kraken_unsubscribe_request_with_id(
    symbol: &Symbol,
    depth: usize,
    req_id: u64,
) -> Result<String, KrakenWireError> {
    let depth = validate_kraken_depth(depth)?;
    Ok(format!(
        r#"{{"method":"unsubscribe","params":{{"channel":"book","symbol":["{}"],"depth":{}}},"req_id":{}}}"#,
        symbol.as_str(),
        depth,
        req_id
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
        req_id: Option<u64>,
    },
    Ignored,
}

/// Parsed header returned by [`parse_kraken_v2_typed_into`] while levels are streamed
/// directly into caller-owned reusable `bids_out` / `asks_out` buffers.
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
        req_id: Option<u64>,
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
// Shared Strict JSON Token Validators (Identical Contract for Both Parsers)
// ============================================================================

fn parse_raw_json_string(raw: &RawValue, field: &'static str) -> Result<String, KrakenWireError> {
    let token = raw.get().trim();
    if !token.starts_with('"') {
        return Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected JSON string, found {token}"),
        });
    }
    serde_json::from_str::<String>(token).map_err(|e| KrakenWireError::InvalidField {
        field,
        detail: format!("invalid JSON string: {e}"),
    })
}

fn parse_raw_json_bool(raw: &RawValue, field: &'static str) -> Result<bool, KrakenWireError> {
    match raw.get().trim() {
        "true" => Ok(true),
        "false" => Ok(false),
        other => Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected boolean, found {other}"),
        }),
    }
}

fn parse_raw_json_u64(raw: &RawValue, field: &'static str) -> Result<u64, KrakenWireError> {
    let token = raw.get().trim();
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected non-negative integer, found {token}"),
        });
    }
    token
        .parse::<u64>()
        .map_err(|_| KrakenWireError::InvalidField {
            field,
            detail: format!("integer {token} overflows u64"),
        })
}

fn parse_raw_json_u32(raw: &RawValue, field: &'static str) -> Result<u32, KrakenWireError> {
    let token = raw.get().trim();
    if token.is_empty() || !token.bytes().all(|b| b.is_ascii_digit()) {
        return Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected non-negative integer, found {token}"),
        });
    }
    let n = token
        .parse::<u64>()
        .map_err(|_| KrakenWireError::InvalidField {
            field,
            detail: format!("integer {token} overflows u32"),
        })?;
    u32::try_from(n).map_err(|_| KrakenWireError::InvalidField {
        field,
        detail: format!("integer {n} overflows u32"),
    })
}

fn parse_raw_decimal(raw: &RawValue, field: &'static str) -> Result<Decimal, KrakenWireError> {
    let token = raw.get().trim();
    if let Some(stripped) = token.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        if stripped.contains('\\') {
            // Decode JSON escapes (e.g. `"1\u002e00"`) identically to `serde_json::Value`.
            let unescaped: String =
                serde_json::from_str(token).map_err(|e| KrakenWireError::InvalidField {
                    field,
                    detail: format!("invalid JSON string: {e}"),
                })?;
            Ok(Decimal::parse(&unescaped)?)
        } else {
            Ok(Decimal::parse(stripped)?)
        }
    } else if token.starts_with(|c: char| c.is_ascii_digit() || c == '-') {
        // Delegate numeric tokens (including negative numbers or exponents) directly to
        // `Decimal::parse` so error types match `parse_value_decimal` verbatim.
        Ok(Decimal::parse(token)?)
    } else {
        Err(KrakenWireError::InvalidField {
            field,
            detail: format!("expected decimal number or string, found {token}"),
        })
    }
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

fn parse_value_u64(val: &Value, field: &'static str) -> Result<u64, KrakenWireError> {
    val.as_u64().ok_or_else(|| KrakenWireError::InvalidField {
        field,
        detail: format!("expected non-negative integer, found {val}"),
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
                detail: format!("expected JSON string, found {method_val}"),
            })?
            .to_owned();
        let success_val = obj
            .get("success")
            .ok_or_else(|| KrakenWireError::InvalidField {
                field: "success",
                detail: "missing boolean `success` on method ack".to_owned(),
            })?;
        let success = success_val
            .as_bool()
            .ok_or_else(|| KrakenWireError::InvalidField {
                field: "success",
                detail: format!("expected boolean, found {success_val}"),
            })?;
        let error = match obj.get("error") {
            Some(Value::String(s)) => Some(s.clone()),
            Some(Value::Null) | None => None,
            Some(other) => {
                return Err(KrakenWireError::InvalidField {
                    field: "error",
                    detail: format!("expected JSON string, found {other}"),
                });
            }
        };
        let req_id = match obj.get("req_id") {
            Some(Value::Null) | None => None,
            Some(v) => Some(parse_value_u64(v, "req_id")?),
        };
        return Ok(KrakenBookMessage::Ack {
            method,
            success,
            error,
            req_id,
        });
    }

    let Some(channel_val) = obj.get("channel") else {
        return Ok(KrakenBookMessage::Ignored);
    };
    let channel = channel_val
        .as_str()
        .ok_or_else(|| KrakenWireError::InvalidField {
            field: "channel",
            detail: format!("expected JSON string, found {channel_val}"),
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
            let msg_type_val = obj
                .get("type")
                .ok_or_else(|| KrakenWireError::InvalidField {
                    field: "type",
                    detail: "missing string `type` on book message".to_owned(),
                })?;
            let msg_type = msg_type_val
                .as_str()
                .ok_or_else(|| KrakenWireError::InvalidField {
                    field: "type",
                    detail: format!("expected JSON string, found {msg_type_val}"),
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

            let sym_val = entry
                .get("symbol")
                .ok_or_else(|| KrakenWireError::InvalidField {
                    field: "symbol",
                    detail: "missing string `symbol`".to_owned(),
                })?;
            let sym_str = sym_val
                .as_str()
                .ok_or_else(|| KrakenWireError::InvalidField {
                    field: "symbol",
                    detail: format!("expected JSON string, found {sym_val}"),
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
                        detail: format!("expected JSON string, found {other}"),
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
// Optimized Typed Parser (Zero-`Value`, Streaming Borrowed `&RawValue` Visitors)
// ============================================================================

/// Strictly validates a top-level JSON object and captures raw token slices for
/// envelope fields without building a `serde_json::Value` AST or allocating field Strings.
struct EnvelopeFields<'a> {
    channel: Option<&'a RawValue>,
    msg_type: Option<&'a RawValue>,
    method: Option<&'a RawValue>,
    success: Option<&'a RawValue>,
    error: Option<&'a RawValue>,
    req_id: Option<&'a RawValue>,
    data: Option<&'a RawValue>,
}

struct EnvelopeVisitor;

impl<'de> Visitor<'de> for EnvelopeVisitor {
    type Value = Result<EnvelopeFields<'de>, KrakenWireError>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a top-level Kraken WS v2 JSON object")
    }

    fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
    where
        A: MapAccess<'de>,
    {
        let mut fields = EnvelopeFields {
            channel: None,
            msg_type: None,
            method: None,
            success: None,
            error: None,
            req_id: None,
            data: None,
        };
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            match key.as_ref() {
                "channel" => fields.channel = Some(map.next_value::<&'de RawValue>()?),
                "type" => fields.msg_type = Some(map.next_value::<&'de RawValue>()?),
                "method" => fields.method = Some(map.next_value::<&'de RawValue>()?),
                "success" => fields.success = Some(map.next_value::<&'de RawValue>()?),
                "error" => fields.error = Some(map.next_value::<&'de RawValue>()?),
                "req_id" => fields.req_id = Some(map.next_value::<&'de RawValue>()?),
                "data" => fields.data = Some(map.next_value::<&'de RawValue>()?),
                _ => {
                    let _ = map.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        Ok(Ok(fields))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Ok(Err(KrakenWireError::InvalidField {
            field: "root",
            detail: "expected top-level JSON object".to_owned(),
        }))
    }
}

/// Captures raw elements of `data` array to verify cardinality `== 1` BEFORE decoding fields.
struct DataArrayVisitor;

impl<'de> Visitor<'de> for DataArrayVisitor {
    type Value = Result<&'de RawValue, KrakenWireError>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON array with 1 book entry")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut count = 0usize;
        let mut first: Option<&'de RawValue> = None;
        while let Some(elem) = seq.next_element::<&'de RawValue>()? {
            if count == 0 {
                first = Some(elem);
            }
            count += 1;
        }
        if count != 1 {
            return Ok(Err(KrakenWireError::InvalidField {
                field: "data",
                detail: format!("expected exactly 1 book entry, found {count}"),
            }));
        }
        Ok(Ok(first.expect("count == 1")))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map
            .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
            .is_some()
        {}
        Ok(Err(KrakenWireError::InvalidField {
            field: "data",
            detail: "missing `data` array on book message".to_owned(),
        }))
    }
}

struct BookEntryRaw<'a> {
    symbol: Option<&'a RawValue>,
    checksum: Option<&'a RawValue>,
    timestamp: Option<&'a RawValue>,
    bids: Option<&'a RawValue>,
    asks: Option<&'a RawValue>,
}

struct BookEntryVisitor;

impl<'de> Visitor<'de> for BookEntryVisitor {
    type Value = Result<BookEntryRaw<'de>, KrakenWireError>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a Kraken WS v2 book entry object")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut raw = BookEntryRaw {
            symbol: None,
            checksum: None,
            timestamp: None,
            bids: None,
            asks: None,
        };
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            match key.as_ref() {
                "symbol" => raw.symbol = Some(map.next_value::<&'de RawValue>()?),
                "checksum" => raw.checksum = Some(map.next_value::<&'de RawValue>()?),
                "timestamp" => raw.timestamp = Some(map.next_value::<&'de RawValue>()?),
                "bids" => raw.bids = Some(map.next_value::<&'de RawValue>()?),
                "asks" => raw.asks = Some(map.next_value::<&'de RawValue>()?),
                _ => {
                    let _ = map.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        Ok(Ok(raw))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Ok(Err(KrakenWireError::InvalidField {
            field: "data[0]",
            detail: "expected book entry object".to_owned(),
        }))
    }
}

/// Strictly requires a JSON object `{"price": ..., "qty": ...}` (rejecting arrays like `[100, 1]`).
struct StrictLevelSeed {
    side_field: &'static str,
}

impl<'de> DeserializeSeed<'de> for StrictLevelSeed {
    type Value = Result<Level, KrakenWireError>;

    fn deserialize<D: de::Deserializer<'de>>(
        self,
        deserializer: D,
    ) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_any(StrictLevelVisitor {
            side_field: self.side_field,
        })
    }
}

struct StrictLevelVisitor {
    side_field: &'static str,
}

impl<'de> Visitor<'de> for StrictLevelVisitor {
    type Value = Result<Level, KrakenWireError>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a level object with `price` and `qty`")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        let mut price_raw: Option<&'de RawValue> = None;
        let mut qty_raw: Option<&'de RawValue> = None;
        while let Some(key) = map.next_key::<Cow<'de, str>>()? {
            match key.as_ref() {
                "price" => price_raw = Some(map.next_value::<&'de RawValue>()?),
                "qty" => qty_raw = Some(map.next_value::<&'de RawValue>()?),
                _ => {
                    let _ = map.next_value::<de::IgnoredAny>()?;
                }
            }
        }
        let Some(p_raw) = price_raw else {
            return Ok(Err(KrakenWireError::InvalidField {
                field: "price",
                detail: "missing level price".to_owned(),
            }));
        };
        let Some(q_raw) = qty_raw else {
            return Ok(Err(KrakenWireError::InvalidField {
                field: "qty",
                detail: "missing level qty".to_owned(),
            }));
        };
        let price_dec = match parse_raw_decimal(p_raw, "price") {
            Ok(d) => d,
            Err(e) => return Ok(Err(e)),
        };
        let price = match Price::new(price_dec) {
            Ok(p) => p,
            Err(e) => return Ok(Err(e.into())),
        };
        let qty_dec = match parse_raw_decimal(q_raw, "qty") {
            Ok(d) => d,
            Err(e) => return Ok(Err(e)),
        };
        Ok(Ok(Level::new(price, Quantity::new(qty_dec))))
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        while seq.next_element::<de::IgnoredAny>()?.is_some() {}
        Ok(Err(KrakenWireError::InvalidField {
            field: self.side_field,
            detail: "expected level object with `price` and `qty`".to_owned(),
        }))
    }
}

/// Streams a JSON array of level objects directly into a caller-owned `Vec<Level>`
/// without allocating any intermediate `Vec<RawLevel>` or `serde_json::Value`.
struct LevelsIntoVisitor<'b> {
    field: &'static str,
    out: &'b mut Vec<Level>,
}

impl<'de> Visitor<'de> for LevelsIntoVisitor<'_> {
    type Value = Result<(), KrakenWireError>;

    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a JSON array of levels")
    }

    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
        let mut first_err: Option<KrakenWireError> = None;
        while let Some(res) = seq.next_element_seed(StrictLevelSeed {
            side_field: self.field,
        })? {
            if first_err.is_none() {
                match res {
                    Ok(level) => self.out.push(level),
                    Err(e) => first_err = Some(e),
                }
            }
        }
        match first_err {
            Some(e) => Ok(Err(e)),
            None => Ok(Ok(())),
        }
    }

    fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
    fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
    fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
    fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
    fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
    fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
        while map
            .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
            .is_some()
        {}
        Ok(Err(KrakenWireError::InvalidField {
            field: self.field,
            detail: "expected JSON array of levels".to_owned(),
        }))
    }
}

fn parse_raw_levels_into(
    raw_opt: Option<&RawValue>,
    field: &'static str,
    out: &mut Vec<Level>,
) -> Result<(), KrakenWireError> {
    out.clear();
    let Some(raw) = raw_opt else {
        return Ok(());
    };
    let mut de = serde_json::Deserializer::from_str(raw.get());
    de::Deserializer::deserialize_any(&mut de, LevelsIntoVisitor { field, out })
        .map_err(|e| KrakenWireError::InvalidJson(e.to_string()))?
}

/// Extracts `data[0].system` if `data` is a JSON array whose first element is an object
/// containing a string `"system"` field, ignoring any remaining elements (even `null`) to
/// match `parse_kraken_v2_value` verbatim.
fn parse_status_system_raw(raw: &RawValue) -> Option<String> {
    struct StatusFirstElemVisitor;
    impl<'de> Visitor<'de> for StatusFirstElemVisitor {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("status entry object")
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut system = None;
            while let Some(key) = map.next_key::<Cow<'de, str>>()? {
                if key.as_ref() == "system" {
                    let val = map.next_value::<&'de RawValue>()?;
                    if let Ok(s) = parse_raw_json_string(val, "system") {
                        system = Some(s);
                    }
                } else {
                    let _ = map.next_value::<de::IgnoredAny>()?;
                }
            }
            Ok(system)
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            Ok(None)
        }
    }

    struct StatusArrayVisitor;
    impl<'de> Visitor<'de> for StatusArrayVisitor {
        type Value = Option<String>;
        fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str("status data array")
        }
        fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Self::Value, A::Error> {
            let first = seq.next_element::<&'de RawValue>()?;
            while seq.next_element::<de::IgnoredAny>()?.is_some() {}
            let Some(elem) = first else {
                return Ok(None);
            };
            let mut de = serde_json::Deserializer::from_str(elem.get());
            Ok(
                de::Deserializer::deserialize_any(&mut de, StatusFirstElemVisitor)
                    .ok()
                    .flatten(),
            )
        }
        fn visit_bool<E: de::Error>(self, _: bool) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_i64<E: de::Error>(self, _: i64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_u64<E: de::Error>(self, _: u64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_f64<E: de::Error>(self, _: f64) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_str<E: de::Error>(self, _: &str) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_unit<E: de::Error>(self) -> Result<Self::Value, E> {
            Ok(None)
        }
        fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            while map
                .next_entry::<de::IgnoredAny, de::IgnoredAny>()?
                .is_some()
            {}
            Ok(None)
        }
    }

    let mut de = serde_json::Deserializer::from_str(raw.get());
    de::Deserializer::deserialize_any(&mut de, StatusArrayVisitor)
        .ok()
        .flatten()
}

/// **Optimized typed parser (buffer-reusing hot path):** deserializes a raw Kraken WS v2
/// JSON frame using custom borrowed `&RawValue` visitors without constructing a
/// `serde_json::Value` AST, without allocating intermediate `Vec<RawLevel>` vectors,
/// and without per-price/qty `String` allocations on unescaped numeric/string tokens
/// (still constructing one owned validated [`Symbol`] per book frame).
///
/// Shares the exact same acceptance and error contract as [`parse_kraken_v2_value`].
pub fn parse_kraken_v2_typed_into(
    raw: &str,
    bids_out: &mut Vec<Level>,
    asks_out: &mut Vec<Level>,
) -> Result<KrakenBookHeader, KrakenWireError> {
    bids_out.clear();
    asks_out.clear();

    let mut de = serde_json::Deserializer::from_str(raw);
    let env_res = de::Deserializer::deserialize_any(&mut de, EnvelopeVisitor)
        .map_err(|e| KrakenWireError::InvalidJson(e.to_string()))?;
    de.end()
        .map_err(|e| KrakenWireError::InvalidJson(e.to_string()))?;
    let env = env_res?;

    if let Some(method_raw) = env.method {
        let method = parse_raw_json_string(method_raw, "method")?;
        let success_raw = env.success.ok_or_else(|| KrakenWireError::InvalidField {
            field: "success",
            detail: "missing boolean `success` on method ack".to_owned(),
        })?;
        let success = parse_raw_json_bool(success_raw, "success")?;
        let error = match env.error {
            None => None,
            Some(r) if r.get().trim() == "null" => None,
            Some(r) => Some(parse_raw_json_string(r, "error")?),
        };
        let req_id = match env.req_id {
            None => None,
            Some(r) if r.get().trim() == "null" => None,
            Some(r) => Some(parse_raw_json_u64(r, "req_id")?),
        };
        return Ok(KrakenBookHeader::Ack {
            method,
            success,
            error,
            req_id,
        });
    }

    let Some(channel_raw) = env.channel else {
        return Ok(KrakenBookHeader::Ignored);
    };
    let channel_tok = channel_raw.get().trim();
    // Fast path for common unescaped channel strings; fallback decodes escapes / rejects non-strings.
    let channel_owned;
    let channel_str: &str = match channel_tok
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
    {
        Some(inner) if !inner.contains('\\') => inner,
        _ => {
            channel_owned = parse_raw_json_string(channel_raw, "channel")?;
            &channel_owned
        }
    };

    match channel_str {
        "heartbeat" => Ok(KrakenBookHeader::Heartbeat),
        "status" => Ok(KrakenBookHeader::Status {
            system: env.data.and_then(parse_status_system_raw),
        }),
        "book" => {
            let msg_type_raw = env.msg_type.ok_or_else(|| KrakenWireError::InvalidField {
                field: "type",
                detail: "missing string `type` on book message".to_owned(),
            })?;
            let msg_type_tok = msg_type_raw.get().trim();
            let msg_type_owned;
            let msg_type: &str = match msg_type_tok
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
            {
                Some(inner) if !inner.contains('\\') => inner,
                _ => {
                    msg_type_owned = parse_raw_json_string(msg_type_raw, "type")?;
                    &msg_type_owned
                }
            };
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
            let mut data_de = serde_json::Deserializer::from_str(data_raw.get());
            let entry_raw = de::Deserializer::deserialize_any(&mut data_de, DataArrayVisitor)
                .map_err(|e| KrakenWireError::InvalidJson(e.to_string()))??;

            let mut entry_de = serde_json::Deserializer::from_str(entry_raw.get());
            let entry = de::Deserializer::deserialize_any(&mut entry_de, BookEntryVisitor)
                .map_err(|e| KrakenWireError::InvalidJson(e.to_string()))??;

            let sym_raw = entry.symbol.ok_or_else(|| KrakenWireError::InvalidField {
                field: "symbol",
                detail: "missing string `symbol`".to_owned(),
            })?;
            let sym_tok = sym_raw.get().trim();
            let sym_owned;
            let sym_str: &str = match sym_tok.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                Some(inner) if !inner.contains('\\') => inner,
                _ => {
                    sym_owned = parse_raw_json_string(sym_raw, "symbol")?;
                    &sym_owned
                }
            };
            let symbol = Symbol::parse(sym_str)?;

            let checksum_raw = entry
                .checksum
                .ok_or_else(|| KrakenWireError::InvalidField {
                    field: "checksum",
                    detail: "missing integer `checksum`".to_owned(),
                })?;
            let checksum = parse_raw_json_u32(checksum_raw, "checksum")?;

            let exchange_time = match entry.timestamp {
                None => None,
                Some(r) if r.get().trim() == "null" => None,
                Some(r) => {
                    let ts_tok = r.get().trim();
                    let ts_owned;
                    let ts_str: &str =
                        match ts_tok.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
                            Some(inner) if !inner.contains('\\') => inner,
                            _ => {
                                ts_owned = parse_raw_json_string(r, "timestamp")?;
                                &ts_owned
                            }
                        };
                    Some(parse_rfc3339_utc_ns(ts_str)?)
                }
            };

            parse_raw_levels_into(entry.bids, "bids", bids_out)?;
            parse_raw_levels_into(entry.asks, "asks", asks_out)?;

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
            req_id,
        } => Ok(KrakenBookMessage::Ack {
            method,
            success,
            error,
            req_id,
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
        let ack_json =
            r#"{"method":"subscribe","success":true,"req_id":7,"result":{"channel":"book"}}"#;
        let err_ack_json = r#"{"method":"unsubscribe","success":false,"req_id":9,"error":"Subscription not found"}"#;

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
            parse_kraken_v2_typed(ack_json).unwrap(),
            KrakenBookMessage::Ack {
                method: "subscribe".to_owned(),
                success: true,
                error: None,
                req_id: Some(7),
            }
        );
    }

    #[test]
    fn value_and_typed_parsers_have_identical_acceptance_and_error_contracts_on_edge_cases() {
        // Escaped decimal string AND escaped keys AND heterogeneous status array:
        // BOTH parsers must produce identical Ok results.
        for ok_case in [
            r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":"1\u002e00","qty":"2\u002e50"}],"checksum":1}]}"#,
            r#"{"ch\u0061nnel":"heartbeat"}"#,
            r#"{"channel":"book","type":"update","data":[{"sym\u0062ol":"BTC/USD","bids":[{"pr\u0069ce":100.50,"qty":1.0}],"checksum":1}]}"#,
            r#"{"channel":"status","data":[{"system":"online"},null]}"#,
        ] {
            let val_ok = parse_kraken_v2_value(ok_case).unwrap();
            let typed_ok = parse_kraken_v2_typed(ok_case).unwrap();
            assert_eq!(val_ok, typed_ok, "mismatch on {ok_case}");
        }

        // Edge-case rejections: BOTH must fail with the exact same variant and field name.
        let cases: &[(&str, &str)] = &[
            (
                r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[],"checksum":-1}]}"#,
                "checksum",
            ),
            (
                r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[],"checksum":1.5}]}"#,
                "checksum",
            ),
            (
                r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":null,"checksum":1}]}"#,
                "bids",
            ),
            (
                r#"{"channel":"book","type":"update","data":[{"bids":[],"checksum":1}]}"#,
                "symbol",
            ),
            (r#"{"channel":null}"#, "channel"),
            (
                r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[[100,1]],"checksum":1}]}"#,
                "bids",
            ),
            // Cardinality != 1 checked BEFORE validating entry fields.
            (
                r#"{"channel":"book","type":"update","data":[{"bad":1},{"bad":2}]}"#,
                "data",
            ),
            (r#"[1,2,3]"#, "root"),
        ];

        for (raw, expected_field) in cases {
            let err_val = parse_kraken_v2_value(raw).unwrap_err();
            let err_typed = parse_kraken_v2_typed(raw).unwrap_err();
            match (&err_val, &err_typed) {
                (
                    KrakenWireError::InvalidField { field: f1, .. },
                    KrakenWireError::InvalidField { field: f2, .. },
                ) => {
                    assert_eq!(f1, expected_field, "value field mismatch for {raw}");
                    assert_eq!(f2, expected_field, "typed field mismatch for {raw}");
                }
                _ => panic!(
                    "expected matching InvalidField({expected_field:?}) for {raw}, got value={err_val:?} typed={err_typed:?}"
                ),
            }
        }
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
        assert_eq!(
            parse_rfc3339_utc_ns("1970-01-01T05:30:00+05:30").unwrap(),
            ExchangeTimeNs::new(0)
        );

        for bad in [
            "2023-02-29T00:00:00Z",
            "2026-13-01T00:00:00Z",
            "2026-01-01T24:00:00Z",
            "2026-01-01T00:00:00.1234567890Z",
            "2026-01-01 00:00:00Z",
            "1969-12-31T23:59:59Z",
        ] {
            assert!(
                parse_rfc3339_utc_ns(bad).is_err(),
                "expected invalid timestamp {bad:?} to fail"
            );
        }
    }

    #[test]
    fn subscribe_and_unsubscribe_builders_validate_depth_and_req_id() {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let sub = kraken_subscribe_request_with_id(&sym, 10, 42).unwrap();
        assert!(sub.contains(r#""method":"subscribe""#));
        assert!(sub.contains(r#""symbol":["BTC/USD"]"#));
        assert!(sub.contains(r#""depth":10"#));
        assert!(sub.contains(r#""snapshot":true"#));
        assert!(sub.contains(r#""req_id":42"#));

        let unsub = kraken_unsubscribe_request_with_id(&sym, 25, 43).unwrap();
        assert!(unsub.contains(r#""method":"unsubscribe""#));
        assert!(unsub.contains(r#""depth":25"#));
        assert!(unsub.contains(r#""req_id":43"#));

        assert!(matches!(
            kraken_subscribe_request(&sym, 15),
            Err(KrakenWireError::UnsupportedDepth { depth: 15 })
        ));
    }
}
