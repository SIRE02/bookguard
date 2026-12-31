use std::error::Error;
use std::fmt;
use std::fs::{File, OpenOptions, TryLockError};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

use crc32fast::Hasher as Crc32Hasher;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::VERSION;
use crate::book::{Level, Symbol};
use crate::error::BookError;
use crate::state::EngineEvent;
use crate::time::{EventTimestamps, ExchangeTimeNs, ReceiptTimeNs};

/// 4-byte file header magic for BookGuard binary capture journals (`"BGJL"`).
pub const JOURNAL_MAGIC: [u8; 4] = *b"BGJL";

/// Binary journal container format version.
pub const JOURNAL_VERSION: u16 = 1;

/// Fixed file header byte length: `magic (4) + version (2) + flags (2)`.
pub const FILE_HEADER_LEN: usize = 8;

/// Fixed per-frame header byte length: `seq (8) + payload_len (4) + crc32 (4)`.
pub const FRAME_HEADER_LEN: usize = 16;

/// Upper bound on a single frame's JSON payload (16 MiB) to prevent OOM on corrupt lengths.
pub const MAX_FRAME_PAYLOAD_BYTES: usize = 16 * 1024 * 1024;

/// Schema version for [`SessionManifest`].
pub const MANIFEST_SCHEMA_VERSION: u32 = 1;

/// Wire/journal level representation preserving exact decimal strings (zero `f64`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct WireLevel {
    pub price: String,
    pub qty: String,
}

impl From<Level> for WireLevel {
    fn from(level: Level) -> Self {
        Self {
            price: level.price.to_string(),
            qty: level.qty.to_string(),
        }
    }
}

impl WireLevel {
    /// Parses back into a validated domain [`Level`].
    pub fn to_level(&self) -> Result<Level, BookError> {
        Level::parse(&self.price, &self.qty)
    }
}

/// Canonical serializable representation of [`EngineEvent`] stored in journal frames
/// and synthetic `.jsonl` fixtures.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum JournalRecord {
    Connect {
        at_ns: u64,
    },
    Disconnect {
        at_ns: u64,
        reason: String,
    },
    RequestResync {
        at_ns: u64,
    },
    Tick {
        now_ns: u64,
    },
    Snapshot {
        symbol: String,
        exchange_ns: u64,
        receipt_ns: u64,
        bids: Vec<WireLevel>,
        asks: Vec<WireLevel>,
        checksum: u32,
    },
    Delta {
        symbol: String,
        exchange_ns: u64,
        receipt_ns: u64,
        bids: Vec<WireLevel>,
        asks: Vec<WireLevel>,
        checksum: u32,
    },
}

impl JournalRecord {
    /// Converts a domain [`EngineEvent`] into a canonical [`JournalRecord`].
    #[must_use]
    pub fn from_event(event: &EngineEvent) -> Self {
        match event {
            EngineEvent::Connect { at } => Self::Connect {
                at_ns: at.as_nanos(),
            },
            EngineEvent::Disconnect { at, reason } => Self::Disconnect {
                at_ns: at.as_nanos(),
                reason: reason.clone(),
            },
            EngineEvent::RequestResync { at } => Self::RequestResync {
                at_ns: at.as_nanos(),
            },
            EngineEvent::Tick { now } => Self::Tick {
                now_ns: now.as_nanos(),
            },
            EngineEvent::Snapshot {
                symbol,
                timestamps,
                bids,
                asks,
                checksum,
            } => Self::Snapshot {
                symbol: symbol.as_str().to_owned(),
                exchange_ns: timestamps.exchange.as_nanos(),
                receipt_ns: timestamps.receipt.as_nanos(),
                bids: bids.iter().copied().map(WireLevel::from).collect(),
                asks: asks.iter().copied().map(WireLevel::from).collect(),
                checksum: *checksum,
            },
            EngineEvent::Delta {
                symbol,
                timestamps,
                bids,
                asks,
                checksum,
            } => Self::Delta {
                symbol: symbol.as_str().to_owned(),
                exchange_ns: timestamps.exchange.as_nanos(),
                receipt_ns: timestamps.receipt.as_nanos(),
                bids: bids.iter().copied().map(WireLevel::from).collect(),
                asks: asks.iter().copied().map(WireLevel::from).collect(),
                checksum: *checksum,
            },
        }
    }

    /// Validates and converts this [`JournalRecord`] into a domain [`EngineEvent`].
    pub fn to_event(&self) -> Result<EngineEvent, BookError> {
        match self {
            Self::Connect { at_ns } => Ok(EngineEvent::Connect {
                at: ReceiptTimeNs::new(*at_ns),
            }),
            Self::Disconnect { at_ns, reason } => Ok(EngineEvent::Disconnect {
                at: ReceiptTimeNs::new(*at_ns),
                reason: reason.clone(),
            }),
            Self::RequestResync { at_ns } => Ok(EngineEvent::RequestResync {
                at: ReceiptTimeNs::new(*at_ns),
            }),
            Self::Tick { now_ns } => Ok(EngineEvent::Tick {
                now: ReceiptTimeNs::new(*now_ns),
            }),
            Self::Snapshot {
                symbol,
                exchange_ns,
                receipt_ns,
                bids,
                asks,
                checksum,
            } => Ok(EngineEvent::Snapshot {
                symbol: Symbol::parse(symbol)?,
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(*exchange_ns),
                    ReceiptTimeNs::new(*receipt_ns),
                ),
                bids: bids
                    .iter()
                    .map(WireLevel::to_level)
                    .collect::<Result<Vec<_>, _>>()?,
                asks: asks
                    .iter()
                    .map(WireLevel::to_level)
                    .collect::<Result<Vec<_>, _>>()?,
                checksum: *checksum,
            }),
            Self::Delta {
                symbol,
                exchange_ns,
                receipt_ns,
                bids,
                asks,
                checksum,
            } => Ok(EngineEvent::Delta {
                symbol: Symbol::parse(symbol)?,
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(*exchange_ns),
                    ReceiptTimeNs::new(*receipt_ns),
                ),
                bids: bids
                    .iter()
                    .map(WireLevel::to_level)
                    .collect::<Result<Vec<_>, _>>()?,
                asks: asks
                    .iter()
                    .map(WireLevel::to_level)
                    .collect::<Result<Vec<_>, _>>()?,
                checksum: *checksum,
            }),
        }
    }
}

/// Fsync policy for [`JournalWriter`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    /// Call `File::sync_all` after every appended frame (default crash-safe mode).
    AlwaysFsync,
    /// Defer `sync_all` until [`JournalWriter::flush_and_sync`] is called explicitly.
    OnFlush,
}

/// Verified frame metadata returned after reading or appending a frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalFrame {
    pub seq: u64,
    pub offset: u64,
    pub payload_len: u32,
    pub crc32: u32,
    pub record: JournalRecord,
}

/// Receipt returned when [`JournalWriter::append_event`] / [`JournalWriter::append_record`] persists a frame.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FrameReceipt {
    pub seq: u64,
    pub offset: u64,
    pub frame_bytes: u64,
    pub crc32: u32,
}

/// Classification of trailing bytes at EOF indicating an interrupted write.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TornTailReason {
    /// Fewer than 16 header bytes remained at EOF.
    TruncatedHeader { bytes_present: u64 },
    /// Frame header was intact and matched `expected_seq`, with no valid successor frames,
    /// and payload was truncated before EOF.
    TruncatedPayload {
        expected_len: u32,
        available_len: u64,
    },
    /// Frame reached exact EOF with no valid successor frames, but failed CRC32 or sequence check.
    CorruptTailFrame {
        expected_seq: u64,
        actual_seq: u64,
        expected_crc: u32,
        actual_crc: u32,
    },
    /// Trailing zero-filled or partial-header tail bytes at EOF.
    CorruptTailHeader { remaining_bytes: u64 },
}

impl fmt::Display for TornTailReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::TruncatedHeader { bytes_present } => {
                write!(f, "truncated frame header ({bytes_present} bytes at EOF)")
            }
            Self::TruncatedPayload {
                expected_len,
                available_len,
            } => write!(
                f,
                "truncated frame payload (expected {expected_len} bytes, found {available_len} at EOF)"
            ),
            Self::CorruptTailFrame {
                expected_seq,
                actual_seq,
                expected_crc,
                actual_crc,
            } => write!(
                f,
                "corrupt tail frame at EOF (expected_seq={expected_seq}, actual_seq={actual_seq}, expected_crc={expected_crc:#010x}, actual_crc={actual_crc:#010x})"
            ),
            Self::CorruptTailHeader { remaining_bytes } => {
                write!(
                    f,
                    "corrupt/zero-filled tail header ({remaining_bytes} bytes at EOF)"
                )
            }
        }
    }
}

/// Metadata describing an unrecovered torn tail found by [`scan_journal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TornTailInfo {
    pub valid_bytes: u64,
    pub trailing_bytes: u64,
    pub reason: TornTailReason,
}

/// Result of scanning a binary journal without mutating it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JournalScan {
    pub frames: Vec<JournalFrame>,
    pub valid_bytes: u64,
    pub file_bytes: u64,
    pub torn_tail: Option<TornTailInfo>,
}

/// Report returned by [`recover_journal`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RecoveryReport {
    pub journal_path: String,
    pub valid_frames: u64,
    pub valid_bytes: u64,
    pub truncated_bytes: u64,
    pub quarantine_path: Option<String>,
    pub tail_reason: Option<String>,
}

/// Errors returned by journal I/O, framing, recovery, and manifest operations.
#[derive(Debug)]
pub enum JournalError {
    Io(io::Error),
    Json(serde_json::Error),
    Domain(BookError),
    /// Journal is currently locked by another active writer or recovery operation.
    Locked {
        path: String,
    },
    /// Writer encountered an uncertain I/O or sync failure and is permanently poisoned;
    /// callers must close it and reopen or recover the journal from disk.
    WriterPoisoned,
    CorruptHeader {
        detail: String,
    },
    PayloadTooLarge {
        size: usize,
        max: usize,
    },
    TornTailUnrecovered(TornTailInfo),
    MidFileCorruption {
        offset: u64,
        expected_seq: u64,
        detail: String,
    },
    InvalidRecord {
        offset: u64,
        seq: u64,
        detail: String,
    },
    ManifestMismatch {
        detail: String,
    },
}

impl fmt::Display for JournalError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(err) => write!(f, "journal I/O error: {err}"),
            Self::Json(err) => write!(f, "journal JSON error: {err}"),
            Self::Domain(err) => write!(f, "journal domain validation error: {err}"),
            Self::Locked { path } => {
                write!(
                    f,
                    "journal {path:?} is exclusively locked by another writer or recovery"
                )
            }
            Self::WriterPoisoned => write!(
                f,
                "journal writer is poisoned after an uncertain I/O failure; reopen or recover journal"
            ),
            Self::CorruptHeader { detail } => write!(f, "corrupt journal header: {detail}"),
            Self::PayloadTooLarge { size, max } => {
                write!(f, "frame payload size {size} exceeds max {max}")
            }
            Self::TornTailUnrecovered(info) => write!(
                f,
                "unrecovered torn tail at byte offset {} ({} trailing bytes: {})",
                info.valid_bytes, info.trailing_bytes, info.reason
            ),
            Self::MidFileCorruption {
                offset,
                expected_seq,
                detail,
            } => write!(
                f,
                "mid-file corruption at byte offset {offset} (expected seq {expected_seq}): {detail}"
            ),
            Self::InvalidRecord {
                offset,
                seq,
                detail,
            } => write!(
                f,
                "invalid logical record at byte offset {offset} (seq {seq}): {detail}"
            ),
            Self::ManifestMismatch { detail } => {
                write!(f, "manifest verification failed: {detail}")
            }
        }
    }
}

impl Error for JournalError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            Self::Io(err) => Some(err),
            Self::Json(err) => Some(err),
            Self::Domain(err) => Some(err),
            _ => None,
        }
    }
}

impl From<io::Error> for JournalError {
    fn from(err: io::Error) -> Self {
        Self::Io(err)
    }
}

impl From<serde_json::Error> for JournalError {
    fn from(err: serde_json::Error) -> Self {
        Self::Json(err)
    }
}

impl From<BookError> for JournalError {
    fn from(err: BookError) -> Self {
        Self::Domain(err)
    }
}

/// Computes the IEEE CRC32 covering `seq_le || payload_len_le || payload`.
#[must_use]
pub fn frame_crc32(seq: u64, payload_len: u32, payload: &[u8]) -> u32 {
    let mut hasher = Crc32Hasher::new();
    hasher.update(&seq.to_le_bytes());
    hasher.update(&payload_len.to_le_bytes());
    hasher.update(payload);
    hasher.finalize()
}

/// Ensures directory-entry durability on platforms requiring explicit parent-directory
/// synchronization (Unix filesystems such as ext4/XFS/APFS).
fn sync_parent_dir(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        let parent = path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let dir = File::open(parent)?;
        dir.sync_all()?;
        Ok(())
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Ok(())
    }
}

fn lock_exclusive(file: &File, path: &Path) -> Result<(), JournalError> {
    file.try_lock().map_err(|err| match err {
        TryLockError::WouldBlock => JournalError::Locked {
            path: path.display().to_string(),
        },
        TryLockError::Error(io_err) => JournalError::Io(io_err),
    })
}

/// Append-only CRC32-framed binary capture journal writer holding an exclusive
/// OS file lock and enforcing explicit `fsync` durability.
///
/// Any uncertain I/O or sync failure poisons the writer permanently so callers
/// cannot accidentally emit duplicate sequence numbers or corrupt offsets.
#[derive(Debug)]
pub struct JournalWriter {
    file: File,
    next_seq: u64,
    bytes_written: u64,
    sync_mode: SyncMode,
    poisoned: bool,
}

impl JournalWriter {
    /// Creates a brand-new binary journal file, refusing to overwrite an existing file,
    /// acquires an exclusive OS file lock, writes the 8-byte `BGJL` header, calls
    /// `sync_all()`, and synchronizes the parent directory entry.
    pub fn create_new(path: impl AsRef<Path>, sync_mode: SyncMode) -> Result<Self, JournalError> {
        let path = path.as_ref();
        let mut file = OpenOptions::new()
            .write(true)
            .read(true)
            .create_new(true)
            .open(path)?;

        lock_exclusive(&file, path)?;

        let header = encode_file_header();
        file.write_all(&header)?;
        file.flush()?;
        file.sync_all()?;
        sync_parent_dir(path)?;

        Ok(Self {
            file,
            next_seq: 0,
            bytes_written: FILE_HEADER_LEN as u64,
            sync_mode,
            poisoned: false,
        })
    }

    /// Opens an existing clean journal for appending under an exclusive OS file lock.
    ///
    /// Scans all existing bytes through the **same locked handle**, refusing to
    /// append if an unrecovered torn tail or mid-file corruption is present.
    pub fn open_append(path: impl AsRef<Path>, sync_mode: SyncMode) -> Result<Self, JournalError> {
        let path = path.as_ref();
        let mut file = OpenOptions::new().read(true).write(true).open(path)?;
        lock_exclusive(&file, path)?;

        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes)?;

        let scan = scan_journal_bytes(&bytes)?;
        if let Some(torn) = scan.torn_tail {
            return Err(JournalError::TornTailUnrecovered(torn));
        }

        file.seek(SeekFrom::Start(scan.valid_bytes))?;

        Ok(Self {
            file,
            next_seq: scan.frames.len() as u64,
            bytes_written: scan.valid_bytes,
            sync_mode,
            poisoned: false,
        })
    }

    /// Next monotonic frame sequence number to be assigned.
    #[must_use]
    pub const fn next_seq(&self) -> u64 {
        self.next_seq
    }

    /// Total bytes written to the journal so far (including file header).
    #[must_use]
    pub const fn bytes_written(&self) -> u64 {
        self.bytes_written
    }

    /// Returns `true` if this writer has been poisoned by an uncertain I/O failure.
    #[must_use]
    pub const fn is_poisoned(&self) -> bool {
        self.poisoned
    }

    /// Appends one [`EngineEvent`] as a CRC32-framed record.
    pub fn append_event(&mut self, event: &EngineEvent) -> Result<FrameReceipt, JournalError> {
        let record = JournalRecord::from_event(event);
        self.append_record(&record)
    }

    /// Appends one [`JournalRecord`] as a CRC32-framed record.
    pub fn append_record(&mut self, record: &JournalRecord) -> Result<FrameReceipt, JournalError> {
        if self.poisoned {
            return Err(JournalError::WriterPoisoned);
        }

        // Validate domain semantics before touching disk.
        let _ = record.to_event()?;

        let payload = serde_json::to_vec(record)?;
        if payload.is_empty() || payload.len() > MAX_FRAME_PAYLOAD_BYTES {
            return Err(JournalError::PayloadTooLarge {
                size: payload.len(),
                max: MAX_FRAME_PAYLOAD_BYTES,
            });
        }

        let seq = self.next_seq;
        let payload_len = payload.len() as u32;
        let crc = frame_crc32(seq, payload_len, &payload);
        let offset = self.bytes_written;

        let mut frame = Vec::with_capacity(FRAME_HEADER_LEN + payload.len());
        frame.extend_from_slice(&seq.to_le_bytes());
        frame.extend_from_slice(&payload_len.to_le_bytes());
        frame.extend_from_slice(&crc.to_le_bytes());
        frame.extend_from_slice(&payload);

        // Once we attempt to mutate disk, any failure leaves disk state uncertain
        // so we poison this writer immediately.
        if let Err(err) = self.file.write_all(&frame) {
            self.poisoned = true;
            return Err(err.into());
        }
        if self.sync_mode == SyncMode::AlwaysFsync {
            if let Err(err) = self.file.flush() {
                self.poisoned = true;
                return Err(err.into());
            }
            if let Err(err) = self.file.sync_all() {
                self.poisoned = true;
                return Err(err.into());
            }
        }

        let frame_bytes = frame.len() as u64;
        self.next_seq += 1;
        self.bytes_written += frame_bytes;

        Ok(FrameReceipt {
            seq,
            offset,
            frame_bytes,
            crc32: crc,
        })
    }

    /// Explicitly flushes buffered writes and invokes `sync_all()`.
    pub fn flush_and_sync(&mut self) -> Result<(), JournalError> {
        if self.poisoned {
            return Err(JournalError::WriterPoisoned);
        }
        if let Err(err) = self.file.flush() {
            self.poisoned = true;
            return Err(err.into());
        }
        if let Err(err) = self.file.sync_all() {
            self.poisoned = true;
            return Err(err.into());
        }
        Ok(())
    }
}

fn encode_file_header() -> [u8; FILE_HEADER_LEN] {
    let mut header = [0u8; FILE_HEADER_LEN];
    header[0..4].copy_from_slice(&JOURNAL_MAGIC);
    header[4..6].copy_from_slice(&JOURNAL_VERSION.to_le_bytes());
    header[6..8].copy_from_slice(&0u16.to_le_bytes());
    header
}

fn validate_file_header(bytes: &[u8]) -> Result<(), JournalError> {
    if bytes.len() < FILE_HEADER_LEN {
        return Err(JournalError::CorruptHeader {
            detail: format!(
                "file too short for header: {} bytes (expected at least {FILE_HEADER_LEN})",
                bytes.len()
            ),
        });
    }
    if bytes[0..4] != JOURNAL_MAGIC {
        return Err(JournalError::CorruptHeader {
            detail: format!("invalid magic bytes: {:?}", &bytes[0..4]),
        });
    }
    let version = u16::from_le_bytes([bytes[4], bytes[5]]);
    if version != JOURNAL_VERSION {
        return Err(JournalError::CorruptHeader {
            detail: format!("unsupported journal version {version} (expected {JOURNAL_VERSION})"),
        });
    }
    let flags = u16::from_le_bytes([bytes[6], bytes[7]]);
    if flags != 0 {
        return Err(JournalError::CorruptHeader {
            detail: format!("unsupported journal header flags {flags:#06x}"),
        });
    }
    Ok(())
}

/// Checks whether any independently valid successor frame (`seq > expected_seq`)
/// exists anywhere in `bytes` at or after `search_start`.
///
/// Prevents a corrupted `payload_len` (even combined with additional corruption
/// in intermediate frames) from tricking crash recovery into classifying mid-file
/// corruption as a torn tail and destroying intact later frames.
fn find_valid_successor_frame(
    bytes: &[u8],
    search_start: usize,
    expected_seq: u64,
) -> Option<(u64, u64)> {
    let file_len = bytes.len();
    if search_start + FRAME_HEADER_LEN >= file_len {
        return None;
    }

    let search_end = file_len.saturating_sub(FRAME_HEADER_LEN);

    for pos in search_start..=search_end {
        let cand_seq = u64::from_le_bytes(bytes[pos..pos + 8].try_into().expect("8-byte slice"));
        if cand_seq <= expected_seq {
            continue;
        }
        let payload_len =
            u32::from_le_bytes(bytes[pos + 8..pos + 12].try_into().expect("4-byte slice"));
        if payload_len == 0 || (payload_len as usize) > MAX_FRAME_PAYLOAD_BYTES {
            continue;
        }
        let payload_start = pos + FRAME_HEADER_LEN;
        let Some(frame_end) = payload_start.checked_add(payload_len as usize) else {
            continue;
        };
        if frame_end > file_len {
            continue;
        }
        let payload = &bytes[payload_start..frame_end];
        if payload.first() != Some(&b'{') || payload.last() != Some(&b'}') {
            continue;
        }
        let stored_crc =
            u32::from_le_bytes(bytes[pos + 12..pos + 16].try_into().expect("4-byte slice"));
        if frame_crc32(cand_seq, payload_len, payload) != stored_crc {
            continue;
        }
        if let Ok(record) = serde_json::from_slice::<JournalRecord>(payload)
            && record.to_event().is_ok()
        {
            return Some((cand_seq, pos as u64));
        }
    }

    None
}

/// Scans in-memory binary journal bytes, verifying every frame header, sequence number,
/// IEEE CRC32, and domain record payload.
///
/// Before classifying any unreadable/corrupt tail as a recoverable torn tail, checks
/// for independently valid successor frames (`expected_seq + 1`) in the remaining bytes
/// so mid-file length corruption can NEVER silently destroy intact later frames.
pub fn scan_journal_bytes(bytes: &[u8]) -> Result<JournalScan, JournalError> {
    validate_file_header(bytes)?;

    let file_len = bytes.len() as u64;
    let mut offset = FILE_HEADER_LEN as u64;
    let mut expected_seq: u64 = 0;
    let mut frames = Vec::new();
    let mut torn_tail = None;

    while offset < file_len {
        let remaining = file_len - offset;
        let off_usize = offset as usize;

        if remaining < FRAME_HEADER_LEN as u64 {
            torn_tail = Some(TornTailInfo {
                valid_bytes: offset,
                trailing_bytes: remaining,
                reason: TornTailReason::TruncatedHeader {
                    bytes_present: remaining,
                },
            });
            break;
        }

        let seq = u64::from_le_bytes(
            bytes[off_usize..off_usize + 8]
                .try_into()
                .expect("8-byte slice"),
        );
        let payload_len = u32::from_le_bytes(
            bytes[off_usize + 8..off_usize + 12]
                .try_into()
                .expect("4-byte slice"),
        );
        let stored_crc = u32::from_le_bytes(
            bytes[off_usize + 12..off_usize + 16]
                .try_into()
                .expect("4-byte slice"),
        );

        let payload_start = offset + FRAME_HEADER_LEN as u64;
        let payload_len_u64 = u64::from(payload_len);

        // Zero-filled tail extent or corrupt length header.
        if payload_len == 0 || (payload_len as usize) > MAX_FRAME_PAYLOAD_BYTES {
            let tail_slice = &bytes[off_usize..];
            let all_zero = tail_slice.iter().all(|&b| b == 0);
            if remaining == FRAME_HEADER_LEN as u64 || all_zero {
                torn_tail = Some(TornTailInfo {
                    valid_bytes: offset,
                    trailing_bytes: remaining,
                    reason: TornTailReason::CorruptTailHeader {
                        remaining_bytes: remaining,
                    },
                });
                break;
            }
            return Err(JournalError::MidFileCorruption {
                offset,
                expected_seq,
                detail: format!(
                    "invalid payload length {payload_len} with {remaining} non-zero bytes remaining"
                ),
            });
        }

        let frame_end = payload_start.saturating_add(payload_len_u64);
        if frame_end > file_len {
            if let Some((later_seq, successor_offset)) =
                find_valid_successor_frame(bytes, off_usize + FRAME_HEADER_LEN, expected_seq)
            {
                return Err(JournalError::MidFileCorruption {
                    offset,
                    expected_seq,
                    detail: format!(
                        "corrupt frame length {payload_len} exceeds EOF, but valid successor frame seq={later_seq} exists at byte offset {successor_offset}"
                    ),
                });
            }

            if seq == expected_seq {
                torn_tail = Some(TornTailInfo {
                    valid_bytes: offset,
                    trailing_bytes: remaining,
                    reason: TornTailReason::TruncatedPayload {
                        expected_len: payload_len,
                        available_len: file_len - payload_start,
                    },
                });
                break;
            }
            return Err(JournalError::MidFileCorruption {
                offset,
                expected_seq,
                detail: format!(
                    "header sequence mismatch ({seq} != {expected_seq}) and length {payload_len} exceeds EOF"
                ),
            });
        }

        let payload_slice = &bytes[payload_start as usize..frame_end as usize];
        let actual_crc = frame_crc32(seq, payload_len, payload_slice);

        if seq != expected_seq || actual_crc != stored_crc {
            if frame_end == file_len {
                if let Some((later_seq, successor_offset)) =
                    find_valid_successor_frame(bytes, off_usize + FRAME_HEADER_LEN, expected_seq)
                {
                    return Err(JournalError::MidFileCorruption {
                        offset,
                        expected_seq,
                        detail: format!(
                            "corrupt frame reaches EOF, but valid successor frame seq={later_seq} exists at byte offset {successor_offset}"
                        ),
                    });
                }

                torn_tail = Some(TornTailInfo {
                    valid_bytes: offset,
                    trailing_bytes: remaining,
                    reason: TornTailReason::CorruptTailFrame {
                        expected_seq,
                        actual_seq: seq,
                        expected_crc: stored_crc,
                        actual_crc,
                    },
                });
                break;
            }
            return Err(JournalError::MidFileCorruption {
                offset,
                expected_seq,
                detail: format!(
                    "frame CRC/seq failure before EOF (seq={seq}, expected_crc={stored_crc:#010x}, actual_crc={actual_crc:#010x}, bytes_after_frame={})",
                    file_len - frame_end
                ),
            });
        }

        let record: JournalRecord =
            serde_json::from_slice(payload_slice).map_err(|err| JournalError::InvalidRecord {
                offset,
                seq,
                detail: format!("JSON decode failed despite valid CRC32: {err}"),
            })?;
        record
            .to_event()
            .map_err(|err| JournalError::InvalidRecord {
                offset,
                seq,
                detail: format!("domain validation failed despite valid CRC32: {err}"),
            })?;

        frames.push(JournalFrame {
            seq,
            offset,
            payload_len,
            crc32: actual_crc,
            record,
        });
        offset = frame_end;
        expected_seq += 1;
    }

    Ok(JournalScan {
        frames,
        valid_bytes: offset,
        file_bytes: file_len,
        torn_tail,
    })
}

/// Scans a binary journal file read-only without mutating it.
pub fn scan_journal(path: impl AsRef<Path>) -> Result<JournalScan, JournalError> {
    let mut file = File::open(path.as_ref())?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    scan_journal_bytes(&bytes)
}

/// Strictly reads all frames from a clean binary journal, failing on any
/// unrecovered torn tail or corruption.
pub fn read_journal_strict(path: impl AsRef<Path>) -> Result<Vec<JournalFrame>, JournalError> {
    let scan = scan_journal(path.as_ref())?;
    if let Some(torn) = scan.torn_tail {
        return Err(JournalError::TornTailUnrecovered(torn));
    }
    Ok(scan.frames)
}

/// Recovers a journal with a torn tail under an exclusive OS file lock using a
/// single locked file handle for scanning, quarantining, and truncating:
/// 1. Acquires an exclusive lock on the journal file.
/// 2. Scans the locked handle's bytes (failing loudly on mid-file corruption).
/// 3. Persists and `fsync`s the exact trailing bytes to a new quarantine sidecar file
///    and synchronizes its parent directory entry BEFORE truncating the journal.
/// 4. Truncates the locked journal handle to `valid_bytes` and calls `sync_all()`.
pub fn recover_journal(path: impl AsRef<Path>) -> Result<RecoveryReport, JournalError> {
    let journal_path = path.as_ref();
    let mut jfile = OpenOptions::new()
        .read(true)
        .write(true)
        .open(journal_path)?;
    lock_exclusive(&jfile, journal_path)?;

    let mut bytes = Vec::new();
    jfile.read_to_end(&mut bytes)?;

    let scan = scan_journal_bytes(&bytes)?;
    let Some(torn) = scan.torn_tail else {
        return Ok(RecoveryReport {
            journal_path: journal_path.display().to_string(),
            valid_frames: scan.frames.len() as u64,
            valid_bytes: scan.valid_bytes,
            truncated_bytes: 0,
            quarantine_path: None,
            tail_reason: None,
        });
    };

    let quarantine_path = next_quarantine_path(journal_path, torn.valid_bytes);
    let trailing = &bytes[torn.valid_bytes as usize..];

    // Persist and fsync the quarantine sidecar + its parent directory BEFORE truncating.
    {
        let mut qfile = OpenOptions::new()
            .write(true)
            .create_new(true)
            .open(&quarantine_path)?;
        qfile.write_all(trailing)?;
        qfile.flush()?;
        qfile.sync_all()?;
        sync_parent_dir(&quarantine_path)?;
    }

    // Truncate and fsync through the exact same exclusively locked handle.
    jfile.set_len(torn.valid_bytes)?;
    jfile.sync_all()?;
    sync_parent_dir(journal_path)?;

    Ok(RecoveryReport {
        journal_path: journal_path.display().to_string(),
        valid_frames: scan.frames.len() as u64,
        valid_bytes: torn.valid_bytes,
        truncated_bytes: torn.trailing_bytes,
        quarantine_path: Some(quarantine_path.display().to_string()),
        tail_reason: Some(torn.reason.to_string()),
    })
}

fn next_quarantine_path(journal_path: &Path, offset: u64) -> PathBuf {
    let base_name = journal_path
        .file_name()
        .and_then(|n| n.to_str())
        .unwrap_or("journal");
    let parent = journal_path.parent().unwrap_or_else(|| Path::new("."));

    let candidate = parent.join(format!("{base_name}.quarantine.{offset}.bin"));
    if !candidate.exists() {
        return candidate;
    }

    let mut suffix = 1u32;
    loop {
        let next = parent.join(format!("{base_name}.quarantine.{offset}.{suffix}.bin"));
        if !next.exists() {
            return next;
        }
        suffix += 1;
    }
}

/// Computes the lowercase 64-char hex SHA-256 digest of a byte slice.
#[must_use]
pub fn sha256_bytes_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    encode_hex_lower(&hasher.finalize())
}

/// Computes the lowercase 64-char hex SHA-256 digest of a file's exact bytes.
pub fn sha256_file_hex(path: impl AsRef<Path>) -> Result<(u64, String), JournalError> {
    let mut file = File::open(path.as_ref())?;
    let mut hasher = Sha256::new();
    let mut buf = [0u8; 8192];
    let mut total_bytes: u64 = 0;

    loop {
        let n = file.read(&mut buf)?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total_bytes += n as u64;
    }

    Ok((total_bytes, encode_hex_lower(&hasher.finalize())))
}

/// Encodes arbitrary bytes as lowercase hexadecimal.
#[must_use]
pub fn encode_hex_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for &b in bytes {
        out.push(char::from(HEX[usize::from(b >> 4)]));
        out.push(char::from(HEX[usize::from(b & 0x0F)]));
    }
    out
}

/// Reproducible SHA-256 manifest attesting a clean binary journal snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionManifest {
    pub schema_version: u32,
    pub engine_version: String,
    pub symbol: String,
    pub max_depth: Option<usize>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_staleness_ms: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_staleness_ns: Option<u64>,
    pub journal_file: String,
    pub journal_bytes: u64,
    pub frame_count: u64,
    pub first_seq: Option<u64>,
    pub last_seq: Option<u64>,
    pub journal_sha256: String,
}

impl SessionManifest {
    /// Generates a [`SessionManifest`] from a single read of a clean, strictly
    /// verified binary journal (zero TOCTOU between frame scan and SHA-256 digest).
    pub fn from_journal(
        journal_path: impl AsRef<Path>,
        symbol: &Symbol,
        max_depth: Option<usize>,
    ) -> Result<Self, JournalError> {
        let path = journal_path.as_ref();
        let bytes = std::fs::read(path)?;
        let scan = scan_journal_bytes(&bytes)?;
        if let Some(torn) = scan.torn_tail {
            return Err(JournalError::TornTailUnrecovered(torn));
        }

        let journal_bytes = bytes.len() as u64;
        let journal_sha256 = sha256_bytes_hex(&bytes);
        let journal_file = path
            .file_name()
            .and_then(|n| n.to_str())
            .unwrap_or("journal.bgj")
            .to_owned();

        let first_seq = scan.frames.first().map(|f| f.seq);
        let last_seq = scan.frames.last().map(|f| f.seq);

        Ok(Self {
            schema_version: MANIFEST_SCHEMA_VERSION,
            engine_version: VERSION.to_owned(),
            symbol: symbol.as_str().to_owned(),
            max_depth,
            max_staleness_ms: None,
            max_staleness_ns: None,
            journal_file,
            journal_bytes,
            frame_count: scan.frames.len() as u64,
            first_seq,
            last_seq,
            journal_sha256,
        })
    }

    /// Attaches the capture session's staleness threshold (ms) so offline replay
    /// inherits the exact live threshold by default.
    #[must_use]
    pub const fn with_max_staleness_ms(mut self, max_staleness_ms: u64) -> Self {
        self.max_staleness_ms = Some(max_staleness_ms);
        self.max_staleness_ns = max_staleness_ms.checked_mul(1_000_000);
        self
    }

    /// Attaches the capture session's exact staleness threshold with nanosecond precision.
    #[must_use]
    pub fn with_max_staleness(mut self, max_staleness: std::time::Duration) -> Self {
        self.max_staleness_ms = u64::try_from(max_staleness.as_millis()).ok();
        self.max_staleness_ns = u64::try_from(max_staleness.as_nanos()).ok();
        self
    }

    /// Returns the persisted staleness threshold at full available precision.
    #[must_use]
    pub fn max_staleness(&self) -> Option<std::time::Duration> {
        if let Some(ns) = self.max_staleness_ns {
            Some(std::time::Duration::from_nanos(ns))
        } else {
            self.max_staleness_ms.map(std::time::Duration::from_millis)
        }
    }

    /// Writes this manifest to a brand-new file (refusing to overwrite any existing file)
    /// and invokes `sync_all()` + parent dir sync.
    pub fn write_to_new(&self, path: impl AsRef<Path>) -> Result<(), JournalError> {
        let path = path.as_ref();
        let json = serde_json::to_string_pretty(self)?;
        let mut file = OpenOptions::new().write(true).create_new(true).open(path)?;
        file.write_all(json.as_bytes())?;
        file.write_all(b"\n")?;
        file.flush()?;
        file.sync_all()?;
        sync_parent_dir(path)?;
        Ok(())
    }

    /// Writes this manifest as formatted JSON and invokes `sync_all()` + parent dir sync.
    pub fn write_to(&self, path: impl AsRef<Path>) -> Result<(), JournalError> {
        let path = path.as_ref();
        let json = serde_json::to_string_pretty(self)?;
        let mut file = File::create(path)?;
        file.write_all(json.as_bytes())?;
        file.write_all(b"\n")?;
        file.flush()?;
        file.sync_all()?;
        sync_parent_dir(path)?;
        Ok(())
    }

    /// Loads and validates a [`SessionManifest`] JSON file.
    pub fn read_from(path: impl AsRef<Path>) -> Result<Self, JournalError> {
        let raw = std::fs::read_to_string(path.as_ref())?;
        let manifest: Self = serde_json::from_str(&raw)?;
        if manifest.schema_version != MANIFEST_SCHEMA_VERSION {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "unsupported manifest schema_version {} (expected {MANIFEST_SCHEMA_VERSION})",
                    manifest.schema_version
                ),
            });
        }
        Symbol::parse(&manifest.symbol).map_err(|err| JournalError::ManifestMismatch {
            detail: format!("invalid symbol in manifest: {err}"),
        })?;
        if let Some(0) = manifest.max_depth {
            return Err(JournalError::ManifestMismatch {
                detail: "manifest max_depth must be at least 1".to_owned(),
            });
        }
        Ok(manifest)
    }

    /// Reads `journal_path` once, verifies its exact byte size, SHA-256 digest,
    /// frame structure, frame count, and sequence range, and returns the exact
    /// verified [`JournalFrame`]s from those bytes (eliminating TOCTOU reopens).
    pub fn verify_and_read_journal(
        &self,
        journal_path: impl AsRef<Path>,
    ) -> Result<Vec<JournalFrame>, JournalError> {
        let bytes = std::fs::read(journal_path.as_ref())?;
        let actual_bytes = bytes.len() as u64;
        if actual_bytes != self.journal_bytes {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "journal byte size mismatch: expected {}, actual {}",
                    self.journal_bytes, actual_bytes
                ),
            });
        }

        let actual_sha256 = sha256_bytes_hex(&bytes);
        if actual_sha256 != self.journal_sha256 {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "journal SHA-256 mismatch: expected {}, actual {}",
                    self.journal_sha256, actual_sha256
                ),
            });
        }

        let scan = scan_journal_bytes(&bytes)?;
        if let Some(torn) = scan.torn_tail {
            return Err(JournalError::TornTailUnrecovered(torn));
        }

        let actual_count = scan.frames.len() as u64;
        if actual_count != self.frame_count {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "journal frame count mismatch: expected {}, actual {}",
                    self.frame_count, actual_count
                ),
            });
        }

        let actual_first = scan.frames.first().map(|f| f.seq);
        let actual_last = scan.frames.last().map(|f| f.seq);
        if actual_first != self.first_seq || actual_last != self.last_seq {
            return Err(JournalError::ManifestMismatch {
                detail: format!(
                    "journal sequence range mismatch: expected ({:?}..={:?}), actual ({:?}..={:?})",
                    self.first_seq, self.last_seq, actual_first, actual_last
                ),
            });
        }

        Ok(scan.frames)
    }

    /// Verifies that `journal_path` strictly matches this manifest.
    pub fn verify_journal(&self, journal_path: impl AsRef<Path>) -> Result<(), JournalError> {
        let _ = self.verify_and_read_journal(journal_path)?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::book::OrderBook;
    use crate::checksum::kraken_crc32;

    static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(0);

    fn temp_dir(label: &str) -> PathBuf {
        let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "bookguard_journal_test_{}_{}_{}",
            std::process::id(),
            label,
            id
        ));
        std::fs::create_dir_all(&dir).expect("create temp test dir");
        dir
    }

    fn sample_events() -> Vec<EngineEvent> {
        let sym = Symbol::parse("BTC/USD").unwrap();
        let bids = vec![Level::parse("95000.10", "1.2500").unwrap()];
        let asks = vec![Level::parse("95000.20", "0.00450").unwrap()];
        let mut book = OrderBook::with_depth(sym.clone(), 10).unwrap();
        book.apply_snapshot(bids.clone(), asks.clone()).unwrap();
        let snap_crc = kraken_crc32(&book);

        let delta_bids = vec![Level::parse("95000.15", "0.5000").unwrap()];
        book.apply_delta(delta_bids.clone(), []);
        let delta_crc = kraken_crc32(&book);

        vec![
            EngineEvent::Connect {
                at: ReceiptTimeNs::new(100),
            },
            EngineEvent::Snapshot {
                symbol: sym.clone(),
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(1_000),
                    ReceiptTimeNs::new(1_100),
                ),
                bids,
                asks,
                checksum: snap_crc,
            },
            EngineEvent::Delta {
                symbol: sym,
                timestamps: EventTimestamps::new(
                    ExchangeTimeNs::new(2_000),
                    ReceiptTimeNs::new(2_100),
                ),
                bids: delta_bids,
                asks: vec![],
                checksum: delta_crc,
            },
        ]
    }

    #[test]
    fn round_trips_frames_preserves_exact_decimals_and_verifies_manifest() {
        let dir = temp_dir("round_trip");
        let jpath = dir.join("session.bgj");
        let mpath = dir.join("session.manifest.json");
        let events = sample_events();

        let mut writer = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
        for ev in &events {
            writer.append_event(ev).unwrap();
        }
        drop(writer);

        // Re-open for append and add one more event.
        let mut writer = JournalWriter::open_append(&jpath, SyncMode::AlwaysFsync).unwrap();
        assert_eq!(writer.next_seq(), 3);
        let tick = EngineEvent::Tick {
            now: ReceiptTimeNs::new(3_000),
        };
        writer.append_event(&tick).unwrap();
        drop(writer);

        let frames = read_journal_strict(&jpath).unwrap();
        assert_eq!(frames.len(), 4);
        assert_eq!(frames[0].record.to_event().unwrap(), events[0]);
        assert_eq!(frames[1].record.to_event().unwrap(), events[1]);
        assert_eq!(frames[2].record.to_event().unwrap(), events[2]);
        assert_eq!(frames[3].record.to_event().unwrap(), tick);

        // Verify exact decimal scale preserved through JSON round-trip.
        if let EngineEvent::Snapshot { bids, asks, .. } = frames[1].record.to_event().unwrap() {
            assert_eq!(bids[0].price.to_string(), "95000.10");
            assert_eq!(bids[0].qty.to_string(), "1.2500");
            assert_eq!(asks[0].qty.to_string(), "0.00450");
        } else {
            panic!("expected snapshot");
        }

        // Generate, persist, reload, and verify SHA-256 manifest.
        let manifest =
            SessionManifest::from_journal(&jpath, &Symbol::parse("BTC/USD").unwrap(), Some(10))
                .unwrap();
        manifest.write_to(&mpath).unwrap();
        let reloaded = SessionManifest::read_from(&mpath).unwrap();
        assert_eq!(reloaded, manifest);
        assert_eq!(reloaded.verify_and_read_journal(&jpath).unwrap().len(), 4);

        // Flipping a single byte in the journal MUST fail manifest verification.
        let mut raw = std::fs::read(&jpath).unwrap();
        let last_idx = raw.len() - 1;
        raw[last_idx] ^= 0x01;
        std::fs::write(&jpath, raw).unwrap();
        assert!(matches!(
            reloaded.verify_journal(&jpath),
            Err(JournalError::ManifestMismatch { .. })
        ));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn recovers_truncated_payload_and_truncated_header_into_quarantine() {
        let dir = temp_dir("torn_tail");
        let jpath = dir.join("crash.bgj");
        let events = sample_events();

        let mut writer = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
        let r0 = writer.append_event(&events[0]).unwrap();
        let r1 = writer.append_event(&events[1]).unwrap();
        let r2 = writer.append_event(&events[2]).unwrap();
        drop(writer);

        let valid_before_r2 = r0.offset + r0.frame_bytes + r1.frame_bytes;
        assert_eq!(valid_before_r2, r2.offset);

        // Simulate mid-payload crash: chop off the last 10 bytes of frame 2.
        let full_bytes = std::fs::read(&jpath).unwrap();
        let cut_len = full_bytes.len() - 10;
        let expected_quarantined = full_bytes[valid_before_r2 as usize..cut_len].to_vec();
        {
            let f = OpenOptions::new().write(true).open(&jpath).unwrap();
            f.set_len(cut_len as u64).unwrap();
        }

        // Strict read & open_append MUST reject unrecovered torn tail.
        assert!(matches!(
            read_journal_strict(&jpath),
            Err(JournalError::TornTailUnrecovered(_))
        ));
        assert!(matches!(
            JournalWriter::open_append(&jpath, SyncMode::AlwaysFsync),
            Err(JournalError::TornTailUnrecovered(_))
        ));

        // Recover quarantines exact trailing bytes and truncates cleanly.
        let report = recover_journal(&jpath).unwrap();
        assert_eq!(report.valid_frames, 2);
        assert_eq!(report.valid_bytes, valid_before_r2);
        assert_eq!(report.truncated_bytes, expected_quarantined.len() as u64);
        let qpath = PathBuf::from(report.quarantine_path.expect("quarantine path must exist"));
        assert_eq!(std::fs::read(&qpath).unwrap(), expected_quarantined);

        // Recovered journal passes strict read AND accepts new appends!
        let frames = read_journal_strict(&jpath).unwrap();
        assert_eq!(frames.len(), 2);
        let mut reopened = JournalWriter::open_append(&jpath, SyncMode::AlwaysFsync).unwrap();
        assert_eq!(reopened.next_seq(), 2);
        reopened.append_event(&events[2]).unwrap();
        drop(reopened);
        assert_eq!(read_journal_strict(&jpath).unwrap().len(), 3);

        // Now simulate a 7-byte truncated header at EOF and verify recovery again.
        {
            let mut f = OpenOptions::new().append(true).open(&jpath).unwrap();
            f.write_all(&[1, 2, 3, 4, 5, 6, 7]).unwrap();
        }
        let report2 = recover_journal(&jpath).unwrap();
        assert_eq!(report2.valid_frames, 3);
        assert_eq!(report2.truncated_bytes, 7);
        assert_eq!(read_journal_strict(&jpath).unwrap().len(), 3);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn mid_file_corruption_and_inflated_length_fail_loudly_without_truncating() {
        let dir = temp_dir("mid_file");
        let jpath = dir.join("corrupt.bgj");
        let events = sample_events();

        let mut writer = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
        let r0 = writer.append_event(&events[0]).unwrap();
        let r1 = writer.append_event(&events[1]).unwrap();
        let _r2 = writer.append_event(&events[2]).unwrap();
        drop(writer);

        let clean_bytes = std::fs::read(&jpath).unwrap();

        // Case A: Flip a byte inside frame 1's payload while frame 2 remains intact.
        let mut payload_corrupt = clean_bytes.clone();
        payload_corrupt[(r1.offset as usize) + FRAME_HEADER_LEN + 2] ^= 0xFF;
        std::fs::write(&jpath, &payload_corrupt).unwrap();

        assert!(matches!(
            scan_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 1,
                ..
            })
        ));
        assert!(matches!(
            recover_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 1,
                ..
            })
        ));
        assert_eq!(std::fs::read(&jpath).unwrap(), payload_corrupt);

        // Case B: Flip bit 11 of frame 0's payload_len so it exceeds EOF while frames 1 & 2 remain intact!
        let mut len_exceeds_eof = clean_bytes.clone();
        let len_off = (r0.offset as usize) + 8;
        let orig_len =
            u32::from_le_bytes(len_exceeds_eof[len_off..len_off + 4].try_into().unwrap());
        let inflated = orig_len | (1 << 11); // +2048 bytes > total file length
        len_exceeds_eof[len_off..len_off + 4].copy_from_slice(&inflated.to_le_bytes());
        std::fs::write(&jpath, &len_exceeds_eof).unwrap();

        assert!(matches!(
            scan_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 0,
                ..
            })
        ));
        assert!(matches!(
            recover_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 0,
                ..
            })
        ));
        assert_eq!(std::fs::read(&jpath).unwrap(), len_exceeds_eof);

        // Case C: Corrupt frame 0's payload_len so frame_end lands at EXACT EOF while frames 1 & 2 remain intact!
        let mut len_hits_eof = clean_bytes.clone();
        let exact_eof_len =
            (len_hits_eof.len() as u32) - (r0.offset as u32) - (FRAME_HEADER_LEN as u32);
        len_hits_eof[len_off..len_off + 4].copy_from_slice(&exact_eof_len.to_le_bytes());
        std::fs::write(&jpath, &len_hits_eof).unwrap();

        assert!(matches!(
            recover_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 0,
                ..
            })
        ));
        assert_eq!(std::fs::read(&jpath).unwrap(), len_hits_eof);

        // Case D: Frame 0 has inflated length AND frame 1 has damaged CRC, while frame 2 remains intact.
        // Recovery MUST detect valid later frame seq=2 and refuse destructive truncation!
        let mut multi_corrupt = clean_bytes;
        multi_corrupt[len_off..len_off + 4].copy_from_slice(&inflated.to_le_bytes());
        multi_corrupt[(r1.offset as usize) + 12] ^= 0xFF;
        std::fs::write(&jpath, &multi_corrupt).unwrap();

        assert!(matches!(
            scan_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 0,
                ..
            })
        ));
        assert!(matches!(
            recover_journal(&jpath),
            Err(JournalError::MidFileCorruption {
                expected_seq: 0,
                ..
            })
        ));
        assert_eq!(std::fs::read(&jpath).unwrap(), multi_corrupt);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn exclusive_lock_blocks_concurrent_writer_and_recovery() {
        let dir = temp_dir("lock");
        let jpath = dir.join("locked.bgj");

        let writer = JournalWriter::create_new(&jpath, SyncMode::AlwaysFsync).unwrap();
        assert!(matches!(
            JournalWriter::open_append(&jpath, SyncMode::AlwaysFsync),
            Err(JournalError::Locked { .. })
        ));
        assert!(matches!(
            recover_journal(&jpath),
            Err(JournalError::Locked { .. })
        ));

        drop(writer);
        // Once released, both open_append and recover succeed cleanly.
        let report = recover_journal(&jpath).unwrap();
        assert_eq!(report.valid_frames, 0);
        let _reopened = JournalWriter::open_append(&jpath, SyncMode::AlwaysFsync).unwrap();

        let _ = std::fs::remove_dir_all(&dir);
    }
}
