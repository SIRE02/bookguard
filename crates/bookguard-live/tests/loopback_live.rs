#![forbid(unsafe_code)]

use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bookguard_core::{
    EngineConfig, Level, OrderBook, SessionManifest, Symbol, kraken_crc32, replay_journal,
};
use bookguard_live::{LiveConfig, LiveError, run_live_session};
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::net::TcpListener;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

static TMP_COUNTER: AtomicU64 = AtomicU64::new(0);

struct TempDirGuard {
    path: PathBuf,
}

impl TempDirGuard {
    fn new(tag: &str) -> Self {
        let pid = std::process::id();
        let base = std::env::temp_dir();
        for _ in 0..1_024 {
            let seq = TMP_COUNTER.fetch_add(1, Ordering::Relaxed);
            let path = base.join(format!("bookguard_live_{tag}_{pid}_{seq}"));
            match fs::create_dir(&path) {
                Ok(()) => return Self { path },
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(err) => panic!("failed to create temp dir: {err}"),
            }
        }
        panic!("unable to allocate unique temp dir");
    }
}

impl Drop for TempDirGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.path);
    }
}

fn extract_req_id(raw: &str) -> u64 {
    let v: Value = serde_json::from_str(raw).expect("valid client JSON");
    v.get("req_id")
        .and_then(Value::as_u64)
        .expect("client must send req_id")
}

/// 100% offline loopback WebSocket test proving:
/// 1. Correlated `req_id` initial subscribe -> Snapshot -> Valid Update -> Corrupt Update (CRC32 mismatch).
/// 2. During resync (`AwaitingUnsubAck` & `AwaitingResubAck`), a stale queued CRC-valid Snapshot
///    from the previous subscription is DISCARDED and never completes resync or emits a quote!
/// 3. Only after `unsubscribe` ack -> `subscribe` ack is confirmed does the fresh Snapshot restore `Live`.
/// 4. Captured `.bgj` journal + `SessionManifest` (with persisted `max_staleness_ms`) replays identically!
#[tokio::test]
async fn offline_loopback_correlated_resync_discards_stale_snapshots_and_persists_manifest() {
    let sym = Symbol::parse("BTC/USD").unwrap();

    let mut book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    book.apply_snapshot(
        [
            Level::parse("95000.10", "1.25000000").unwrap(),
            Level::parse("94999.50", "2.50000000").unwrap(),
        ],
        [
            Level::parse("95000.20", "0.00450000").unwrap(),
            Level::parse("95001.00", "3.00000000").unwrap(),
        ],
    )
    .unwrap();
    let snap1_crc = kraken_crc32(&book);

    book.apply_delta(
        [Level::parse("95000.15", "0.80000000").unwrap()],
        [Level::parse("95000.20", "0.00900000").unwrap()],
    );
    let upd1_crc = kraken_crc32(&book);

    let mut rec_book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    rec_book
        .apply_snapshot(
            [
                Level::parse("95001.00", "1.00000000").unwrap(),
                Level::parse("95000.50", "2.00000000").unwrap(),
            ],
            [
                Level::parse("95001.20", "0.50000000").unwrap(),
                Level::parse("95002.00", "1.50000000").unwrap(),
            ],
        )
        .unwrap();
    let snap2_crc = kraken_crc32(&rec_book);

    rec_book.apply_delta(
        [Level::parse("95001.00", "1.50000000").unwrap()],
        std::iter::empty(),
    );
    let upd2_crc = kraken_crc32(&rec_book);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        // 1. Expect initial subscribe request with req_id.
        let sub_txt = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(sub_txt.contains(r#""method":"subscribe""#));
        let sub_id = extract_req_id(&sub_txt);

        ws.send(Message::Text(
            format!(
                r#"{{"method":"subscribe","success":true,"req_id":{sub_id},"result":{{"channel":"book"}}}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(r#"{"channel":"heartbeat"}"#.into()))
            .await
            .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.25000000}},{{"price":94999.50,"qty":2.50000000}}],"asks":[{{"price":95000.20,"qty":0.00450000}},{{"price":95001.00,"qty":3.00000000}}],"checksum":{snap1_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"update","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.15,"qty":0.80000000}}],"asks":[{{"price":95000.20,"qty":0.00900000}}],"checksum":{upd1_crc},"timestamp":"2026-03-30T12:00:01.000000Z"}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
        // Deliberate bad checksum to trigger automatic resync!
        ws.send(Message::Text(
            r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":95000.18,"qty":0.50000000}],"asks":[],"checksum":12345,"timestamp":"2026-03-30T12:00:02.000000Z"}]}"#
                .into(),
        ))
        .await
        .unwrap();

        // 2. Client MUST send ONLY `unsubscribe` first and wait for ack before `subscribe`.
        let unsub_txt = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(unsub_txt.contains(r#""method":"unsubscribe""#));
        let unsub_id = extract_req_id(&unsub_txt);

        // Inject a stale queued CRC-valid snapshot BEFORE unsubscribe ack -> MUST be discarded!
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.25000000}},{{"price":94999.50,"qty":2.50000000}}],"asks":[{{"price":95000.20,"qty":0.00450000}},{{"price":95001.00,"qty":3.00000000}}],"checksum":{snap1_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();

        ws.send(Message::Text(
            format!(r#"{{"method":"unsubscribe","success":true,"req_id":{unsub_id}}}"#).into(),
        ))
        .await
        .unwrap();

        // 3. Now client sends replacement `subscribe` with new req_id.
        let resub_txt = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(resub_txt.contains(r#""method":"subscribe""#));
        let resub_id = extract_req_id(&resub_txt);
        assert_ne!(resub_id, sub_id);

        // Inject another stale snapshot BEFORE resubscribe ack -> MUST ALSO be discarded!
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.25000000}},{{"price":94999.50,"qty":2.50000000}}],"asks":[{{"price":95000.20,"qty":0.00450000}},{{"price":95001.00,"qty":3.00000000}}],"checksum":{snap1_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();

        // Confirm replacement subscription, then send fresh recovery snapshot + live update.
        ws.send(Message::Text(
            format!(
                r#"{{"method":"subscribe","success":true,"req_id":{resub_id},"result":{{"channel":"book"}}}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95001.00,"qty":1.00000000}},{{"price":95000.50,"qty":2.00000000}}],"asks":[{{"price":95001.20,"qty":0.50000000}},{{"price":95002.00,"qty":1.50000000}}],"checksum":{snap2_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"update","data":[{{"symbol":"BTC/USD","bids":[{{"price":95001.00,"qty":1.50000000}}],"asks":[],"checksum":{upd2_crc},"timestamp":"2026-03-30T12:00:04.000000Z"}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
    });

    let tmp = TempDirGuard::new("loopback");
    let jpath = tmp.path.join("live_capture.bgj");
    let mpath = tmp.path.join("live_capture.manifest.json");

    let cfg = LiveConfig {
        url: format!("ws://{addr}"),
        symbol: sym.clone(),
        depth: 10,
        max_staleness: Duration::from_secs(10),
        max_book_messages: Some(5),
        max_duration: Duration::from_secs(10),
        max_resyncs: 3,
        capture_journal: Some(jpath.clone()),
        capture_manifest: Some(mpath.clone()),
    };

    let report = run_live_session(cfg).await.expect("loopback live session");
    server.await.unwrap();

    assert_eq!(report.final_state, "Live");
    assert_eq!(report.max_staleness_ms, 10_000);
    assert_eq!(report.book_messages_processed, 5);
    assert_eq!(report.snapshots_applied, 2);
    assert_eq!(report.deltas_applied, 2);
    assert_eq!(report.heartbeats_received, 1);
    assert_eq!(report.stale_frames_discarded_during_resync, 2);
    assert_eq!(report.invalidations, 1);
    assert_eq!(report.checksum_mismatches, 1);
    assert_eq!(report.resyncs_triggered, 1);
    assert_eq!(report.resyncs_completed, 1);
    assert_eq!(report.quotes_emitted, 4);
    assert_eq!(report.quotes_suppressed, 1);
    assert_eq!(report.non_live_quotes_emitted, 0);
    assert!(report.manifest_sha256.is_some());

    // Manifest persists exact live staleness threshold so replay inherits it seamlessly.
    let manifest = SessionManifest::read_from(&mpath).unwrap();
    assert_eq!(manifest.max_staleness_ms, Some(10_000));

    // Offline deterministic replay of the captured live session must match live counters!
    let replay_cfg = EngineConfig::new(sym, Some(10), Duration::from_millis(10_000));
    let replay_a = replay_journal(replay_cfg.clone(), &jpath, Some(&mpath)).unwrap();
    let replay_b = replay_journal(replay_cfg, &jpath, Some(&mpath)).unwrap();
    assert_eq!(replay_a, replay_b);
    assert_eq!(replay_a.final_state, "Live");
    assert_eq!(replay_a.stats.snapshots_applied, 2);
    assert_eq!(replay_a.stats.deltas_applied, 2);
    assert_eq!(replay_a.stats.invalidations, 1);
    assert_eq!(replay_a.stats.resyncs_completed, 1);
    assert_eq!(replay_a.stats.non_live_quotes_emitted, 0);
}

/// Proves H1: a malformed wire frame while `Live` fails closed (triggers `RequestResync`,
/// clears book, discards subsequent updates, and recovers only after a replacement
/// subscription delivers a fresh CRC32-verified snapshot).
#[tokio::test]
async fn offline_loopback_malformed_wire_frame_fails_closed_and_resyncs() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let mut book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    book.apply_snapshot(
        [Level::parse("95000.10", "1.00000000").unwrap()],
        [Level::parse("95000.20", "1.00000000").unwrap()],
    )
    .unwrap();
    let snap_crc = kraken_crc32(&book);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let sub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());
        ws.send(Message::Text(
            format!(r#"{{"method":"subscribe","success":true,"req_id":{sub_id}}}"#).into(),
        ))
        .await
        .unwrap();
        // Valid snapshot -> Live.
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.00000000}}],"asks":[{{"price":95000.20,"qty":1.00000000}}],"checksum":{snap_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();

        // Malformed wire frame while Live -> MUST fail closed and trigger unsubscribe/resync!
        ws.send(Message::Text(
            r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":"not-a-number","qty":1.0}],"checksum":0}]}"#
                .into(),
        ))
        .await
        .unwrap();

        let unsub_txt = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(unsub_txt.contains(r#""method":"unsubscribe""#));
        let unsub_id = extract_req_id(&unsub_txt);
        ws.send(Message::Text(
            format!(r#"{{"method":"unsubscribe","success":true,"req_id":{unsub_id}}}"#).into(),
        ))
        .await
        .unwrap();

        let resub_txt = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(resub_txt.contains(r#""method":"subscribe""#));
        let resub_id = extract_req_id(&resub_txt);
        ws.send(Message::Text(
            format!(r#"{{"method":"subscribe","success":true,"req_id":{resub_id}}}"#).into(),
        ))
        .await
        .unwrap();

        // Fresh recovery snapshot restores Live.
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.00000000}}],"asks":[{{"price":95000.20,"qty":1.00000000}}],"checksum":{snap_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
    });

    let cfg = LiveConfig {
        url: format!("ws://{addr}"),
        symbol: sym,
        depth: 10,
        max_staleness: Duration::from_secs(5),
        max_book_messages: Some(2),
        max_duration: Duration::from_secs(10),
        max_resyncs: 3,
        capture_journal: None,
        capture_manifest: None,
    };

    let report = run_live_session(cfg)
        .await
        .expect("parse-error resync should recover cleanly");
    server.await.unwrap();

    assert_eq!(report.final_state, "Live");
    assert_eq!(report.wire_parse_errors, 1);
    assert_eq!(report.resyncs_triggered, 1);
    assert_eq!(report.resyncs_completed, 1);
    assert_eq!(report.snapshots_applied, 2);
    assert_eq!(report.non_live_quotes_emitted, 0);
}

/// Proves H2: a rejected `unsubscribe` acknowledgement fails closed with `LiveError::ResyncFailed`.
#[tokio::test]
async fn offline_loopback_rejected_unsubscribe_ack_fails_closed() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let sub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());
        ws.send(Message::Text(
            format!(r#"{{"method":"subscribe","success":true,"req_id":{sub_id}}}"#).into(),
        ))
        .await
        .unwrap();
        // Send bad snapshot checksum to trigger resync.
        ws.send(Message::Text(
            r#"{"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD","bids":[{"price":95000.10,"qty":1.0}],"asks":[{"price":95000.20,"qty":1.0}],"checksum":999}]}"#
                .into(),
        ))
        .await
        .unwrap();

        let unsub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());
        ws.send(Message::Text(
            format!(
                r#"{{"method":"unsubscribe","success":false,"req_id":{unsub_id},"error":"unsubscribe denied"}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
    });

    let cfg = LiveConfig {
        url: format!("ws://{addr}"),
        symbol: sym,
        depth: 10,
        max_staleness: Duration::from_secs(5),
        max_book_messages: Some(5),
        max_duration: Duration::from_secs(10),
        max_resyncs: 3,
        capture_journal: None,
        capture_manifest: None,
    };

    let err = run_live_session(cfg)
        .await
        .expect_err("rejected unsubscribe ack must fail closed");
    server.await.unwrap();
    assert!(
        matches!(err, LiveError::ResyncFailed(ref msg) if msg.contains("unsubscribe denied")),
        "unexpected error: {err:?}"
    );
}

/// Proves H2 (strict `req_id` correlation + rejected replacement subscription):
/// missing or mismatched `req_id` acks cannot unlock `AwaitingResubAck`, and a
/// rejected replacement `subscribe` ack fails closed with `SubscriptionRejected`.
#[tokio::test]
async fn offline_loopback_uncorrelated_acks_ignored_and_rejected_resubscribe_fails_closed() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let mut book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    book.apply_snapshot(
        [Level::parse("95000.10", "1.00000000").unwrap()],
        [Level::parse("95000.20", "1.00000000").unwrap()],
    )
    .unwrap();
    let snap_crc = kraken_crc32(&book);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let sub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());
        ws.send(Message::Text(
            format!(r#"{{"method":"subscribe","success":true,"req_id":{sub_id}}}"#).into(),
        ))
        .await
        .unwrap();
        // Trigger resync via bad checksum snapshot.
        ws.send(Message::Text(
            r#"{"channel":"book","type":"snapshot","data":[{"symbol":"BTC/USD","bids":[{"price":95000.10,"qty":1.0}],"asks":[{"price":95000.20,"qty":1.0}],"checksum":999}]}"#
                .into(),
        ))
        .await
        .unwrap();

        let unsub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());
        ws.send(Message::Text(
            format!(r#"{{"method":"unsubscribe","success":true,"req_id":{unsub_id}}}"#).into(),
        ))
        .await
        .unwrap();

        let resub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());

        // Send an uncorrelated ack (missing req_id) and a mismatched req_id ack, then a
        // CRC-valid snapshot: NONE of them may unlock `AwaitingResubAck`!
        ws.send(Message::Text(
            r#"{"method":"subscribe","success":true}"#.into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"method":"subscribe","success":true,"req_id":{}}}"#,
                resub_id + 99
            )
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.00000000}}],"asks":[{{"price":95000.20,"qty":1.00000000}}],"checksum":{snap_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();

        // Finally reject the correlated resubscribe request.
        ws.send(Message::Text(
            format!(
                r#"{{"method":"subscribe","success":false,"req_id":{resub_id},"error":"resub denied"}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
    });

    let cfg = LiveConfig {
        url: format!("ws://{addr}"),
        symbol: sym,
        depth: 10,
        max_staleness: Duration::from_secs(5),
        max_book_messages: Some(2),
        max_duration: Duration::from_secs(10),
        max_resyncs: 3,
        capture_journal: None,
        capture_manifest: None,
    };

    let err = run_live_session(cfg)
        .await
        .expect_err("uncorrelated acks must be ignored and rejected resubscribe must fail");
    server.await.unwrap();
    assert!(
        matches!(err, LiveError::SubscriptionRejected(ref msg) if msg.contains("resub denied")),
        "unexpected error: {err:?}"
    );
}

/// Proves H2 ack timeout inside `select!` fires promptly when an ack never arrives
/// before `ack_deadline` (well before the longer session `max_duration`).
#[tokio::test]
async fn offline_loopback_ack_timeout_fails_inside_select() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let _server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();
        let _ = ws.next().await; // read subscribe, intentionally never ack
        tokio::time::sleep(Duration::from_secs(5)).await;
    });

    let cfg = LiveConfig {
        url: format!("ws://{addr}"),
        symbol: sym,
        depth: 10,
        max_staleness: Duration::from_secs(1), // ack_timeout clamps to 2s (< 10s max_duration)
        max_book_messages: Some(5),
        max_duration: Duration::from_secs(10),
        max_resyncs: 1,
        capture_journal: None,
        capture_manifest: None,
    };

    let err = run_live_session(cfg)
        .await
        .expect_err("missing initial subscribe ack must time out inside select!");
    assert!(
        matches!(err, LiveError::ResyncFailed(ref msg) if msg.contains("timed out waiting for acknowledgement")),
        "unexpected error: {err:?}"
    );
}

/// Proves H1 (`max_resyncs == 0` still records `RequestResync` in journal before returning)
/// and capture-overwrite protection (aliased journal & manifest paths rejected).
#[tokio::test]
async fn offline_loopback_resync_exhaustion_records_loss_of_trust_and_rejects_aliased_capture() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let tmp = TempDirGuard::new("exhaust");

    // 1. Aliased journal and manifest paths must be rejected cleanly before touching disk.
    let same_path = tmp.path.join("aliased.bgj");
    let aliased_cfg = LiveConfig {
        url: "ws://127.0.0.1:1".to_owned(),
        symbol: sym.clone(),
        depth: 10,
        max_staleness: Duration::from_secs(5),
        max_book_messages: Some(5),
        max_duration: Duration::from_secs(5),
        max_resyncs: 1,
        capture_journal: Some(same_path.clone()),
        capture_manifest: Some(same_path.clone()),
    };
    let alias_err = run_live_session(aliased_cfg)
        .await
        .expect_err("aliased journal/manifest must be rejected");
    assert!(matches!(alias_err, LiveError::Config(_)));
    assert!(!same_path.exists());

    // 2. With max_resyncs = 0, a malformed frame after a live snapshot must record
    //    `RequestResync` in the journal BEFORE returning `ResyncLimitExceeded`.
    let mut book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    book.apply_snapshot(
        [Level::parse("95000.10", "1.00000000").unwrap()],
        [Level::parse("95000.20", "1.00000000").unwrap()],
    )
    .unwrap();
    let snap_crc = kraken_crc32(&book);

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(stream).await.unwrap();

        let sub_id = extract_req_id(&ws.next().await.unwrap().unwrap().into_text().unwrap());
        ws.send(Message::Text(
            format!(r#"{{"method":"subscribe","success":true,"req_id":{sub_id}}}"#).into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            format!(
                r#"{{"channel":"book","type":"snapshot","data":[{{"symbol":"BTC/USD","bids":[{{"price":95000.10,"qty":1.00000000}}],"asks":[{{"price":95000.20,"qty":1.00000000}}],"checksum":{snap_crc}}}]}}"#
            )
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            r#"{"channel":"book","type":"update","data":[{"symbol":"BTC/USD","bids":[{"price":"bad","qty":1.0}],"checksum":0}]}"#
                .into(),
        ))
        .await
        .unwrap();
    });

    let jpath = tmp.path.join("exhaust.bgj");
    let cfg = LiveConfig {
        url: format!("ws://{addr}"),
        symbol: sym.clone(),
        depth: 10,
        max_staleness: Duration::from_secs(5),
        max_book_messages: Some(5),
        max_duration: Duration::from_secs(10),
        max_resyncs: 0,
        capture_journal: Some(jpath.clone()),
        capture_manifest: None,
    };

    let err = run_live_session(cfg)
        .await
        .expect_err("max_resyncs=0 must return ResyncLimitExceeded");
    server.await.unwrap();
    assert!(matches!(err, LiveError::ResyncLimitExceeded { limit: 0 }));

    // Replaying the captured journal MUST end in `Resyncing` (proving loss of trust was recorded!).
    let replay_cfg = EngineConfig::new(sym, Some(10), Duration::from_secs(5));
    let rep = replay_journal(replay_cfg, &jpath, None).unwrap();
    assert_eq!(rep.final_state, "Resyncing");
    assert_eq!(rep.stats.non_live_quotes_emitted, 0);
}

/// Strictly opt-in live public Kraken WS v2 smoke test (read-only, unauthenticated).
/// Run explicitly with: `cargo test -p bookguard-live -- --ignored`
#[tokio::test]
#[ignore = "live public Kraken WS v2 network check (opt-in only)"]
async fn live_kraken_public_btc_usd_verifies_real_crc32_checksums() {
    let sym = Symbol::parse("BTC/USD").unwrap();
    let mut cfg = LiveConfig::kraken_public(sym, 10).unwrap();
    cfg.max_book_messages = Some(10);
    cfg.max_duration = Duration::from_secs(20);

    let report = run_live_session(cfg)
        .await
        .expect("live public Kraken WS v2 session");
    assert_eq!(report.final_state, "Live");
    assert!(report.snapshots_applied >= 1);
    assert!(report.quotes_emitted >= 1);
    assert_eq!(report.non_live_quotes_emitted, 0);
}
