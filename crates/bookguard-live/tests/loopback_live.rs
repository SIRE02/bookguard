#![forbid(unsafe_code)]

use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use bookguard_core::{EngineConfig, Level, OrderBook, Symbol, kraken_crc32, replay_journal};
use bookguard_live::{LiveConfig, run_live_session};
use futures_util::{SinkExt, StreamExt};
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

/// 100% offline loopback WebSocket test proving:
/// 1. Subscribe -> Snapshot -> Valid Update -> Corrupt Update (CRC32 mismatch) ->
///    Automatic `unsubscribe` + `subscribe` resync -> Fresh Snapshot -> Valid Update -> Live!
/// 2. Zero non-live quotes emitted (`non_live_quotes_emitted == 0`).
/// 3. Captured `.bgj` journal + `SessionManifest` replays identically offline!
#[tokio::test]
async fn offline_loopback_kraken_v2_verifies_crc_auto_resyncs_and_captures_replayable_journal() {
    let sym = Symbol::parse("BTC/USD").unwrap();

    // Precompute exact valid Kraken WS v2 CRC32s for our synthetic loopback stream.
    let mut book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    let snap1_bids = vec![
        Level::parse("95000.10", "1.25000000").unwrap(),
        Level::parse("94999.50", "2.50000000").unwrap(),
    ];
    let snap1_asks = vec![
        Level::parse("95000.20", "0.00450000").unwrap(),
        Level::parse("95001.00", "3.00000000").unwrap(),
    ];
    book.apply_snapshot(snap1_bids, snap1_asks).unwrap();
    let snap1_crc = kraken_crc32(&book);

    book.apply_delta(
        [Level::parse("95000.15", "0.80000000").unwrap()],
        [Level::parse("95000.20", "0.00900000").unwrap()],
    );
    let upd1_crc = kraken_crc32(&book);

    // Recovery snapshot after auto-resync.
    let mut rec_book = OrderBook::new(sym.clone(), Some(10)).unwrap();
    let snap2_bids = vec![
        Level::parse("95001.00", "1.00000000").unwrap(),
        Level::parse("95000.50", "2.00000000").unwrap(),
    ];
    let snap2_asks = vec![
        Level::parse("95001.20", "0.50000000").unwrap(),
        Level::parse("95002.00", "1.50000000").unwrap(),
    ];
    rec_book.apply_snapshot(snap2_bids, snap2_asks).unwrap();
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

        // 1. Expect initial subscribe request.
        let sub_msg = ws.next().await.unwrap().unwrap();
        let sub_txt = sub_msg.into_text().unwrap();
        assert!(sub_txt.contains(r#""method":"subscribe""#));
        assert!(sub_txt.contains(r#""BTC/USD""#));

        // Send ack + heartbeat + valid snapshot + valid update + corrupted update.
        ws.send(Message::Text(
            r#"{"method":"subscribe","success":true,"result":{"channel":"book"}}"#.into(),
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

        // 2. Expect automatic unsubscribe + subscribe resync from bookguard-live!
        let unsub_msg = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(unsub_msg.contains(r#""method":"unsubscribe""#));
        let resub_msg = ws.next().await.unwrap().unwrap().into_text().unwrap();
        assert!(resub_msg.contains(r#""method":"subscribe""#));

        ws.send(Message::Text(
            r#"{"method":"subscribe","success":true,"result":{"channel":"book"}}"#.into(),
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
        max_staleness: Duration::from_secs(5),
        max_book_messages: Some(5),
        max_duration: Duration::from_secs(10),
        max_resyncs: 3,
        capture_journal: Some(jpath.clone()),
        capture_manifest: Some(mpath.clone()),
    };

    let report = run_live_session(cfg).await.expect("loopback live session");
    server.await.unwrap();

    assert_eq!(report.final_state, "Live");
    assert_eq!(report.book_messages_processed, 5);
    assert_eq!(report.snapshots_applied, 2);
    assert_eq!(report.deltas_applied, 2);
    assert_eq!(report.heartbeats_received, 1);
    assert_eq!(report.invalidations, 1);
    assert_eq!(report.checksum_mismatches, 1);
    assert_eq!(report.resyncs_triggered, 1);
    assert_eq!(report.resyncs_completed, 1);
    assert_eq!(report.quotes_emitted, 4);
    assert_eq!(report.quotes_suppressed, 1);
    assert_eq!(report.non_live_quotes_emitted, 0);
    assert!(report.manifest_sha256.is_some());

    // Offline deterministic replay of the captured live session must match live counters!
    let replay_cfg = EngineConfig::new(sym, Some(10), Duration::from_secs(5));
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
