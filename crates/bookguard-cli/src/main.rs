#![forbid(unsafe_code)]

use std::env;
use std::path::{Path, PathBuf};
use std::process::ExitCode;
use std::time::Duration;

use bookguard_core::{
    BenchConfig, BuildInfo, DEFAULT_BENCH_MESSAGES, DEFAULT_BENCH_ROUNDS, DEFAULT_BENCH_SEED,
    DEFAULT_BENCH_WARMUP, DEFAULT_FAULT_SEED, EngineConfig, FaultMode, KRAKEN_WS_V2_URL,
    SessionManifest, Symbol, recover_journal, replay_path, run_fault_suite, run_hot_path_benchmark,
};
use bookguard_live::{DEFAULT_MAX_RESYNCS, LiveConfig, run_live_session_blocking};

const CLI_VERSION: &str = env!("CARGO_PKG_VERSION");
const GIT_SHA: &str = env!("BOOKGUARD_GIT_SHA");
const GIT_DIRTY_RAW: &str = env!("BOOKGUARD_GIT_DIRTY");

const HELP_TEXT: &str = "\
BookGuard — deterministic market-data integrity & L2 order-book engine

Usage:
  bookguard [OPTIONS]
  bookguard demo [--mode <all|MODE>] [--seed <U64>] [--symbol <SYM>] [--json]
  bookguard bench [--symbol <SYM>] [--depth <N>] [--messages <N>] [--warmup <N>] [--rounds <N>] [--seed <U64>] [--json]
  bookguard live [--symbol <SYM>] [--depth <10|25|100|500|1000>] [--stale-ms <MS>] [--max-messages <N>] [--duration-secs <S>] [--capture-journal <PATH>] [--manifest <PATH>] [--url <WS_URL>] [--json]
  bookguard replay <PATH> [--manifest <MANIFEST>] [--symbol <SYM>] [--depth <N>] [--stale-ms <MS>] [--json]
  bookguard recover <JOURNAL> [--json]
  bookguard verify-manifest <MANIFEST> <JOURNAL>

Fault modes (for `demo --mode`):
  all, dropped-delta, reordered-delta, corrupted-checksum,
  crossed-book, stale-feed, torn-journal

Options:
  -V, --version   Print version and source revision metadata
  -h, --help      Print this help message";

const DEMO_HELP_TEXT: &str = "\
BookGuard offline fault-injection demo (zero network required)

Usage:
  bookguard demo [--mode <all|MODE>] [--seed <U64>] [--symbol <SYM>] [--json]

Fault modes:
  all                 Run all six fault scenarios (default)
  dropped-delta       Drop an interior live delta to force CRC32 divergence
  reordered-delta     Swap two adjacent deltas across monotonic receipt slots
  corrupted-checksum  Corrupt wire quantity while preserving original CRC32
  crossed-book        Inject bid > best ask with a recomputed valid CRC32
  stale-feed          Advance deterministic clock past max_staleness
  torn-journal        Truncate binary .bgj journal mid-frame and recover

Options:
  --mode <MODE>       Select a single fault mode or `all`
  --seed <U64>        Deterministic seed (default: 20260319)
  --symbol <SYM>      Canonical instrument symbol (default: BTC/USD)
  --json              Emit structured JSON report
  -h, --help          Print this help message";

const BENCH_HELP_TEXT: &str = "\
BookGuard offline Baseline vs. Optimized hot-path benchmark (zero network required)

Usage:
  bookguard bench [--symbol <SYM>] [--depth <N>] [--messages <N>] [--warmup <N>] [--rounds <N>] [--seed <U64>] [--json]

Options:
  --symbol <SYM>      Canonical instrument symbol (default: BTC/USD)
  --depth <N>         Book depth bound >= 1 (default: 10)
  --messages <N>      Messages per measured round (default: 10000)
  --warmup <N>        Warmup messages per path before timing (default: 1000)
  --rounds <N>        Interleaved A/B measurement rounds (default: 5)
  --seed <U64>        Deterministic corpus seed (default: 20260401)
  --json              Emit structured JSON report
  -h, --help          Print this help message";

const LIVE_HELP_TEXT: &str = "\
BookGuard opt-in read-only public Kraken WebSocket v2 verifier (unauthenticated)

Usage:
  bookguard live [--symbol <SYM>] [--depth <N>] [--stale-ms <MS>] [--max-messages <N>] [--duration-secs <S>] [--capture-journal <PATH>] [--manifest <PATH>] [--url <WS_URL>] [--json]

Options:
  --symbol <SYM>            Canonical Kraken v2 symbol (default: BTC/USD)
  --depth <N>               Book depth: 10, 25, 100, 500, or 1000 (default: 10)
  --stale-ms <MS>           Staleness threshold in milliseconds (default: 10000)
  --max-messages <N>        Stop cleanly after N book messages (default: 25)
  --duration-secs <S>       Maximum wall-clock duration in seconds (default: 30)
  --capture-journal <PATH>  Optional opt-in .bgj capture file (never commit live captures)
  --manifest <PATH>         Optional SHA-256 manifest output (requires --capture-journal)
  --url <WS_URL>            Override WebSocket endpoint (default: wss://ws.kraken.com/v2)
  --json                    Emit structured JSON report
  -h, --help                Print this help message";

#[must_use]
fn build_info() -> BuildInfo {
    let git_dirty = match GIT_DIRTY_RAW {
        "true" => Some(true),
        "false" => Some(false),
        _ => None,
    };

    BuildInfo {
        version: CLI_VERSION,
        git_sha: GIT_SHA,
        git_dirty,
    }
}

fn dispatch(args: &[String]) -> Result<String, String> {
    match args {
        [] => Ok(HELP_TEXT.to_owned()),
        [flag] if flag == "--version" || flag == "-V" || flag == "version" => {
            Ok(build_info().format_version_line())
        }
        [flag] if flag == "--help" || flag == "-h" || flag == "help" => Ok(HELP_TEXT.to_owned()),
        [cmd, rest @ ..] if cmd == "demo" => run_demo(rest),
        [cmd, rest @ ..] if cmd == "bench" => run_bench(rest),
        [cmd, rest @ ..] if cmd == "live" => run_live(rest),
        [cmd, rest @ ..] if cmd == "replay" => run_replay(rest),
        [cmd, rest @ ..] if cmd == "recover" => run_recover(rest),
        [cmd, rest @ ..] if cmd == "verify-manifest" => run_verify_manifest(rest),
        other => Err(format!(
            "bookguard: unrecognized arguments: {}\nRun `bookguard --help` for usage.",
            other.join(" ")
        )),
    }
}

fn run_demo(args: &[String]) -> Result<String, String> {
    let mut mode_arg: Option<String> = None;
    let mut seed_arg: Option<u64> = None;
    let mut symbol_arg: Option<String> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(DEMO_HELP_TEXT.to_owned()),
            "--mode" => {
                if mode_arg.is_some() {
                    return Err("bookguard demo: duplicate --mode option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard demo: --mode requires a value".to_owned())?;
                mode_arg = Some(val.clone());
            }
            "--seed" => {
                if seed_arg.is_some() {
                    return Err("bookguard demo: duplicate --seed option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard demo: --seed requires a u64 value".to_owned())?;
                let parsed = val
                    .parse()
                    .map_err(|_| format!("bookguard demo: invalid --seed value {val:?}"))?;
                seed_arg = Some(parsed);
            }
            "--symbol" => {
                if symbol_arg.is_some() {
                    return Err("bookguard demo: duplicate --symbol option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard demo: --symbol requires a value".to_owned())?;
                symbol_arg = Some(val.clone());
            }
            "--json" => {
                as_json = true;
            }
            other => {
                return Err(format!("bookguard demo: unrecognized argument {other:?}"));
            }
        }
        i += 1;
    }

    let seed = seed_arg.unwrap_or(DEFAULT_FAULT_SEED);
    let symbol_raw = symbol_arg.as_deref().unwrap_or("BTC/USD");
    let symbol = Symbol::parse(symbol_raw).map_err(|e| format!("bookguard demo: {e}"))?;
    let modes: Vec<FaultMode> = match mode_arg.as_deref() {
        None => FaultMode::ALL.to_vec(),
        Some(raw) if raw.eq_ignore_ascii_case("all") => FaultMode::ALL.to_vec(),
        Some(raw) => vec![FaultMode::parse(raw).map_err(|e| format!("bookguard demo: {e}"))?],
    };

    let report =
        run_fault_suite(&symbol, seed, &modes).map_err(|e| format!("bookguard demo: {e}"))?;

    let rendered = if as_json {
        serde_json::to_string_pretty(&report).map_err(|e| format!("bookguard demo: {e}"))?
    } else {
        report.format_text()
    };

    if report.all_passed {
        Ok(rendered)
    } else {
        Err(format!(
            "{rendered}\nbookguard demo: one or more fault scenarios failed verification"
        ))
    }
}

fn run_bench(args: &[String]) -> Result<String, String> {
    let mut symbol_arg: Option<String> = None;
    let mut depth_arg: Option<usize> = None;
    let mut messages_arg: Option<usize> = None;
    let mut warmup_arg: Option<usize> = None;
    let mut rounds_arg: Option<usize> = None;
    let mut seed_arg: Option<u64> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(BENCH_HELP_TEXT.to_owned()),
            "--symbol" => {
                if symbol_arg.is_some() {
                    return Err("bookguard bench: duplicate --symbol option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard bench: --symbol requires a value".to_owned())?;
                symbol_arg = Some(val.clone());
            }
            "--depth" => {
                if depth_arg.is_some() {
                    return Err("bookguard bench: duplicate --depth option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard bench: --depth requires a value".to_owned())?;
                let parsed: usize = val
                    .parse()
                    .map_err(|_| format!("bookguard bench: invalid --depth value {val:?}"))?;
                depth_arg = Some(parsed);
            }
            "--messages" => {
                if messages_arg.is_some() {
                    return Err("bookguard bench: duplicate --messages option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard bench: --messages requires a value".to_owned())?;
                let parsed: usize = val
                    .parse()
                    .map_err(|_| format!("bookguard bench: invalid --messages value {val:?}"))?;
                messages_arg = Some(parsed);
            }
            "--warmup" => {
                if warmup_arg.is_some() {
                    return Err("bookguard bench: duplicate --warmup option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard bench: --warmup requires a value".to_owned())?;
                let parsed: usize = val
                    .parse()
                    .map_err(|_| format!("bookguard bench: invalid --warmup value {val:?}"))?;
                warmup_arg = Some(parsed);
            }
            "--rounds" => {
                if rounds_arg.is_some() {
                    return Err("bookguard bench: duplicate --rounds option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard bench: --rounds requires a value".to_owned())?;
                let parsed: usize = val
                    .parse()
                    .map_err(|_| format!("bookguard bench: invalid --rounds value {val:?}"))?;
                rounds_arg = Some(parsed);
            }
            "--seed" => {
                if seed_arg.is_some() {
                    return Err("bookguard bench: duplicate --seed option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard bench: --seed requires a u64 value".to_owned())?;
                let parsed: u64 = val
                    .parse()
                    .map_err(|_| format!("bookguard bench: invalid --seed value {val:?}"))?;
                seed_arg = Some(parsed);
            }
            "--json" => {
                as_json = true;
            }
            other => {
                return Err(format!("bookguard bench: unrecognized argument {other:?}"));
            }
        }
        i += 1;
    }

    let symbol = Symbol::parse(symbol_arg.as_deref().unwrap_or("BTC/USD"))
        .map_err(|e| format!("bookguard bench: {e}"))?;
    let cfg = BenchConfig {
        symbol,
        depth: depth_arg.unwrap_or(10),
        messages: messages_arg.unwrap_or(DEFAULT_BENCH_MESSAGES),
        warmup: warmup_arg.unwrap_or(DEFAULT_BENCH_WARMUP),
        rounds: rounds_arg.unwrap_or(DEFAULT_BENCH_ROUNDS),
        seed: seed_arg.unwrap_or(DEFAULT_BENCH_SEED),
    };

    let report = run_hot_path_benchmark(&cfg).map_err(|e| format!("bookguard bench: {e}"))?;
    if as_json {
        serde_json::to_string_pretty(&report).map_err(|e| format!("bookguard bench: {e}"))
    } else {
        Ok(report.format_text())
    }
}

fn run_live(args: &[String]) -> Result<String, String> {
    let mut symbol_arg: Option<String> = None;
    let mut depth_arg: Option<usize> = None;
    let mut stale_ms_arg: Option<u64> = None;
    let mut max_messages_arg: Option<u64> = None;
    let mut duration_secs_arg: Option<u64> = None;
    let mut capture_journal_arg: Option<PathBuf> = None;
    let mut manifest_arg: Option<PathBuf> = None;
    let mut url_arg: Option<String> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "-h" | "--help" => return Ok(LIVE_HELP_TEXT.to_owned()),
            "--symbol" => {
                if symbol_arg.is_some() {
                    return Err("bookguard live: duplicate --symbol option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --symbol requires a value".to_owned())?;
                symbol_arg = Some(val.clone());
            }
            "--depth" => {
                if depth_arg.is_some() {
                    return Err("bookguard live: duplicate --depth option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --depth requires a value".to_owned())?;
                let parsed: usize = val
                    .parse()
                    .map_err(|_| format!("bookguard live: invalid --depth value {val:?}"))?;
                depth_arg = Some(parsed);
            }
            "--stale-ms" => {
                if stale_ms_arg.is_some() {
                    return Err("bookguard live: duplicate --stale-ms option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --stale-ms requires a value".to_owned())?;
                let parsed: u64 = val
                    .parse()
                    .map_err(|_| format!("bookguard live: invalid --stale-ms value {val:?}"))?;
                stale_ms_arg = Some(parsed);
            }
            "--max-messages" => {
                if max_messages_arg.is_some() {
                    return Err("bookguard live: duplicate --max-messages option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --max-messages requires a value".to_owned())?;
                let parsed: u64 = val
                    .parse()
                    .map_err(|_| format!("bookguard live: invalid --max-messages value {val:?}"))?;
                max_messages_arg = Some(parsed);
            }
            "--duration-secs" => {
                if duration_secs_arg.is_some() {
                    return Err("bookguard live: duplicate --duration-secs option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --duration-secs requires a value".to_owned())?;
                let parsed: u64 = val.parse().map_err(|_| {
                    format!("bookguard live: invalid --duration-secs value {val:?}")
                })?;
                duration_secs_arg = Some(parsed);
            }
            "--capture-journal" => {
                if capture_journal_arg.is_some() {
                    return Err("bookguard live: duplicate --capture-journal option".to_owned());
                }
                i += 1;
                let val = args.get(i).ok_or_else(|| {
                    "bookguard live: --capture-journal requires a path".to_owned()
                })?;
                capture_journal_arg = Some(PathBuf::from(val));
            }
            "--manifest" => {
                if manifest_arg.is_some() {
                    return Err("bookguard live: duplicate --manifest option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --manifest requires a path".to_owned())?;
                manifest_arg = Some(PathBuf::from(val));
            }
            "--url" => {
                if url_arg.is_some() {
                    return Err("bookguard live: duplicate --url option".to_owned());
                }
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard live: --url requires a value".to_owned())?;
                url_arg = Some(val.clone());
            }
            "--json" => {
                as_json = true;
            }
            other => {
                return Err(format!("bookguard live: unrecognized argument {other:?}"));
            }
        }
        i += 1;
    }

    let symbol = Symbol::parse(symbol_arg.as_deref().unwrap_or("BTC/USD"))
        .map_err(|e| format!("bookguard live: {e}"))?;
    let cfg = LiveConfig {
        url: url_arg.unwrap_or_else(|| KRAKEN_WS_V2_URL.to_owned()),
        symbol,
        depth: depth_arg.unwrap_or(10),
        max_staleness: Duration::from_millis(stale_ms_arg.unwrap_or(10_000)),
        max_book_messages: Some(max_messages_arg.unwrap_or(25)),
        max_duration: Duration::from_secs(duration_secs_arg.unwrap_or(30)),
        max_resyncs: DEFAULT_MAX_RESYNCS,
        capture_journal: capture_journal_arg,
        capture_manifest: manifest_arg,
    };

    let report = run_live_session_blocking(cfg).map_err(|e| format!("bookguard live: {e}"))?;
    let rendered = if as_json {
        serde_json::to_string_pretty(&report).map_err(|e| format!("bookguard live: {e}"))?
    } else {
        report.format_text()
    };

    if report.non_live_quotes_emitted == 0 {
        Ok(rendered)
    } else {
        Err(format!(
            "{rendered}\nbookguard live: safety invariant violated (non_live_quotes_emitted > 0)"
        ))
    }
}

fn run_replay(args: &[String]) -> Result<String, String> {
    let mut input_path: Option<PathBuf> = None;
    let mut manifest_path: Option<PathBuf> = None;
    let mut symbol_raw: Option<String> = None;
    let mut depth_opt: Option<Option<usize>> = None;
    let mut stale_ms_opt: Option<u64> = None;
    let mut as_json = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--manifest" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard replay: --manifest requires a path".to_owned())?;
                manifest_path = Some(PathBuf::from(val));
            }
            "--symbol" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard replay: --symbol requires a value".to_owned())?;
                symbol_raw = Some(val.clone());
            }
            "--depth" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard replay: --depth requires a value".to_owned())?;
                if val.eq_ignore_ascii_case("unbounded") {
                    depth_opt = Some(None);
                } else {
                    let parsed: usize = val
                        .parse()
                        .map_err(|_| format!("bookguard replay: invalid --depth value {val:?}"))?;
                    depth_opt = Some(Some(parsed));
                }
            }
            "--stale-ms" => {
                i += 1;
                let val = args
                    .get(i)
                    .ok_or_else(|| "bookguard replay: --stale-ms requires a value".to_owned())?;
                let parsed = val
                    .parse()
                    .map_err(|_| format!("bookguard replay: invalid --stale-ms value {val:?}"))?;
                stale_ms_opt = Some(parsed);
            }
            "--json" => {
                as_json = true;
            }
            other if other.starts_with('-') => {
                return Err(format!("bookguard replay: unknown option {other:?}"));
            }
            path_arg => {
                if input_path.is_some() {
                    return Err(format!(
                        "bookguard replay: unexpected extra positional argument {path_arg:?}"
                    ));
                }
                input_path = Some(PathBuf::from(path_arg));
            }
        }
        i += 1;
    }

    let path = input_path.ok_or_else(|| "bookguard replay: missing <PATH> argument".to_owned())?;

    // If a manifest is supplied and symbol/depth were not explicitly overridden, inherit them.
    let manifest_meta = match &manifest_path {
        Some(mpath) => {
            Some(SessionManifest::read_from(mpath).map_err(|e| format!("bookguard replay: {e}"))?)
        }
        None => None,
    };

    let sym_str = symbol_raw
        .or_else(|| manifest_meta.as_ref().map(|m| m.symbol.clone()))
        .unwrap_or_else(|| "BTC/USD".to_owned());
    let symbol = Symbol::parse(&sym_str).map_err(|e| format!("bookguard replay: {e}"))?;

    let max_depth = match depth_opt {
        Some(explicit) => explicit,
        None => manifest_meta.as_ref().map_or(Some(10), |m| m.max_depth),
    };

    let max_staleness = stale_ms_opt
        .map(Duration::from_millis)
        .or_else(|| {
            manifest_meta
                .as_ref()
                .and_then(SessionManifest::max_staleness)
        })
        .unwrap_or_else(|| Duration::from_millis(5_000));

    let config = EngineConfig::new(symbol, max_depth, max_staleness);
    let report = replay_path(config, &path, manifest_path.as_deref())
        .map_err(|e| format!("bookguard replay: {e}"))?;

    if as_json {
        serde_json::to_string_pretty(&report).map_err(|e| format!("bookguard replay: {e}"))
    } else {
        Ok(report.format_text())
    }
}

fn run_recover(args: &[String]) -> Result<String, String> {
    let mut journal_path: Option<PathBuf> = None;
    let mut as_json = false;

    for arg in args {
        match arg.as_str() {
            "--json" => as_json = true,
            other if other.starts_with('-') => {
                return Err(format!("bookguard recover: unknown option {other:?}"));
            }
            path_arg => {
                if journal_path.is_some() {
                    return Err(format!(
                        "bookguard recover: unexpected extra argument {path_arg:?}"
                    ));
                }
                journal_path = Some(PathBuf::from(path_arg));
            }
        }
    }

    let path =
        journal_path.ok_or_else(|| "bookguard recover: missing <JOURNAL> argument".to_owned())?;
    let report = recover_journal(&path).map_err(|e| format!("bookguard recover: {e}"))?;

    if as_json {
        serde_json::to_string_pretty(&report).map_err(|e| format!("bookguard recover: {e}"))
    } else if report.truncated_bytes == 0 {
        Ok(format!(
            "clean journal: {} ({} valid frames, {} bytes, 0 truncated)",
            report.journal_path, report.valid_frames, report.valid_bytes
        ))
    } else {
        Ok(format!(
            "recovered journal: {} ({} valid frames, {} valid bytes, {} truncated bytes quarantined to {})",
            report.journal_path,
            report.valid_frames,
            report.valid_bytes,
            report.truncated_bytes,
            report.quarantine_path.as_deref().unwrap_or("<none>")
        ))
    }
}

fn run_verify_manifest(args: &[String]) -> Result<String, String> {
    if args.len() != 2 {
        return Err(
            "bookguard verify-manifest: expected <MANIFEST> <JOURNAL> arguments".to_owned(),
        );
    }
    let manifest_path = Path::new(&args[0]);
    let journal_path = Path::new(&args[1]);

    let manifest = SessionManifest::read_from(manifest_path)
        .map_err(|e| format!("bookguard verify-manifest: {e}"))?;
    manifest
        .verify_journal(journal_path)
        .map_err(|e| format!("bookguard verify-manifest: {e}"))?;

    Ok(format!(
        "OK: manifest verified ({} frames, {} bytes, sha256={})",
        manifest.frame_count, manifest.journal_bytes, manifest.journal_sha256
    ))
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    match dispatch(&args) {
        Ok(output) => {
            println!("{output}");
            ExitCode::SUCCESS
        }
        Err(err) => {
            eprintln!("{err}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_and_core_share_workspace_version() {
        assert_eq!(CLI_VERSION, bookguard_core::version());
    }

    #[test]
    fn version_flag_emits_version_and_revision_metadata() {
        let out = dispatch(&["--version".to_owned()]).expect("version flag should succeed");
        assert!(out.starts_with(&format!("bookguard {} (", bookguard_core::version())));
        assert!(
            out.ends_with(", clean)") || out.ends_with(", dirty)") || out.ends_with(", unknown)"),
            "unexpected version format: {out}"
        );
    }

    #[test]
    fn short_version_and_help_flags_succeed() {
        let short_v = dispatch(&["-V".to_owned()]).expect("-V should succeed");
        let long_v = dispatch(&["--version".to_owned()]).expect("--version should succeed");
        assert_eq!(short_v, long_v);

        let help = dispatch(&["--help".to_owned()]).expect("--help should succeed");
        assert!(help.contains("Usage:"));
        assert!(help.contains("demo"));
        assert!(help.contains("bench"));
        assert!(help.contains("live"));
        assert!(help.contains("replay"));
        assert!(help.contains("recover"));
        assert!(help.contains("verify-manifest"));
    }

    #[test]
    fn unknown_flag_returns_error() {
        let err = dispatch(&["--not-a-flag".to_owned()]).expect_err("unknown flag must fail");
        assert!(err.contains("unrecognized arguments"));
    }
}
