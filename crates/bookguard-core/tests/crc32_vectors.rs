#![forbid(unsafe_code)]

use std::fs;
use std::path::PathBuf;

use bookguard_core::{
    ChecksumMismatch, Level, OrderBook, Symbol, kraken_checksum_payload, kraken_crc32,
    verify_kraken_crc32,
};
use serde::Deserialize;

#[derive(Debug, Deserialize)]
struct FixtureFile {
    vectors: Vec<VectorCase>,
}

#[derive(Debug, Deserialize)]
struct VectorCase {
    name: String,
    symbol: String,
    max_depth: Option<usize>,
    snapshot: BookSideLevels,
    #[serde(default)]
    deltas: Vec<DeltaStep>,
    expected_payload: String,
    expected_checksum: u32,
}

#[derive(Debug, Deserialize)]
struct BookSideLevels {
    bids: Vec<RawLevel>,
    asks: Vec<RawLevel>,
}

#[derive(Debug, Deserialize)]
struct DeltaStep {
    bids: Vec<RawLevel>,
    asks: Vec<RawLevel>,
    expected_payload: Option<String>,
    expected_checksum: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct RawLevel {
    price: String,
    qty: String,
}

fn parse_levels(raw: &[RawLevel]) -> Vec<Level> {
    raw.iter()
        .map(|item| {
            Level::parse(&item.price, &item.qty).unwrap_or_else(|e| {
                panic!(
                    "fixture level ({:?}, {:?}) must be valid: {e}",
                    item.price, item.qty
                )
            })
        })
        .collect()
}

fn fixture_path() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("fixtures")
        .join("crc32_vectors.json")
}

#[test]
fn all_crc32_fixture_vectors_match_kraken_oracle() {
    let raw = fs::read_to_string(fixture_path()).expect("fixtures/crc32_vectors.json must exist");
    let fixture: FixtureFile =
        serde_json::from_str(&raw).expect("fixtures/crc32_vectors.json must be valid JSON");

    assert!(
        !fixture.vectors.is_empty(),
        "fixtures/crc32_vectors.json must contain vectors"
    );

    for case in &fixture.vectors {
        let symbol = Symbol::parse(&case.symbol)
            .unwrap_or_else(|e| panic!("invalid symbol in {}: {e}", case.name));
        let mut book = OrderBook::new(symbol, case.max_depth)
            .unwrap_or_else(|e| panic!("invalid max_depth in {}: {e}", case.name));

        book.apply_snapshot(
            parse_levels(&case.snapshot.bids),
            parse_levels(&case.snapshot.asks),
        )
        .unwrap_or_else(|e| panic!("snapshot failed in {}: {e}", case.name));

        for (idx, step) in case.deltas.iter().enumerate() {
            book.apply_delta(parse_levels(&step.bids), parse_levels(&step.asks));

            if let Some(ref step_payload) = step.expected_payload {
                assert_eq!(
                    kraken_checksum_payload(&book),
                    *step_payload,
                    "payload mismatch in {} delta step {}",
                    case.name,
                    idx
                );
            }
            if let Some(step_checksum) = step.expected_checksum {
                assert_eq!(
                    verify_kraken_crc32(&book, step_checksum),
                    Ok(()),
                    "checksum mismatch in {} delta step {}",
                    case.name,
                    idx
                );
            }
        }

        let actual_payload = kraken_checksum_payload(&book);
        assert_eq!(
            actual_payload, case.expected_payload,
            "final payload mismatch for vector {}",
            case.name
        );

        let actual_crc = kraken_crc32(&book);
        assert_eq!(
            actual_crc, case.expected_checksum,
            "final CRC32 mismatch for vector {}",
            case.name
        );
        assert_eq!(verify_kraken_crc32(&book, case.expected_checksum), Ok(()));

        let corrupted = case.expected_checksum ^ 0x0000_0001;
        assert_eq!(
            verify_kraken_crc32(&book, corrupted),
            Err(ChecksumMismatch {
                expected: corrupted,
                actual: case.expected_checksum,
            }),
            "corrupted checksum must be rejected for vector {}",
            case.name
        );
    }
}
