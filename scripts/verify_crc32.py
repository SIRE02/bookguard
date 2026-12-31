#!/usr/bin/env python3
"""Independent offline Python reference verifier for Kraken WS v2 CRC32 vectors.

Uses strictly the Python standard library (decimal.Decimal + zlib.crc32) so
BookGuard's Rust implementation is cross-checked against an independent
implementation on the exact same fixture suite.
"""

from __future__ import annotations

import json
import re
import sys
import zlib
from decimal import Decimal
from pathlib import Path
from typing import Dict, Iterable, List, Optional, Tuple

KRAKEN_CHECKSUM_DEPTH = 10
MAX_SCALE = 18
U128_MAX = (1 << 128) - 1
CANONICAL_NON_NEG_DECIMAL_RE = re.compile(r"^(?:0|[1-9][0-9]*)(?:\.[0-9]+)?$")


def kraken_digits(value: Decimal) -> str:
    """Format Decimal with no exponent, preserving trailing zeros, stripping '.' and leading '0's."""
    return format(value, "f").replace(".", "").lstrip("0")


def parse_decimal(raw: str) -> Decimal:
    if not isinstance(raw, str) or not raw:
        raise ValueError(f"decimal must be a non-empty string, got {raw!r}")
    if not CANONICAL_NON_NEG_DECIMAL_RE.match(raw):
        raise ValueError(f"invalid non-negative canonical decimal string: {raw!r}")
    if "." in raw:
        int_part, frac_part = raw.split(".", 1)
        scale = len(frac_part)
        if scale > MAX_SCALE:
            raise ValueError(
                f"decimal scale {scale} exceeds maximum supported scale {MAX_SCALE}: {raw!r}"
            )
        mantissa = int(int_part + frac_part)
    else:
        mantissa = int(raw)
    if mantissa > U128_MAX:
        raise ValueError(f"decimal value overflows 128-bit mantissa: {raw!r}")
    return Decimal(raw)


def parse_level(item: Dict[str, str]) -> Tuple[Decimal, Decimal]:
    price = parse_decimal(item["price"])
    qty = parse_decimal(item["qty"])
    if price <= 0:
        raise ValueError(f"price must be strictly positive, got {item['price']!r}")
    return price, qty


class ReferenceBook:
    """Minimal independent L2 book keyed by normalized numerical Decimal price."""

    def __init__(self, max_depth: Optional[int]) -> None:
        if max_depth is not None and max_depth < 1:
            raise ValueError(f"max_depth must be >= 1, got {max_depth}")
        self.max_depth = max_depth
        # Map canonical numerical price -> (exact_price_decimal, exact_qty_decimal)
        self.bids: Dict[Decimal, Tuple[Decimal, Decimal]] = {}
        self.asks: Dict[Decimal, Tuple[Decimal, Decimal]] = {}

    @staticmethod
    def _key(price: Decimal) -> Decimal:
        # In Python Decimal, Decimal("95000.10") == Decimal("95000.1") and hashes identically.
        return price

    def _truncate(self) -> None:
        if self.max_depth is None:
            return
        if len(self.bids) > self.max_depth:
            keep = sorted(self.bids.keys(), reverse=True)[: self.max_depth]
            self.bids = {k: self.bids[k] for k in keep}
        if len(self.asks) > self.max_depth:
            keep = sorted(self.asks.keys())[: self.max_depth]
            self.asks = {k: self.asks[k] for k in keep}

    def apply_snapshot(
        self,
        bids: Iterable[Dict[str, str]],
        asks: Iterable[Dict[str, str]],
    ) -> None:
        next_bids: Dict[Decimal, Tuple[Decimal, Decimal]] = {}
        for item in bids:
            price, qty = parse_level(item)
            if qty == 0:
                raise ValueError(f"zero qty in snapshot bid at {price}")
            key = self._key(price)
            if key in next_bids:
                raise ValueError(f"duplicate snapshot bid at {price}")
            next_bids[key] = (price, qty)

        next_asks: Dict[Decimal, Tuple[Decimal, Decimal]] = {}
        for item in asks:
            price, qty = parse_level(item)
            if qty == 0:
                raise ValueError(f"zero qty in snapshot ask at {price}")
            key = self._key(price)
            if key in next_asks:
                raise ValueError(f"duplicate snapshot ask at {price}")
            next_asks[key] = (price, qty)

        self.bids = next_bids
        self.asks = next_asks
        self._truncate()

    def apply_delta(
        self,
        bids: Iterable[Dict[str, str]],
        asks: Iterable[Dict[str, str]],
    ) -> None:
        for item in bids:
            price, qty = parse_level(item)
            key = self._key(price)
            if qty == 0:
                self.bids.pop(key, None)
            else:
                self.bids[key] = (price, qty)

        for item in asks:
            price, qty = parse_level(item)
            key = self._key(price)
            if qty == 0:
                self.asks.pop(key, None)
            else:
                self.asks[key] = (price, qty)

        self._truncate()

    def checksum_payload(self) -> str:
        parts: List[str] = []
        # Top 10 asks sorted low to high
        for key in sorted(self.asks.keys())[:KRAKEN_CHECKSUM_DEPTH]:
            price, qty = self.asks[key]
            parts.append(kraken_digits(price))
            parts.append(kraken_digits(qty))
        # Top 10 bids sorted high to low
        for key in sorted(self.bids.keys(), reverse=True)[:KRAKEN_CHECKSUM_DEPTH]:
            price, qty = self.bids[key]
            parts.append(kraken_digits(price))
            parts.append(kraken_digits(qty))
        return "".join(parts)

    def crc32(self) -> int:
        return zlib.crc32(self.checksum_payload().encode("utf-8")) & 0xFFFFFFFF


def verify_fixture_file(path: Path) -> int:
    data = json.loads(path.read_text(encoding="utf-8"))
    vectors = data.get("vectors", [])
    if not vectors:
        raise ValueError(f"no vectors found in {path}")

    checked_steps = 0
    for case in vectors:
        name = case["name"]
        book = ReferenceBook(case.get("max_depth"))
        book.apply_snapshot(case["snapshot"]["bids"], case["snapshot"]["asks"])

        for idx, delta in enumerate(case.get("deltas", [])):
            book.apply_delta(delta["bids"], delta["asks"])
            step_payload = delta.get("expected_payload")
            if step_payload is not None:
                actual_payload = book.checksum_payload()
                if actual_payload != step_payload:
                    raise AssertionError(
                        f"{name} delta[{idx}] payload mismatch:\n"
                        f"  expected: {step_payload}\n"
                        f"  actual:   {actual_payload}"
                    )
            step_crc = delta.get("expected_checksum")
            if step_crc is not None:
                actual_crc = book.crc32()
                if actual_crc != step_crc:
                    raise AssertionError(
                        f"{name} delta[{idx}] CRC32 mismatch: expected {step_crc}, actual {actual_crc}"
                    )
            checked_steps += 1

        actual_payload = book.checksum_payload()
        expected_payload = case["expected_payload"]
        if actual_payload != expected_payload:
            raise AssertionError(
                f"{name} final payload mismatch:\n"
                f"  expected: {expected_payload}\n"
                f"  actual:   {actual_payload}"
            )

        actual_crc = book.crc32()
        expected_crc = case["expected_checksum"]
        if actual_crc != expected_crc:
            raise AssertionError(
                f"{name} final CRC32 mismatch: expected {expected_crc}, actual {actual_crc}"
            )
        checked_steps += 1

    # Self-check: verify trailing-zero sensitivity (0.10000000 vs 0.1 must differ).
    book_full = ReferenceBook(None)
    book_full.apply_snapshot(
        [{"price": "45281.0", "qty": "0.10000000"}],
        [{"price": "45285.2", "qty": "0.00100000"}],
    )
    book_stripped = ReferenceBook(None)
    book_stripped.apply_snapshot(
        [{"price": "45281.0", "qty": "0.1"}],
        [{"price": "45285.2", "qty": "0.00100000"}],
    )
    if book_full.crc32() == book_stripped.crc32():
        raise AssertionError("trailing-zero sensitivity self-check failed")

    # Self-check: verify strict canonical decimal admissibility matches Rust Decimal::parse.
    for bad in [
        "",
        "NaN",
        "Inf",
        "-0",
        "-1.0",
        "+1.0",
        "1e5",
        "00",
        "01.5",
        ".5",
        "5.",
        "0." + ("0" * (MAX_SCALE + 1)),
        str(U128_MAX + 1),
    ]:
        try:
            parse_decimal(bad)
        except ValueError:
            pass
        else:
            raise AssertionError(f"parse_decimal should have rejected {bad!r}")

    print(
        f"OK: verified {len(vectors)} Kraken CRC32 vectors ({checked_steps} checkpoints) "
        f"from {path.as_posix()} using Python stdlib zlib.crc32"
    )
    return len(vectors)


def main(argv: List[str]) -> int:
    repo_root = Path(__file__).resolve().parent.parent
    fixture_path = (
        Path(argv[1]) if len(argv) > 1 else repo_root / "fixtures" / "crc32_vectors.json"
    )
    verify_fixture_file(fixture_path)
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
