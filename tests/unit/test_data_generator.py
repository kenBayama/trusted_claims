"""Tests unitaires -- data_generator.py (Python pur)."""

from __future__ import annotations

from pathlib import Path

from trusted_claims.claims.data_generator import (
    INCREMENT_ROWS,
    INITIAL_ROWS,
    generate_batch,
    write_next_batch,
)


def test_batch_sizes() -> None:
    assert len(generate_batch(0)) == INITIAL_ROWS
    assert len(generate_batch(1)) == INCREMENT_ROWS


def test_batch_is_reproducible() -> None:
    assert generate_batch(3) == generate_batch(3)


def test_increment_mixes_new_and_updated_claims() -> None:
    initial = {c["claim_id"] for c in generate_batch(0)}
    increment = {c["claim_id"] for c in generate_batch(1)}
    assert increment - initial
    assert increment & initial


def test_each_run_writes_a_new_file(tmp_path: Path) -> None:
    write_next_batch(str(tmp_path))
    write_next_batch(str(tmp_path))
    assert sorted(p.name for p in tmp_path.iterdir()) == ["batch_0000.json", "batch_0001.json"]
