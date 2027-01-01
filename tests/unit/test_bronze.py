"""Tests unitaires -- bronze.py (mock)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from trusted_claims.claims import bronze


def test_ingest_reads_landing_and_appends_with_checkpoint() -> None:
    spark = MagicMock()
    with patch.object(bronze, "F"), patch.object(bronze, "apply_uc_tags"):
        bronze.ingest(spark, "cat", "b", "/landing", "/ckpt")

    calls = {name.split(".")[-1]: (args, kwargs) for name, args, kwargs in spark.mock_calls}
    assert calls["load"][0] == ("/landing",)
    assert calls["option"][0] == ("checkpointLocation", "/ckpt/bronze_claims")
    assert calls["trigger"][1] == {"availableNow": True}
    assert calls["toTable"][0] == ("cat.b.claims_raw",)
    assert "awaitTermination" in calls
