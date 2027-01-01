"""
Tests unitaires -- checks.py
Couvre : validate_counts (logique pure, sans SparkSession).
Les fonctions dependant de SparkSession sont testees via mock.
"""

from __future__ import annotations

from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

from trusted_claims.checks import (
    check_source,
    notify_sla,
    report_pipeline_status,
    validate_counts,
    validate_gold_quality,
)

# ---------------------------------------------------------------------------
# check_source -- logique de presence de fichiers
# ---------------------------------------------------------------------------


class TestCheckSource:
    def test_missing_volume_raises(self, tmp_path: Path) -> None:
        with pytest.raises(RuntimeError, match="inaccessible"):
            check_source("claims", str(tmp_path / "absent"), "run")

    def test_empty_file_raises(self, tmp_path: Path) -> None:
        (tmp_path / "batch_0000.json").write_text("")
        with pytest.raises(RuntimeError, match="vide"):
            check_source("claims", str(tmp_path), "run")

    def test_file_present_passes(self, tmp_path: Path) -> None:
        (tmp_path / "batch_0000.json").write_text("{}")
        check_source("claims", str(tmp_path), "run")


# ---------------------------------------------------------------------------
# validate_counts -- logique d'equation
# ---------------------------------------------------------------------------


class TestValidateCounts:
    def _make_spark_mock(self, bronze: int, silver: int, quarantine: int) -> MagicMock:
        """Cree un mock SparkSession retournant les counts specifies."""
        mock_spark = MagicMock()
        mock_df = MagicMock()
        mock_df.count.side_effect = [bronze, silver, quarantine]
        mock_spark.table.return_value = mock_df
        return mock_spark

    @patch("trusted_claims.checks.SparkSession")
    def test_equation_respected_passes(self, mock_session_cls):
        mock_session_cls.getActiveSession.return_value = self._make_spark_mock(
            bronze=1000, silver=950, quarantine=50
        )
        # Ne doit pas lever d'exception
        validate_counts(
            domain="claims",
            catalog="trusted_claims",
            bronze_table="trusted_claims.claims_bronze.claims_raw",
            silver_table="trusted_claims.claims_silver.claims_cleaned",
            quarantine_table="trusted_claims.claims_silver.claims_quarantine",
            pipeline_run_id="run_test_001",
        )

    @patch("trusted_claims.checks.SparkSession")
    def test_equation_broken_raises(self, mock_session_cls):
        # bronze=1000, silver=900, quarantine=50 -> delta=50 > 0
        mock_session_cls.getActiveSession.return_value = self._make_spark_mock(
            bronze=1000, silver=900, quarantine=50
        )
        with pytest.raises(ValueError, match="Equation de parite"):
            validate_counts(
                domain="claims",
                catalog="trusted_claims",
                bronze_table="trusted_claims.claims_bronze.claims_raw",
                silver_table="trusted_claims.claims_silver.claims_cleaned",
                quarantine_table="trusted_claims.claims_silver.claims_quarantine",
                pipeline_run_id="run_test_002",
            )

    @patch("trusted_claims.checks.SparkSession")
    def test_tolerance_respected_passes(self, mock_session_cls):
        # bronze=1000, silver=898, quarantine=100 -> delta=2, tolerance=1% -> allowed=10
        mock_session_cls.getActiveSession.return_value = self._make_spark_mock(
            bronze=1000, silver=898, quarantine=100
        )
        validate_counts(
            domain="claims",
            catalog="trusted_claims",
            bronze_table="trusted_claims.claims_bronze.claims_raw",
            silver_table="trusted_claims.claims_silver.claims_cleaned",
            quarantine_table="trusted_claims.claims_silver.claims_quarantine",
            pipeline_run_id="run_test_003",
            tolerance=0.01,
        )

    @patch("trusted_claims.checks.SparkSession")
    def test_tolerance_exceeded_raises(self, mock_session_cls):
        # bronze=1000, silver=800, quarantine=100 -> delta=100, tolerance=1% -> allowed=10
        mock_session_cls.getActiveSession.return_value = self._make_spark_mock(
            bronze=1000, silver=800, quarantine=100
        )
        with pytest.raises(ValueError):
            validate_counts(
                domain="claims",
                catalog="trusted_claims",
                bronze_table="b",
                silver_table="s",
                quarantine_table="q",
                pipeline_run_id="run_test_004",
                tolerance=0.01,
            )

    @patch("trusted_claims.checks.SparkSession")
    def test_all_rows_quarantined_passes(self, mock_session_cls):
        # cas extreme : tout est rejete
        mock_session_cls.getActiveSession.return_value = self._make_spark_mock(
            bronze=100, silver=0, quarantine=100
        )
        validate_counts(
            domain="claims",
            catalog="trusted_claims",
            bronze_table="b",
            silver_table="s",
            quarantine_table="q",
            pipeline_run_id="run_test_005",
        )


# ---------------------------------------------------------------------------
# validate_gold_quality -- logique de checks
# ---------------------------------------------------------------------------


class TestValidateGoldQuality:
    def _make_gold_mock(self, row_count: int, col_values: dict) -> MagicMock:
        """
        Cree un mock pour une table Gold.
        col_values : {colonne: (min_val, max_val, has_null)}
        """
        mock_spark = MagicMock()
        mock_df = MagicMock()
        mock_df.count.return_value = row_count

        def select_side_effect(col):
            col_mock = MagicMock()
            if col in col_values:
                min_v, max_v, has_null = col_values[col]
                col_mock.filter.return_value.count.return_value = 1 if has_null else 0
                col_mock.agg.return_value.collect.return_value = [
                    MagicMock(**{"__getitem__": lambda s, _: min_v})
                ]

                # min/max side_effect
                def agg_side(agg_dict):
                    agg_fn = list(agg_dict.values())[0]
                    result_mock = MagicMock()
                    val = min_v if agg_fn == "min" else max_v
                    result_mock.collect.return_value = [
                        MagicMock(**{"__getitem__": lambda s, _: val})
                    ]
                    return result_mock

                col_mock.agg.side_effect = agg_side
            return col_mock

        mock_df.select.side_effect = select_side_effect
        mock_spark.table.return_value = mock_df
        return mock_spark

    @patch("trusted_claims.checks.SparkSession")
    def test_min_rows_check_passes(self, mock_session_cls):
        mock_session_cls.getActiveSession.return_value = self._make_gold_mock(10, {})
        validate_gold_quality(
            domain="claims",
            catalog="trusted_claims",
            table="trusted_claims.claims_gold.claims_provisions",
            checks=[{"min_rows": 5}],
            pipeline_run_id="run_test_010",
        )

    @patch("trusted_claims.checks.SparkSession")
    def test_min_rows_check_fails(self, mock_session_cls):
        mock_session_cls.getActiveSession.return_value = self._make_gold_mock(3, {})
        with pytest.raises(ValueError, match="min_rows"):
            validate_gold_quality(
                domain="claims",
                catalog="trusted_claims",
                table="trusted_claims.claims_gold.claims_provisions",
                checks=[{"min_rows": 10}],
                pipeline_run_id="run_test_011",
            )


# ---------------------------------------------------------------------------
# notify_sla -- logging uniquement (Phase 2)
# ---------------------------------------------------------------------------


class TestNotifySla:
    def test_success_does_not_raise(self):
        notify_sla(
            domain="claims",
            status="SUCCESS",
            details={"catalog": "trusted_claims"},
            pipeline_run_id="run_test_020",
        )

    def test_failed_does_not_raise(self):
        notify_sla(
            domain="claims",
            status="FAILED",
            details={"error": "gate task failed"},
            pipeline_run_id="run_test_021",
        )


class TestReportPipelineStatus:
    def test_all_success_does_not_raise(self) -> None:
        report_pipeline_status("claims", {"a": "success", "b": "success"}, {}, "run")

    @pytest.mark.parametrize("state", ["failed", "upstream_failed", "timedout", ""])
    def test_non_success_state_raises(self, state: str) -> None:
        with pytest.raises(RuntimeError, match="bronze_ingest"):
            report_pipeline_status("claims", {"bronze_ingest": state}, {}, "run")

    def test_no_state_raises(self) -> None:
        with pytest.raises(RuntimeError, match="aucun etat"):
            report_pipeline_status("claims", {}, {}, "run")
