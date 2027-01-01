"""
Tests unitaires -- gold.py
Couvre : build_* (transformations) et run_* (lecture, ecriture, tags)
et validate_gold_output.
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock, patch

from pyspark.sql.types import (
    DateType,
    DoubleType,
    StringType,
    StructField,
    StructType,
)
import pytest

from trusted_claims.claims import gold
from trusted_claims.claims.gold import (
    build_daily_summary,
    build_open_claims_snapshot,
    build_provisions,
)

# ---------------------------------------------------------------------------
# Schema Silver (entree des fonctions Gold)
# ---------------------------------------------------------------------------

SILVER_SCHEMA = StructType(
    [
        StructField("claim_id", StringType(), True),
        StructField("policy_id", StringType(), True),
        StructField("incident_date", DateType(), True),
        StructField("report_date", DateType(), True),
        StructField("claim_amount", DoubleType(), True),
        StructField("claim_status", StringType(), True),
        StructField("claim_type", StringType(), True),
        StructField("customer_id", StringType(), True),
    ]
)


def make_silver_row(
    *,
    claim_id="CLM001",
    policy_id="POL1234",
    incident_date=date(2024, 1, 15),
    report_date=date(2024, 1, 20),
    claim_amount=5000.0,
    claim_status="open",
    claim_type="auto",
    customer_id="CUST12345",
):
    return (
        claim_id,
        policy_id,
        incident_date,
        report_date,
        claim_amount,
        claim_status,
        claim_type,
        customer_id,
    )


# ---------------------------------------------------------------------------
# build_provisions
# ---------------------------------------------------------------------------


class TestBuildProvisions:
    def test_output_columns_present(self, spark):
        df = spark.createDataFrame([make_silver_row()], SILVER_SCHEMA)
        result = build_provisions(df)
        expected_cols = {
            "claim_type",
            "claim_status",
            "claim_count",
            "total_amount",
            "avg_amount",
            "first_incident",
            "last_incident",
            "gold_load_timestamp",
        }
        assert expected_cols.issubset(set(result.columns))

    def test_aggregation_count(self, spark):
        rows = [
            make_silver_row(claim_id="CLM001", claim_type="auto", claim_status="open"),
            make_silver_row(claim_id="CLM002", claim_type="auto", claim_status="open"),
            make_silver_row(claim_id="CLM003", claim_type="auto", claim_status="closed"),
        ]
        df = spark.createDataFrame(rows, SILVER_SCHEMA)
        result = build_provisions(df)
        # 2 groupes : (auto, open) et (auto, closed)
        assert result.count() == 2

    def test_total_amount_correct(self, spark):
        rows = [
            make_silver_row(
                claim_id="CLM001", claim_amount=1000.0, claim_type="auto", claim_status="open"
            ),
            make_silver_row(
                claim_id="CLM002", claim_amount=2000.0, claim_type="auto", claim_status="open"
            ),
        ]
        df = spark.createDataFrame(rows, SILVER_SCHEMA)
        result = build_provisions(df).filter("claim_type = 'auto' AND claim_status = 'open'")
        assert result.collect()[0]["total_amount"] == 3000.0

    def test_gold_load_timestamp_not_null(self, spark):
        df = spark.createDataFrame([make_silver_row()], SILVER_SCHEMA)
        result = build_provisions(df)
        assert result.filter("gold_load_timestamp IS NULL").count() == 0

    def test_empty_input_returns_empty(self, spark):
        df = spark.createDataFrame([], SILVER_SCHEMA)
        assert build_provisions(df).count() == 0


# ---------------------------------------------------------------------------
# build_daily_summary
# ---------------------------------------------------------------------------


class TestBuildDailySummary:
    def test_output_columns_present(self, spark):
        df = spark.createDataFrame([make_silver_row()], SILVER_SCHEMA)
        result = build_daily_summary(df)
        expected_cols = {
            "incident_date",
            "claim_type",
            "claim_count",
            "total_amount",
            "gold_load_timestamp",
        }
        assert expected_cols.issubset(set(result.columns))

    def test_groups_by_date_and_type(self, spark):
        rows = [
            make_silver_row(claim_id="CLM001", incident_date=date(2024, 1, 1), claim_type="auto"),
            make_silver_row(claim_id="CLM002", incident_date=date(2024, 1, 1), claim_type="auto"),
            make_silver_row(claim_id="CLM003", incident_date=date(2024, 1, 2), claim_type="auto"),
        ]
        df = spark.createDataFrame(rows, SILVER_SCHEMA)
        result = build_daily_summary(df)
        assert result.count() == 2

    def test_count_per_day_correct(self, spark):
        rows = [
            make_silver_row(claim_id=f"CLM{i:03d}", incident_date=date(2024, 1, 1))
            for i in range(3)
        ]
        df = spark.createDataFrame(rows, SILVER_SCHEMA)
        result = build_daily_summary(df).filter("incident_date = '2024-01-01'")
        assert result.collect()[0]["claim_count"] == 3


# ---------------------------------------------------------------------------
# build_open_claims_snapshot
# ---------------------------------------------------------------------------


class TestBuildOpenClaimsSnapshot:
    def test_only_open_claims_returned(self, spark):
        rows = [
            make_silver_row(claim_id="CLM001", claim_status="open"),
            make_silver_row(claim_id="CLM002", claim_status="closed"),
            make_silver_row(claim_id="CLM003", claim_status="pending"),
        ]
        df = spark.createDataFrame(rows, SILVER_SCHEMA)
        result = build_open_claims_snapshot(df)
        assert result.count() == 1
        assert result.collect()[0]["claim_id"] == "CLM001"

    def test_days_since_incident_column_present(self, spark):
        df = spark.createDataFrame([make_silver_row(claim_status="open")], SILVER_SCHEMA)
        result = build_open_claims_snapshot(df)
        assert "days_since_incident" in result.columns

    def test_days_since_incident_non_negative(self, spark):
        df = spark.createDataFrame(
            [make_silver_row(claim_status="open", incident_date=date(2024, 1, 1))],
            SILVER_SCHEMA,
        )
        result = build_open_claims_snapshot(df)
        assert result.collect()[0]["days_since_incident"] >= 0

    def test_snapshot_timestamp_not_null(self, spark):
        df = spark.createDataFrame([make_silver_row(claim_status="open")], SILVER_SCHEMA)
        result = build_open_claims_snapshot(df)
        assert result.filter("snapshot_timestamp IS NULL").count() == 0

    def test_no_open_claims_returns_empty(self, spark):
        rows = [
            make_silver_row(claim_id="CLM001", claim_status="closed"),
            make_silver_row(claim_id="CLM002", claim_status="pending"),
        ]
        df = spark.createDataFrame(rows, SILVER_SCHEMA)
        assert build_open_claims_snapshot(df).count() == 0

    def test_output_columns_present(self, spark):
        df = spark.createDataFrame([make_silver_row(claim_status="open")], SILVER_SCHEMA)
        result = build_open_claims_snapshot(df)
        expected_cols = {
            "claim_id",
            "policy_id",
            "claim_type",
            "claim_amount",
            "incident_date",
            "report_date",
            "days_since_incident",
            "snapshot_timestamp",
        }
        assert expected_cols.issubset(set(result.columns))


# ---------------------------------------------------------------------------
# run_provisions / run_daily_summary / run_open_snapshot
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("run_name", "build_name", "table"),
    [
        ("run_provisions", "build_provisions", "claims_provisions"),
        ("run_daily_summary", "build_daily_summary", "claims_daily_summary"),
        ("run_open_snapshot", "build_open_claims_snapshot", "open_claims_snapshot"),
    ],
)
class TestRunGoldTables:
    def test_reads_silver_overwrites_and_tags(self, run_name, build_name, table):
        spark = MagicMock()
        spark.table.return_value.count.return_value = 7
        with (
            patch.object(gold, build_name) as build,
            patch.object(gold, "apply_uc_tags") as tags,
        ):
            n_rows = getattr(gold, run_name)(spark, "cat", "s", "g")

        table_fqn = f"cat.g.{table}"
        assert n_rows == 7
        assert [c.args[0] for c in spark.table.call_args_list] == [
            "cat.s.claims_cleaned",
            table_fqn,
        ]
        build.assert_called_once_with(spark.table.return_value)
        writer = build.return_value.write
        writer.format.assert_called_once_with("delta")
        writer.format.return_value.mode.assert_called_once_with("overwrite")
        save = writer.format.return_value.mode.return_value.option.return_value.saveAsTable
        save.assert_called_once_with(table_fqn)
        assert tags.call_args.args[:2] == (spark, table_fqn)
        assert tags.call_args.args[2]["layer"] == "gold"


# ---------------------------------------------------------------------------
# validate_gold_output
# ---------------------------------------------------------------------------


class TestValidateGoldOutput:
    def test_checks_the_three_gold_tables(self):
        with patch.object(gold, "validate_gold_quality") as validate:
            gold.validate_gold_output("cat", "g", "run1")

        checked = {c.kwargs["table"]: c.kwargs["checks"] for c in validate.call_args_list}
        assert list(checked) == [
            "cat.g.claims_provisions",
            "cat.g.claims_daily_summary",
            "cat.g.open_claims_snapshot",
        ]
        assert all(c.kwargs["pipeline_run_id"] == "run1" for c in validate.call_args_list)
        assert all("min_rows" not in chk for chk in checked["cat.g.open_claims_snapshot"])

    def test_failure_is_raised(self):
        with (
            patch.object(gold, "validate_gold_quality", side_effect=ValueError("ko")),
            pytest.raises(ValueError, match="ko"),
        ):
            gold.validate_gold_output("cat", "g", "run1")

    @pytest.mark.parametrize(
        ("table", "build"),
        [
            ("claims_provisions", build_provisions),
            ("claims_daily_summary", build_daily_summary),
            ("open_claims_snapshot", build_open_claims_snapshot),
        ],
    )
    def test_checked_columns_exist(self, spark, table, build):
        df = build(spark.createDataFrame([make_silver_row()], SILVER_SCHEMA))
        checked = {chk["column"] for chk in gold.GOLD_CHECKS[table] if "column" in chk}
        assert checked <= set(df.columns)
