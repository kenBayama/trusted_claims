"""Les noms de schemas UC sont configurables (mode development : schemas prefixes)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from trusted_claims.checks import check_source, validate_infra
from trusted_claims.claims import bronze, gold, silver

CATALOG = "cat"


def _written_tables(df: MagicMock) -> list[str]:
    save = df.write.format.return_value.mode.return_value.option.return_value.saveAsTable
    return [c.args[0] for c in save.call_args_list]


class TestWriteSchemas:
    def test_write_bronze_custom_schema(self) -> None:
        df = MagicMock()
        with patch.object(bronze, "apply_uc_tags"):
            bronze.write_bronze(MagicMock(), df, CATALOG, bronze_schema="dev_x_claims_bronze")
        assert _written_tables(df) == ["cat.dev_x_claims_bronze.claims_raw"]

    def test_write_bronze_default_schema(self) -> None:
        df = MagicMock()
        with patch.object(bronze, "apply_uc_tags"):
            bronze.write_bronze(MagicMock(), df, CATALOG)
        assert _written_tables(df) == ["cat.claims_bronze.claims_raw"]

    def test_write_silver_custom_schema(self) -> None:
        clean, quarantine = MagicMock(), MagicMock()
        with patch.object(silver, "apply_uc_tags"):
            silver.write_silver(MagicMock(), clean, quarantine, CATALOG, silver_schema="s")
        assert _written_tables(clean) == ["cat.s.claims_cleaned"]
        assert _written_tables(quarantine) == ["cat.s.claims_quarantine"]

    def test_write_gold_custom_schema(self) -> None:
        dfs = [MagicMock(), MagicMock(), MagicMock()]
        with patch.object(gold, "apply_uc_tags"):
            gold.write_gold(MagicMock(), *dfs, catalog=CATALOG, gold_schema="g")
        assert [_written_tables(d)[0] for d in dfs] == [
            "cat.g.claims_provisions",
            "cat.g.claims_daily_summary",
            "cat.g.open_claims_snapshot",
        ]


class TestReadSchemas:
    def test_silver_run_reads_custom_bronze_schema(self) -> None:
        spark = MagicMock()
        with (
            patch.object(silver, "clean_claims"),
            patch.object(silver, "build_quarantine"),
            patch.object(silver, "write_silver") as write,
        ):
            silver.run(spark, CATALOG, bronze_schema="b", silver_schema="s")
        spark.table.assert_called_once_with("cat.b.claims_raw")
        assert write.call_args.args[-1] == "s"

    def test_gold_run_reads_custom_silver_schema(self) -> None:
        spark = MagicMock()
        with (
            patch.object(gold, "build_provisions"),
            patch.object(gold, "build_daily_summary"),
            patch.object(gold, "build_open_claims_snapshot"),
            patch.object(gold, "write_gold") as write,
        ):
            gold.run(spark, CATALOG, silver_schema="s", gold_schema="g")
        spark.table.assert_called_once_with("cat.s.claims_cleaned")
        assert write.call_args.kwargs["gold_schema"] == "g"


class TestChecksSchemas:
    @patch("trusted_claims.checks.SparkSession")
    def test_check_source_custom_schema(self, mock_cls: MagicMock) -> None:
        spark = mock_cls.getActiveSession.return_value
        spark.table.return_value.count.return_value = 5
        check_source("claims", CATALOG, "/v", "run1", bronze_schema="dev_claims_bronze")
        spark.table.assert_called_once_with("cat.dev_claims_bronze.claims_raw")

    @patch("trusted_claims.checks.SparkSession")
    def test_validate_infra_custom_schemas(self, mock_cls: MagicMock) -> None:
        spark = mock_cls.getActiveSession.return_value
        validate_infra("claims", CATALOG, "dev", "run1", schemas=["b", "s", "g"])
        used = [c.args[0] for c in spark.sql.call_args_list]
        assert used == ["USE cat.b", "USE cat.s", "USE cat.g"]
