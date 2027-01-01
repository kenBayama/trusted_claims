"""
Tests unitaires -- silver.py
Couvre : _standardize_fields, clean_claims (filtrage, deduplication),
         build_quarantine, partition silver / quarantaine.
Pas de SparkSession reelle : utilise chispa pour les assertions DataFrame.
"""

from __future__ import annotations

from datetime import datetime
from unittest.mock import MagicMock, patch

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from trusted_claims.claims import silver
from trusted_claims.claims.data_generator import generate_batch
from trusted_claims.claims.silver import (
    AMOUNT_MAX,
    _standardize_fields,
    build_quarantine,
    clean_claims,
    split_batch,
)

# ---------------------------------------------------------------------------
# Schema de base pour les tests
# ---------------------------------------------------------------------------

RAW_SCHEMA = StructType(
    [
        StructField("claim_id", StringType(), True),
        StructField("policy_id", StringType(), True),
        StructField("incident_date", StringType(), True),
        StructField("report_date", StringType(), True),
        StructField("claim_amount", DoubleType(), True),
        StructField("claim_status", StringType(), True),
        StructField("claim_type", StringType(), True),
        StructField("customer_id", StringType(), True),
        StructField("ingestion_timestamp", TimestampType(), True),
        StructField("source_file", StringType(), True),
    ]
)


def make_row(
    *,
    claim_id="CLM001",
    policy_id="POL1234",
    incident_date="2024-01-15",
    report_date="2024-01-20",
    claim_amount=5000.0,
    claim_status="open",
    claim_type="auto",
    customer_id="CUST12345",
    ingestion_timestamp=datetime(2024, 6, 1, 12, 0, 0),
    source_file="synthetic_v1",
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
        ingestion_timestamp,
        source_file,
    )


# ---------------------------------------------------------------------------
# Regles de validite
# ---------------------------------------------------------------------------


class TestValidity:
    def test_valid_row_passes(self, spark):
        df = spark.createDataFrame([make_row()], RAW_SCHEMA)
        assert clean_claims(df).count() == 1

    def test_null_claim_id_rejected(self, spark):
        df = spark.createDataFrame([make_row(claim_id=None)], RAW_SCHEMA)
        assert clean_claims(df).count() == 0

    def test_null_amount_rejected(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=None)], RAW_SCHEMA)
        assert clean_claims(df).count() == 0

    def test_negative_amount_rejected(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=-100.0)], RAW_SCHEMA)
        assert clean_claims(df).count() == 0

    def test_zero_amount_rejected(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=0.0)], RAW_SCHEMA)
        assert clean_claims(df).count() == 0

    def test_amount_above_max_rejected(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=AMOUNT_MAX)], RAW_SCHEMA)
        assert clean_claims(df).count() == 0

    def test_null_incident_date_rejected(self, spark):
        df = spark.createDataFrame([make_row(incident_date=None)], RAW_SCHEMA)
        assert clean_claims(df).count() == 0

    def test_amount_just_below_max_passes(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=AMOUNT_MAX - 0.01)], RAW_SCHEMA)
        assert clean_claims(df).count() == 1


# ---------------------------------------------------------------------------
# _standardize_fields
# ---------------------------------------------------------------------------


class TestStandardizeFields:
    def test_status_lowercased_and_trimmed(self, spark):
        df = spark.createDataFrame([make_row(claim_status="  OPEN  ")], RAW_SCHEMA)
        result = _standardize_fields(df).collect()[0]
        assert result["claim_status"] == "open"

    def test_type_lowercased(self, spark):
        df = spark.createDataFrame([make_row(claim_type="AUTO")], RAW_SCHEMA)
        result = _standardize_fields(df).collect()[0]
        assert result["claim_type"] == "auto"

    def test_incident_date_cast_to_date(self, spark):
        df = spark.createDataFrame([make_row(incident_date="2024-03-15")], RAW_SCHEMA)
        result = _standardize_fields(df)
        # incident_date doit etre de type DateType apres cast
        date_field = [f for f in result.schema.fields if f.name == "incident_date"][0]
        assert "DateType" in str(type(date_field.dataType))

    def test_null_status_stays_null(self, spark):
        df = spark.createDataFrame([make_row(claim_status=None)], RAW_SCHEMA)
        result = _standardize_fields(df).collect()[0]
        assert result["claim_status"] is None


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------


class TestDeduplicate:
    def test_single_row_unchanged(self, spark):
        df = spark.createDataFrame([make_row()], RAW_SCHEMA)
        assert clean_claims(df).count() == 1

    def test_keeps_most_recent_on_duplicate(self, spark):
        rows = [
            make_row(
                claim_id="CLM001",
                claim_amount=1000.0,
                ingestion_timestamp=datetime(2024, 1, 1, 10, 0, 0),
            ),
            make_row(
                claim_id="CLM001",
                claim_amount=2000.0,
                ingestion_timestamp=datetime(2024, 1, 1, 12, 0, 0),
            ),
        ]
        df = spark.createDataFrame(rows, RAW_SCHEMA)
        result = clean_claims(df)
        assert result.count() == 1
        assert result.collect()[0]["claim_amount"] == 2000.0

    def test_different_ids_both_kept(self, spark):
        rows = [make_row(claim_id="CLM001"), make_row(claim_id="CLM002")]
        df = spark.createDataFrame(rows, RAW_SCHEMA)
        assert clean_claims(df).count() == 2


# ---------------------------------------------------------------------------
# build_quarantine
# ---------------------------------------------------------------------------


class TestBuildQuarantine:
    def test_valid_row_not_quarantined(self, spark):
        df = spark.createDataFrame([make_row()], RAW_SCHEMA)
        assert build_quarantine(df).count() == 0

    def test_null_amount_quarantined_with_reason(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=None)], RAW_SCHEMA)
        result = build_quarantine(df)
        assert result.count() == 1
        assert result.collect()[0]["rejection_reason"] == "invalid_amount"

    def test_negative_amount_quarantined(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=-500.0)], RAW_SCHEMA)
        result = build_quarantine(df)
        assert result.collect()[0]["rejection_reason"] == "invalid_amount"

    def test_null_claim_id_quarantined(self, spark):
        df = spark.createDataFrame([make_row(claim_id=None)], RAW_SCHEMA)
        result = build_quarantine(df)
        assert result.collect()[0]["rejection_reason"] == "missing_claim_id"

    def test_only_superseded_duplicate_quarantined(self, spark):
        rows = [
            make_row(claim_amount=1000.0, ingestion_timestamp=datetime(2024, 1, 1, 10, 0, 0)),
            make_row(claim_amount=2000.0, ingestion_timestamp=datetime(2024, 1, 1, 11, 0, 0)),
        ]
        df = spark.createDataFrame(rows, RAW_SCHEMA)
        result = build_quarantine(df).collect()
        assert [(r["claim_amount"], r["rejection_reason"]) for r in result] == [
            (1000.0, "duplicate_claim_id")
        ]

    def test_rejection_reason_column_present(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=None)], RAW_SCHEMA)
        assert "rejection_reason" in build_quarantine(df).columns


# ---------------------------------------------------------------------------
# clean_claims -- integration des fonctions
# ---------------------------------------------------------------------------


class TestCleanClaims:
    def test_valid_rows_pass_through(self, spark):
        rows = [make_row(claim_id=f"CLM{i:03d}") for i in range(5)]
        df = spark.createDataFrame(rows, RAW_SCHEMA)
        assert clean_claims(df).count() == 5

    def test_invalid_rows_excluded(self, spark):
        rows = [
            make_row(claim_id="CLM001"),  # valide
            make_row(claim_id="CLM002", claim_amount=None),  # invalide
            make_row(claim_id="CLM003", claim_amount=-1.0),  # invalide
        ]
        df = spark.createDataFrame(rows, RAW_SCHEMA)
        assert clean_claims(df).count() == 1

    def test_status_standardized_in_output(self, spark):
        df = spark.createDataFrame([make_row(claim_status="OPEN")], RAW_SCHEMA)
        result = clean_claims(df).collect()[0]
        assert result["claim_status"] == "open"

    def test_parity_equation(self, spark):
        """input = clean + quarantine (sur un jeu mixte)."""
        rows = [
            make_row(claim_id="CLM001"),
            make_row(claim_id="CLM002", claim_amount=None),
            make_row(claim_id="CLM003", claim_amount=-1.0),
        ]
        df = spark.createDataFrame(rows, RAW_SCHEMA)
        n_input = df.count()
        n_clean = clean_claims(df).count()
        n_quarantine = build_quarantine(df).count()
        assert n_input == n_clean + n_quarantine


# ---------------------------------------------------------------------------
# Partition silver / quarantaine
# ---------------------------------------------------------------------------


def split_amounts(spark, rows):
    """Retourne (montants Silver, montants quarantaine), tries."""
    df = spark.createDataFrame(rows, RAW_SCHEMA)
    return (
        sorted(r["claim_amount"] for r in clean_claims(df).collect()),
        sorted(r["claim_amount"] for r in build_quarantine(df).collect()),
    )


class TestPartition:
    def test_tie_on_timestamp_is_independent_of_input_order(self, spark):
        rows = [
            make_row(claim_amount=1000.0, report_date="2024-01-20"),
            make_row(claim_amount=2000.0, report_date="2024-01-25"),
        ]
        expected = ([2000.0], [1000.0])
        assert split_amounts(spark, rows) == expected
        assert split_amounts(spark, rows[::-1]) == expected

    def test_tie_on_timestamp_and_report_date(self, spark):
        rows = [make_row(claim_amount=1000.0), make_row(claim_amount=2000.0)]
        assert split_amounts(spark, rows) == split_amounts(spark, rows[::-1])

    def test_newer_invalid_row_does_not_evict_valid_one(self, spark):
        rows = [
            make_row(claim_amount=1000.0, ingestion_timestamp=datetime(2024, 1, 1)),
            make_row(claim_amount=-1.0, ingestion_timestamp=datetime(2024, 2, 1)),
        ]
        assert split_amounts(spark, rows) == ([1000.0], [-1.0])

    def test_identical_rows_split_one_and_one(self, spark):
        assert split_amounts(spark, [make_row(), make_row()]) == ([5000.0], [5000.0])

    def test_identical_invalid_rows_all_kept(self, spark):
        rows = [make_row(claim_amount=-1.0), make_row(claim_amount=-1.0)]
        assert split_amounts(spark, rows) == ([], [-1.0, -1.0])

    def test_silver_plus_quarantine_equals_bronze_on_synthetic_data(self, spark):
        bronze = spark.createDataFrame([make_row(**c) for c in generate_batch(0)], RAW_SCHEMA)
        silver = clean_claims(bronze)
        quarantine = build_quarantine(bronze)

        n_silver, n_quarantine = silver.count(), quarantine.count()
        assert n_silver + n_quarantine == bronze.count()
        # policy_id n'est pas modifie par Silver : chaque ligne Bronze se
        # retrouve exactement une fois dans l'une des deux sorties.
        union = silver.select("policy_id").unionAll(quarantine.select("policy_id"))
        assert union.exceptAll(bronze.select("policy_id")).count() == 0
        assert silver.count() == silver.select("claim_id").distinct().count()
        print(f"silver={n_silver} quarantine={n_quarantine}")

    def test_latest_file_wins_on_same_timestamp(self, spark):
        rows = [
            make_row(claim_amount=1000.0, source_file="batch_0000.json"),
            make_row(claim_amount=2000.0, source_file="batch_0001.json"),
        ]
        assert split_amounts(spark, rows) == ([2000.0], [1000.0])


# ---------------------------------------------------------------------------
# Metadonnees de rejet
# ---------------------------------------------------------------------------


class TestQuarantineMetadata:
    def test_rejection_metadata_added(self, spark):
        df = spark.createDataFrame([make_row(claim_amount=None)], RAW_SCHEMA)
        row = build_quarantine(df, "run-42").collect()[0]
        assert row["pipeline_run_id"] == "run-42"
        assert row["rejected_at"] is not None

    def test_silver_has_no_rejection_columns(self, spark):
        df = spark.createDataFrame([make_row()], RAW_SCHEMA)
        rejection_columns = {"rejection_reason", "rejected_at", "pipeline_run_id"}
        assert not rejection_columns & set(clean_claims(df).columns)


# ---------------------------------------------------------------------------
# Traitement incremental : split_batch
# ---------------------------------------------------------------------------

OLD = datetime(2024, 1, 1)
NEW = datetime(2024, 2, 1)


def bronze_df(spark, *rows):
    return spark.createDataFrame(list(rows), RAW_SCHEMA)


def silver_after(spark, *rows, batch_id=0):
    """Table Silver telle qu'ecrite par un premier lot."""
    return clean_claims(bronze_df(spark, *rows)).selectExpr(
        "*", f"CAST({batch_id} AS BIGINT) AS silver_batch_id"
    )


def amounts(df):
    return sorted(r["claim_amount"] for r in df.collect())


class TestSplitBatch:
    def test_new_claim_is_upserted_with_batch_id(self, spark):
        existing = silver_after(spark, make_row(claim_id="CLM001"))
        batch = bronze_df(spark, make_row(claim_id="CLM002"))
        upserts, rejected = split_batch(batch, existing, 1)
        row = upserts.collect()[0]
        assert (row["claim_id"], row["silver_batch_id"]) == ("CLM002", 1)
        assert upserts.columns == existing.columns
        assert rejected.count() == 0

    def test_newer_version_moves_old_one_to_quarantine(self, spark):
        existing = silver_after(spark, make_row(claim_amount=1000.0, ingestion_timestamp=OLD))
        batch = bronze_df(spark, make_row(claim_amount=2000.0, ingestion_timestamp=NEW))
        upserts, rejected = split_batch(batch, existing, 1, "run-7")
        assert amounts(upserts) == [2000.0]
        row = rejected.collect()[0]
        assert (row["claim_amount"], row["rejection_reason"]) == (1000.0, "duplicate_claim_id")
        assert (row["incident_date"], row["pipeline_run_id"]) == ("2024-01-15", "run-7")

    def test_older_version_goes_to_quarantine(self, spark):
        existing = silver_after(spark, make_row(claim_amount=1000.0, ingestion_timestamp=NEW))
        batch = bronze_df(spark, make_row(claim_amount=2000.0, ingestion_timestamp=OLD))
        upserts, rejected = split_batch(batch, existing, 1)
        assert upserts.count() == 0
        assert amounts(rejected) == [2000.0]

    def test_missing_report_date_does_not_beat_existing_one(self, spark):
        existing = silver_after(spark, make_row(claim_amount=1000.0))
        batch = bronze_df(spark, make_row(claim_amount=2000.0, report_date=None))
        upserts, rejected = split_batch(batch, existing, 1)
        assert upserts.count() == 0
        assert amounts(rejected) == [2000.0]

    def test_invalid_row_keeps_existing_version(self, spark):
        existing = silver_after(spark, make_row(ingestion_timestamp=OLD))
        batch = bronze_df(spark, make_row(claim_amount=-1.0, ingestion_timestamp=NEW))
        upserts, rejected = split_batch(batch, existing, 1)
        assert upserts.count() == 0
        assert [r["rejection_reason"] for r in rejected.collect()] == ["invalid_amount"]

    def test_replayed_batch_does_not_quarantine_its_own_rows(self, spark):
        row = make_row(claim_amount=2000.0)
        existing = silver_after(spark, row, batch_id=1)
        upserts, rejected = split_batch(bronze_df(spark, row), existing, 1)
        assert amounts(upserts) == [2000.0]
        assert rejected.count() == 0

    def test_parity_over_two_batches(self, spark):
        first = bronze_df(spark, *[make_row(**c) for c in generate_batch(0)])
        second = bronze_df(
            spark, *[make_row(**c, ingestion_timestamp=NEW) for c in generate_batch(1)]
        )
        empty = silver_after(spark, make_row()).limit(0)
        silver_1, quarantine_1 = split_batch(first, empty, 0)
        upserts, quarantine_2 = split_batch(second, silver_1, 1)
        silver_2 = silver_1.join(upserts, "claim_id", "left_anti").unionByName(upserts)

        assert silver_2.count() + quarantine_1.count() + quarantine_2.count() == (
            first.count() + second.count()
        )
        assert silver_2.count() == silver_2.select("claim_id").distinct().count()


class TestProcessBatch:
    def test_quarantine_is_appended_idempotently_before_merge(self):
        batch, upserts, rejected, calls = MagicMock(), MagicMock(), MagicMock(), MagicMock()
        writer = rejected.write.format.return_value.mode.return_value
        with (
            patch.object(silver, "split_batch", return_value=(upserts, rejected)),
            patch.object(silver, "DeltaTable") as delta_table,
        ):
            calls.attach_mock(writer.option, "write")
            calls.attach_mock(delta_table.forName, "merge")
            silver._process_batch(
                batch, 3, cleaned_fqn="c.s.cleaned", quarantine_fqn="c.s.q", pipeline_run_id="r"
            )

        rejected.write.format.return_value.mode.assert_called_once_with("append")
        writer.option.assert_called_once_with("txnAppId", "trusted_claims.silver_quarantine")
        writer.option.return_value.option.assert_called_once_with("txnVersion", 3)
        names = [c[0] for c in calls.mock_calls]
        assert names.index("write") < names.index("merge")
        merge = delta_table.forName.return_value.alias.return_value.merge
        assert merge.call_args.args[1] == "t.claim_id = s.claim_id"
