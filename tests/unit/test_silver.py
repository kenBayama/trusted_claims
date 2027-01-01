"""
Tests unitaires -- silver.py
Couvre : _standardize_fields, clean_claims (filtrage, deduplication),
         build_quarantine, partition silver / quarantaine.
Pas de SparkSession reelle : utilise chispa pour les assertions DataFrame.
"""

from __future__ import annotations

from datetime import datetime

from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from trusted_claims.claims.data_generator import generate_batch
from trusted_claims.claims.silver import (
    AMOUNT_MAX,
    _standardize_fields,
    build_quarantine,
    clean_claims,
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
