"""Fixtures pytest partagees : une seule SparkSession locale pour tout le run."""

from __future__ import annotations

from collections.abc import Iterator
import os
import sys
from typing import Any

import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import StructType
import pytest

# Sous Windows, Spark doit lancer ses workers avec le meme interpreteur que
# pytest (celui du venv), sinon le worker ne se reconnecte pas au driver.
os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")


def _arrow_create_df(session: SparkSession):
    """createDataFrame(list, StructType) via pandas + Arrow.

    Le chemin classique (liste Python) lance un worker python.exe par tache,
    ce qui est tres lent et instable sous Windows ("Python worker failed to
    connect back"). Via Arrow, les donnees sont envoyees directement a la JVM :
    aucun worker Python n'est necessaire.
    """
    original = session.createDataFrame

    def create(data: Any, schema: Any = None, *args: Any, **kwargs: Any) -> DataFrame:
        if isinstance(data, list) and isinstance(schema, StructType):
            if not data:
                # Arrow est ignore pour une entree vide : RDD vide = 0 tache.
                return original(session.sparkContext.emptyRDD(), schema)
            pdf = pd.DataFrame(data, columns=schema.fieldNames())
            return original(pdf, schema, *args, **kwargs)
        return original(data, schema, *args, **kwargs)

    return create


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    session = (
        SparkSession.builder.master("local[1]")
        .appName("trusted-claims-tests")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.default.parallelism", "1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "true")
        .config("spark.sql.execution.arrow.pyspark.fallback.enabled", "false")
        .getOrCreate()
    )
    session.createDataFrame = _arrow_create_df(session)  # type: ignore[method-assign]
    yield session
    session.stop()
