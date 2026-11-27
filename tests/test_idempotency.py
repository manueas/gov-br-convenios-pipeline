"""Testes de idempotência para persistência particionada em Parquet/Snappy."""

from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from src.core.spark_factory import SparkSessionFactory
from src.loaders.parquet_loader import ParquetLoader


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    had_active = SparkSession.getActiveSession() is not None
    session = SparkSessionFactory.get_or_create(
        app_name="test-idempotency",
        execution_env="local",
    )
    yield session
    if not had_active:
        session.stop()


def test_parquet_loader_dynamic_partition_overwrite_is_idempotent(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    loader = ParquetLoader(spark=spark)
    out_dir = tmp_path / "gold" / "convenios_enriquecidos"

    batch_jan_feb = spark.createDataFrame(
        [
            (1, 2025, 1, 100.0),
            (2, 2025, 1, 200.0),
            (3, 2025, 2, 300.0),
        ],
        ["id_convenio", "ano", "mes", "valor_global"],
    )
    loader.save(df=batch_jan_feb, output_path=out_dir, partition_cols=["ano", "mes"])

    reprocess_jan = spark.createDataFrame(
        [
            (1, 2025, 1, 150.0),
            (2, 2025, 1, 200.0),
        ],
        ["id_convenio", "ano", "mes", "valor_global"],
    )
    loader.save(df=reprocess_jan, output_path=out_dir, partition_cols=["ano", "mes"])

    result_df = spark.read.parquet(str(out_dir))
    rows = {r["id_convenio"]: r.asDict() for r in result_df.collect()}

    assert len(rows) == 3
    assert rows[1]["valor_global"] == 150.0
    assert rows[3]["mes"] == 2
