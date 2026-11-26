"""Testes unitários para o motor de Data Quality e exportação de relatórios."""

from decimal import Decimal
import json
from pathlib import Path

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DecimalType,
    DoubleType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from src.core.exceptions import DataQualityError
from src.core.spark_factory import SparkSessionFactory
from src.quality.validator import DataQualityEngine, build_gold_quality_rules


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    session = SparkSessionFactory.get_or_create(
        app_name="test-quality-engine",
        execution_env="local",
    )
    yield session
    session.stop()


def _gold_schema() -> StructType:
    return StructType(
        [
            StructField("id_convenio", LongType(), True),
            StructField("ano", IntegerType(), True),
            StructField("mes", IntegerType(), True),
            StructField("ano_mes", StringType(), True),
            StructField("sigla_uf", StringType(), True),
            StructField("valor_global", DecimalType(18, 2), True),
            StructField("valor_liberado", DecimalType(18, 2), True),
            StructField("taxa_execucao_financeira", DoubleType(), True),
            StructField("tipo_referencia_ipca", StringType(), True),
        ]
    )


def test_quality_engine_passes_and_exports_json_and_csv(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    data = [
        (1, 2025, 1, "202501", "CE", Decimal("1000.00"), Decimal("500.00"), 0.5, "REGIONAL_UF"),
        (2, 2025, 2, "202502", "TO", Decimal("2000.00"), Decimal("1000.00"), 0.5, "NACIONAL_FALLBACK"),
    ]
    df = spark.createDataFrame(data, schema=_gold_schema())

    engine = DataQualityEngine(rules=build_gold_quality_rules())
    report = engine.validate_and_export(
        df=df,
        dataset_name="gold_convenios_enriquecidos",
        output_dir=tmp_path,
        fail_on_critical=True,
    )

    assert report.passed is True
    assert report.critical_failures == 0

    json_file = tmp_path / "data_quality_report.json"
    csv_file = tmp_path / "data_quality_report.csv"
    assert json_file.exists()
    assert csv_file.exists()

    parsed = json.loads(json_file.read_text(encoding="utf-8"))
    assert parsed["summary"]["status"] == "PASSED"
    assert parsed["total_rows"] == 2


def test_quality_engine_fails_on_duplicate_and_negative_value_but_saves_report(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    data = [
        (1, 2025, 1, "202501", "CE", Decimal("-50.00"), Decimal("0.00"), 0.0, "REGIONAL_UF"),
        (1, 2025, 13, "202513", "CE", Decimal("100.00"), Decimal("50.00"), 0.5, "REGIONAL_UF"),
    ]
    df = spark.createDataFrame(data, schema=_gold_schema())

    engine = DataQualityEngine(rules=build_gold_quality_rules())

    with pytest.raises(DataQualityError):
        engine.validate_and_export(
            df=df,
            dataset_name="gold_convenios_enriquecidos",
            output_dir=tmp_path,
            fail_on_critical=True,
        )

    json_file = tmp_path / "data_quality_report.json"
    assert json_file.exists()
    parsed = json.loads(json_file.read_text(encoding="utf-8"))
    assert parsed["summary"]["status"] == "FAILED"
    failed_rules = {r["rule_name"] for r in parsed["results"] if not r["passed"]}
    assert "uniqueness_id_convenio" in failed_rules
    assert "range_check_valor_global" in failed_rules
    assert "range_check_mes" in failed_rules
