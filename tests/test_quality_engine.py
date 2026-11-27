"""Testes unitários para o motor de Data Quality (OBT + Marts), WAP e relatórios."""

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

from src.config.settings import PipelineSettings
from src.core.exceptions import DataQualityError
from src.core.spark_factory import SparkSessionFactory
from src.loaders.storage import LocalStorageAdapter
from src.main import ConveniosPipeline, GOLD_PUBLISHED_TABLE, GOLD_STAGING_TABLE
from src.quality.validator import (
    DataQualityEngine,
    build_gold_quality_rules,
    build_mart_equidade_quality_rules,
    build_mart_gargalos_quality_rules,
)


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    had_active = SparkSession.getActiveSession() is not None
    session = SparkSessionFactory.get_or_create(
        app_name="test-quality-engine",
        execution_env="local",
    )
    yield session
    if not had_active:
        session.stop()


def _gold_schema() -> StructType:
    return StructType(
        [
            StructField("id_convenio", LongType(), True),
            StructField("ano", IntegerType(), True),
            StructField("mes", IntegerType(), True),
            StructField("ano_mes", StringType(), True),
            StructField("sigla_uf", StringType(), True),
            StructField("tipo_instrumento", StringType(), True),
            StructField("valor_global", DecimalType(18, 2), True),
            StructField("valor_liberado", DecimalType(18, 2), True),
            StructField("valor_contrapartida", DecimalType(18, 2), True),
            StructField("valor_pendente_liberacao", DecimalType(18, 2), True),
            StructField("taxa_execucao_financeira", DoubleType(), True),
            StructField("duracao_vigencia_dias", IntegerType(), True),
            StructField("ipca_mensal_pct", DoubleType(), True),
            StructField("tipo_referencia_ipca", StringType(), True),
            StructField("dolar_ptax_medio", DecimalType(10, 4), True),
            StructField("valor_global_usd", DecimalType(18, 2), True),
        ]
    )


def test_quality_engine_passes_and_exports_json_and_csv(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    data = [
        (
            1, 2025, 1, "202501", "CE", "CONVENIO",
            Decimal("1000.00"), Decimal("500.00"), Decimal("100.00"), Decimal("500.00"),
            0.5, 365, 0.25, "REGIONAL_UF", Decimal("6.0000"), Decimal("166.67"),
        ),
        (
            2, 2025, 2, "202502", "TO", "TRANSFERENCIA LEGAL",
            Decimal("2000.00"), Decimal("1000.00"), Decimal("0.00"), Decimal("1000.00"),
            0.5, 180, 0.16, "NACIONAL_FALLBACK", Decimal("5.8000"), Decimal("344.83"),
        ),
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


def test_quality_engine_fails_on_duplicate_negative_and_missing_enrichment_but_saves_report(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    data = [
        (
            1, 2025, 1, "202501", "ND", "CONVENIO",
            Decimal("-50.00"), Decimal("0.00"), Decimal("-10.00"), Decimal("0.00"),
            0.0, -10, None, "INDISPONIVEL", None, None,
        ),
        (
            1, 2025, 13, "202513", "CE", "CONVENIO",
            Decimal("100.00"), Decimal("50.00"), Decimal("0.00"), Decimal("50.00"),
            0.5, 30, None, "INDISPONIVEL", None, None,
        ),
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
    assert "range_check_valor_contrapartida" in failed_rules
    assert "range_check_mes" in failed_rules
    assert "allowed_values_sigla_uf" in failed_rules
    assert "allowed_values_tipo_referencia_ipca" in failed_rules
    assert "null_ratio_ipca_mensal_pct" in failed_rules
    assert "null_ratio_dolar_ptax_medio" in failed_rules


def test_wap_blocks_gold_publication_when_quality_gate_fails(
    spark: SparkSession,
    tmp_path: Path,
) -> None:
    data_dir = tmp_path / "data"
    output_dir = tmp_path / "output"
    settings = PipelineSettings(
        transparencia_api_key="dummy",
        execution_env="local",
        output_dir=output_dir,
        local_data_dir=data_dir,
    )
    storage = LocalStorageAdapter(spark=spark, base_dir=data_dir)

    bad_staging_df = spark.createDataFrame(
        [
            (
                1, 2025, 1, "202501", "CE", "CONVENIO",
                Decimal("1000.00"), Decimal("500.00"), Decimal("0.00"), Decimal("500.00"),
                0.5, 30, None, "INDISPONIVEL", None, None,
            )
        ],
        schema=_gold_schema(),
    )
    storage.write_table(
        df=bad_staging_df,
        layer="gold",
        table_name=GOLD_STAGING_TABLE,
        partition_cols=["ano", "mes"],
    )

    pipeline = ConveniosPipeline(settings=settings, spark=spark, storage=storage)
    with pytest.raises(DataQualityError):
        pipeline.run_quality_and_export()

    assert (output_dir / "reports" / "data_quality_report.json").exists()
    assert not storage.table_exists("gold", GOLD_PUBLISHED_TABLE)
    assert not (output_dir / "gold" / GOLD_PUBLISHED_TABLE).exists()


def test_mart_quality_rules_pass_on_valid_marts(spark: SparkSession) -> None:
    eq_schema = StructType(
        [
            StructField("ano", IntegerType(), True),
            StructField("mes", IntegerType(), True),
            StructField("ano_mes", StringType(), True),
            StructField("sigla_uf", StringType(), True),
            StructField("populacao_uf", LongType(), True),
            StructField("qtd_convenios", LongType(), True),
            StructField("valor_global_brl", DecimalType(18, 2), True),
            StructField("valor_liberado_brl", DecimalType(18, 2), True),
            StructField("taxa_execucao_ponderada_pct", DoubleType(), True),
            StructField("valor_per_capita_brl", DoubleType(), True),
            StructField("ipca_mensal_pct", DoubleType(), True),
            StructField("tipo_referencia_ipca", StringType(), True),
            StructField("dolar_ptax_medio", DecimalType(10, 4), True),
        ]
    )
    df_eq = spark.createDataFrame(
        [(2025, 1, "202501", "CE", 8794957, 10, Decimal("10000.00"), Decimal("9000.00"), 90.0, 0.001, 0.25, "REGIONAL_UF", Decimal("6.0000"))],
        schema=eq_schema,
    )
    rep_eq = DataQualityEngine(build_mart_equidade_quality_rules()).validate(
        df_eq, "gold_mart_equidade_regional_uf"
    )
    assert rep_eq.passed is True

    gar_schema = StructType(
        [
            StructField("ano", IntegerType(), True),
            StructField("mes", IntegerType(), True),
            StructField("ano_mes", StringType(), True),
            StructField("orgao_maximo", StringType(), True),
            StructField("tipo_instrumento", StringType(), True),
            StructField("situacao", StringType(), True),
            StructField("qtd_convenios", LongType(), True),
            StructField("valor_global_brl", DecimalType(18, 2), True),
            StructField("valor_pendente_liberacao_brl", DecimalType(18, 2), True),
            StructField("taxa_execucao_ponderada_pct", DoubleType(), True),
        ]
    )
    df_gar = spark.createDataFrame(
        [(2025, 1, "202501", "Ministério das Cidades", "CONVENIO", "ADIMPLENTE", 5, Decimal("5000.00"), Decimal("1000.00"), 80.0)],
        schema=gar_schema,
    )
    rep_gar = DataQualityEngine(build_mart_gargalos_quality_rules()).validate(
        df_gar, "gold_mart_gargalos_execucao_orgao"
    )
    assert rep_gar.passed is True
