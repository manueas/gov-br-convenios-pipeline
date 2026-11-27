"""Entrypoint CLI e orquestrador POO do pipeline Medallion (Bronze -> Silver -> Gold -> WAP/DQ)."""

import argparse
from pathlib import Path
import time
from typing import Callable, Dict, List, Tuple

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.config.settings import PipelineSettings
from src.core.exceptions import PipelineError
from src.core.http_client import RateLimiter, ResilientHTTPClient
from src.core.logger import get_logger
from src.core.spark_factory import SparkSessionFactory
from src.extractors.bcb_extractor import BCBDolarExtractor
from src.extractors.ibge_extractor import IBGEExtractor
from src.extractors.transparencia_extractor import TransparenciaConveniosExtractor
from src.loaders.parquet_loader import ParquetLoader
from src.loaders.storage import StorageAdapter, StorageFactory
from src.quality.rules import DataQualityRule
from src.quality.validator import (
    DataQualityEngine,
    build_gold_quality_rules,
    build_mart_equidade_quality_rules,
    build_mart_gargalos_quality_rules,
)
from src.transformers.sql_runner import SQLTransformer

GOLD_STAGING_TABLE = "convenios_enriquecidos_staging"
GOLD_PUBLISHED_TABLE = "convenios_enriquecidos"

MART_EQUIDADE_STAGING = "mart_equidade_regional_uf_staging"
MART_EQUIDADE_PUBLISHED = "mart_equidade_regional_uf"

MART_GARGALOS_STAGING = "mart_gargalos_execucao_orgao_staging"
MART_GARGALOS_PUBLISHED = "mart_gargalos_execucao_orgao"

GOLD_TABLE_COMMENTS: Dict[str, str] = {
    GOLD_PUBLISHED_TABLE: (
        "Tabela Fato detalhada (OBT) de convênios federais enriquecida com IBGE "
        "(municípios, população Censo 2022, IPCA regional/fallback) e BCB (Dólar PTAX), "
        "incluindo contrapartida, alerta de execução parada e erosão inflacionária."
    ),
    MART_EQUIDADE_PUBLISHED: (
        "Data Mart Gold no grão (ano_mes, sigla_uf) com indicadores de equidade per capita, "
        "execução financeira ponderada, contrapartida, câmbio e IPCA prontos para BI."
    ),
    MART_GARGALOS_PUBLISHED: (
        "Data Mart Gold no grão (ano_mes, orgao_maximo, tipo_instrumento, situacao) "
        "para diagnóstico executivo de gargalos de liberação e erosão inflacionária."
    ),
}


class ConveniosPipeline:
    """Orquestra Bronze, Silver, Gold (OBT + 2 Marts em staging), WAP/DQ e Exportação Parquet."""

    def __init__(
        self,
        settings: PipelineSettings,
        spark: SparkSession,
        storage: StorageAdapter,
        sql_dir: Path | str = "sql",
    ) -> None:
        self._settings = settings
        self._spark = spark
        self._storage = storage
        self._transformer = SQLTransformer(spark=spark, sql_base_dir=sql_dir)
        self._parquet_loader = ParquetLoader(spark=spark)
        self._logger = get_logger(self.__class__.__name__)

    def _safe_cache(self, df: DataFrame) -> bool:
        """Faz cache apenas em PySpark local (evita invalidar handles no Spark Connect Serverless)."""
        if self._settings.execution_env == "databricks":
            return False
        try:
            df.cache()
            return True
        except Exception:
            return False

    def _safe_unpersist(self, df: DataFrame, was_cached: bool) -> None:
        if was_cached:
            try:
                df.unpersist()
            except Exception:
                pass

    def run_bronze(self) -> Dict[str, int]:
        """Extrai das 3 APIs, salva JSON bruto na Landing e persiste tabelas Bronze."""
        t0 = time.perf_counter()
        self._logger.info("=== ETAPA 1: INGESTÃO (LANDING -> BRONZE) ===")
        cgu_limiter = RateLimiter(
            calls_per_minute=self._settings.http.transparencia_rate_limit_per_min
        )
        cgu_client = ResilientHTTPClient(
            timeout_seconds=self._settings.http.timeout_seconds,
            max_retries=self._settings.http.max_retries,
            backoff_factor=self._settings.http.backoff_factor,
            rate_limiter=cgu_limiter,
            jitter_ratio=0.2,
        )
        open_client = ResilientHTTPClient(
            timeout_seconds=self._settings.http.timeout_seconds,
            max_retries=self._settings.http.max_retries,
            backoff_factor=self._settings.http.backoff_factor,
            jitter_ratio=0.2,
        )

        try:
            convenios = TransparenciaConveniosExtractor(
                http_client=cgu_client,
                api_key=self._settings.transparencia_api_key,
                data_inicio=self._settings.data_inicio,
                data_fim=self._settings.data_fim,
                max_pages=self._settings.max_paginas_convenios,
            ).extract()

            ibge_data = IBGEExtractor(
                http_client=open_client,
                data_inicio=self._settings.data_inicio,
                data_fim=self._settings.data_fim,
            ).extract()

            dolar = BCBDolarExtractor(
                http_client=open_client,
                data_inicio=self._settings.data_inicio,
                data_fim=self._settings.data_fim,
            ).extract()
        finally:
            cgu_client.close()
            open_client.close()

        datasets = {
            "raw_convenios": convenios,
            "raw_ibge_localidades": ibge_data["localidades"],
            "raw_ibge_populacao": ibge_data["populacao_uf"],
            "raw_ibge_ipca": ibge_data["ipca_regional"],
            "raw_bcb_dolar": dolar,
        }

        counts: Dict[str, int] = {}
        for name, payload in datasets.items():
            if not payload:
                raise PipelineError(f"Gate Bronze reprovado: fonte '{name}' retornou vazia.")
            self._storage.write_raw_json(source_name=name, payload=payload)
            df_raw = self._storage.read_raw_json(source_name=name)
            df_bronze = df_raw.withColumn("_ingested_at_utc", F.current_timestamp()).withColumn(
                "_source", F.lit(name)
            )
            cached = self._safe_cache(df_bronze)
            try:
                counts[name] = df_bronze.count()
                self._storage.write_table(df=df_bronze, layer="bronze", table_name=name)
            finally:
                self._safe_unpersist(df_bronze, cached)

        self._logger.info(
            "Etapa Bronze concluída em %.2fs | contagens=%s",
            time.perf_counter() - t0,
            counts,
        )
        return counts

    def run_silver(self) -> Dict[str, int]:
        """Lê tabelas Bronze, executa scripts SQL Silver e persiste tabelas Silver."""
        t0 = time.perf_counter()
        self._logger.info("=== ETAPA 2: TRANSFORMAÇÃO (BRONZE -> SILVER) ===")
        raw_sources = [
            "raw_convenios",
            "raw_ibge_localidades",
            "raw_ibge_populacao",
            "raw_ibge_ipca",
            "raw_bcb_dolar",
        ]
        bronze_dfs = {name: self._storage.read_table("bronze", name) for name in raw_sources}
        bronze_convenios_count = bronze_dfs["raw_convenios"].count()
        self._transformer.register_views(bronze_dfs)

        silver_jobs = [
            ("silver_convenios", "silver/01_convenios_silver.sql"),
            ("silver_ibge_localidades_pop", "silver/02_ibge_localidades_pop.sql"),
            ("silver_ibge_ipca_regional", "silver/03_ibge_ipca_regional.sql"),
            ("silver_bcb_dolar_mensal", "silver/04_bcb_dolar_mensal.sql"),
        ]

        counts: Dict[str, int] = {}
        for table_name, sql_file in silver_jobs:
            df_silver = self._transformer.run_sql_file(sql_file)
            cached = self._safe_cache(df_silver)
            try:
                row_count = df_silver.count()
                if row_count == 0:
                    raise PipelineError(
                        f"Gate Silver reprovado: tabela '{table_name}' resultou em 0 registros."
                    )
                self._storage.write_table(df=df_silver, layer="silver", table_name=table_name)
                counts[table_name] = row_count
            finally:
                self._safe_unpersist(df_silver, cached)

        dedup_removed = bronze_convenios_count - counts["silver_convenios"]
        self._logger.info(
            "Reconciliação Bronze -> Silver (convênios) | entrada=%d | saída=%d | removidos/dedup=%d",
            bronze_convenios_count,
            counts["silver_convenios"],
            dedup_removed,
        )
        self._logger.info(
            "Etapa Silver concluída em %.2fs | contagens=%s",
            time.perf_counter() - t0,
            counts,
        )
        return counts

    def run_gold(self) -> Dict[str, int]:
        """Lê tabelas Silver, constrói Gold OBT + 2 Data Marts e persiste em staging (WAP)."""
        t0 = time.perf_counter()
        self._logger.info("=== ETAPA 3: ENRIQUECIMENTO (SILVER -> GOLD STAGING / WAP) ===")
        silver_tables = [
            "silver_convenios",
            "silver_ibge_localidades_pop",
            "silver_ibge_ipca_regional",
            "silver_bcb_dolar_mensal",
        ]
        self._transformer.register_views(
            {name: self._storage.read_table("silver", name) for name in silver_tables}
        )

        counts: Dict[str, int] = {}

        # 3.1 Gold Fato Detalhada (OBT) -> Staging
        df_gold = self._transformer.run_sql_file("gold/01_convenios_enriquecidos.sql")
        cached = self._safe_cache(df_gold)
        try:
            obt_count = df_gold.count()
            if obt_count == 0:
                raise PipelineError("Gate Gold reprovado: camada Gold resultou em 0 registros.")

            self._storage.write_table(
                df=df_gold,
                layer="gold",
                table_name=GOLD_STAGING_TABLE,
                partition_cols=["ano", "mes"],
            )
            counts[GOLD_PUBLISHED_TABLE] = obt_count

            # 3.2 Data Marts Gold derivados da Gold enriquecida -> Staging
            self._transformer.register_views({"gold_convenios_enriquecidos": df_gold})
            mart_jobs = [
                (MART_EQUIDADE_PUBLISHED, MART_EQUIDADE_STAGING, "gold/02_mart_equidade_regional_uf.sql"),
                (MART_GARGALOS_PUBLISHED, MART_GARGALOS_STAGING, "gold/03_mart_gargalos_execucao_orgao.sql"),
            ]
            for published_name, staging_name, sql_file in mart_jobs:
                df_mart = self._transformer.run_sql_file(sql_file)
                mart_cached = self._safe_cache(df_mart)
                try:
                    mart_count = df_mart.count()
                    if mart_count == 0:
                        raise PipelineError(
                            f"Gate Gold reprovado: Data Mart '{published_name}' resultou em 0 registros."
                        )
                    self._storage.write_table(
                        df=df_mart,
                        layer="gold",
                        table_name=staging_name,
                        partition_cols=["ano", "mes"],
                    )
                    counts[published_name] = mart_count
                finally:
                    self._safe_unpersist(df_mart, mart_cached)
        finally:
            self._safe_unpersist(df_gold, cached)

        self._logger.info(
            "Etapa Gold (staging) concluída em %.2fs | contagens=%s",
            time.perf_counter() - t0,
            counts,
        )
        return counts

    def _audit_and_publish_gold_table(
        self,
        staging_table: str,
        published_table: str,
        dataset_label: str,
        report_prefix: str,
        rules_builder: Callable[[], List[DataQualityRule]],
        base_output_dir: Path,
    ) -> Dict[str, object]:
        """Executa WAP (audita staging -> publica tabela Gold + comentário UC + Parquet)."""
        source_table = (
            staging_table
            if self._storage.table_exists("gold", staging_table)
            else published_table
        )
        df = self._storage.read_table("gold", source_table)

        engine = DataQualityEngine(rules=rules_builder())
        reports_dir = base_output_dir / "reports"
        report = engine.validate_and_export(
            df=df,
            dataset_name=dataset_label,
            output_dir=reports_dir,
            filename_prefix=report_prefix,
            fail_on_critical=True,
        )

        # Publicação oficial na camada Gold ocorre somente após aprovação do Quality Gate (WAP)
        self._storage.write_table(
            df=df,
            layer="gold",
            table_name=published_table,
            partition_cols=["ano", "mes"],
        )
        comment = GOLD_TABLE_COMMENTS.get(published_table)
        if comment:
            self._storage.set_table_comment("gold", published_table, comment)

        gold_output_path = base_output_dir / "gold" / published_table
        try:
            self._parquet_loader.save(
                df=df,
                output_path=gold_output_path,
                partition_cols=["ano", "mes"],
            )
            parquet_exported = True
        except Exception as exc:
            if self._settings.execution_env == "databricks":
                self._logger.warning(
                    "Exportação Parquet em '%s' não suportada neste runtime Databricks (%s). "
                    "Tabela Delta Gold '%s' já publicada no Unity Catalog.",
                    gold_output_path,
                    exc,
                    published_table,
                )
                parquet_exported = False
            else:
                raise

        return {
            "status": "PASSED" if report.passed else "FAILED",
            "total_rows": report.total_rows,
            "passed_rules": report.passed_rules,
            "total_rules": report.total_rules,
            "output_path": str(gold_output_path),
            "parquet_exported": parquet_exported,
        }

    def run_quality_and_export(self) -> Dict[str, object]:
        """Executa Data Quality Gate (WAP), publica tabelas Gold oficiais e exporta Parquet."""
        t0 = time.perf_counter()
        self._logger.info("=== ETAPA 4: DATA QUALITY GATE (WAP) & PUBLICAÇÃO GOLD ===")
        base_output_dir = self._storage.resolve_output_base_dir(
            fallback_dir=Path(self._settings.output_dir)
        )
        reports_dir = base_output_dir / "reports"

        # 4.1 Tabela principal (obrigatória)
        primary = self._audit_and_publish_gold_table(
            staging_table=GOLD_STAGING_TABLE,
            published_table=GOLD_PUBLISHED_TABLE,
            dataset_label="gold_convenios_enriquecidos",
            report_prefix="data_quality_report",
            rules_builder=build_gold_quality_rules,
            base_output_dir=base_output_dir,
        )

        # 4.2 Data Marts Gold (validados e publicados quando presentes no staging/gold)
        mart_specs: List[Tuple[str, str, str, str, Callable[[], List[DataQualityRule]]]] = [
            (
                MART_EQUIDADE_STAGING,
                MART_EQUIDADE_PUBLISHED,
                "gold_mart_equidade_regional_uf",
                "dq_mart_equidade_regional_uf",
                build_mart_equidade_quality_rules,
            ),
            (
                MART_GARGALOS_STAGING,
                MART_GARGALOS_PUBLISHED,
                "gold_mart_gargalos_execucao_orgao",
                "dq_mart_gargalos_execucao_orgao",
                build_mart_gargalos_quality_rules,
            ),
        ]
        marts_summary: Dict[str, Dict[str, object]] = {}
        for staging_tbl, published_tbl, label, prefix, builder in mart_specs:
            if self._storage.table_exists("gold", staging_tbl) or self._storage.table_exists(
                "gold", published_tbl
            ):
                marts_summary[published_tbl] = self._audit_and_publish_gold_table(
                    staging_table=staging_tbl,
                    published_table=published_tbl,
                    dataset_label=label,
                    report_prefix=prefix,
                    rules_builder=builder,
                    base_output_dir=base_output_dir,
                )

        self._logger.info(
            "Etapa 4 (WAP & Publicação Gold) concluída em %.2fs.",
            time.perf_counter() - t0,
        )
        return {
            **primary,
            "reports_dir": str(reports_dir),
            "marts": marts_summary,
        }

    def run_all(self) -> Dict[str, object]:
        """Executa o pipeline completo ponta a ponta."""
        bronze = self.run_bronze()
        silver = self.run_silver()
        gold_rows = self.run_gold()
        quality = self.run_quality_and_export()
        return {
            "bronze": bronze,
            "silver": silver,
            "gold_rows": gold_rows,
            "quality": quality,
        }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Pipeline Medallion de Convênios Federais (CGU + IBGE + BCB)."
    )
    parser.add_argument(
        "--step",
        choices=["all", "bronze", "silver", "gold", "quality"],
        default="all",
        help="Etapa do pipeline a executar (padrão: all).",
    )
    args = parser.parse_args()

    require_key = args.step in {"all", "bronze"}
    settings = PipelineSettings.from_env(require_api_key=require_key)
    spark = SparkSessionFactory.get_or_create(execution_env=settings.execution_env)
    storage = StorageFactory.create(spark=spark, settings=settings)
    pipeline = ConveniosPipeline(settings=settings, spark=spark, storage=storage)

    try:
        if args.step == "bronze":
            pipeline.run_bronze()
        elif args.step == "silver":
            pipeline.run_silver()
        elif args.step == "gold":
            pipeline.run_gold()
        elif args.step == "quality":
            pipeline.run_quality_and_export()
        else:
            pipeline.run_all()
    finally:
        if settings.execution_env == "local":
            spark.stop()


if __name__ == "__main__":
    main()
