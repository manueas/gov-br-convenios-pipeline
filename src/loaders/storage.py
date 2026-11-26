"""Adaptadores de persistência desacoplados (Local vs. Databricks Unity Catalog/Delta)."""

from abc import ABC, abstractmethod
import json
from pathlib import Path
from typing import Any, List, Optional

from pyspark.sql import DataFrame, SparkSession

from src.config.settings import PipelineSettings
from src.core.exceptions import StorageError
from src.core.logger import get_logger


class StorageAdapter(ABC):
    """Contrato abstrato de leitura e escrita para as camadas Landing e Medallion."""

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark
        self._logger = get_logger(self.__class__.__name__)

    @abstractmethod
    def write_raw_json(self, source_name: str, payload: Any) -> str:
        """Persiste payload JSON bruto na camada Landing de forma idempotente."""

    @abstractmethod
    def read_raw_json(self, source_name: str) -> DataFrame:
        """Lê o arquivo JSON bruto da camada Landing como DataFrame Spark."""

    @abstractmethod
    def write_table(
        self,
        df: DataFrame,
        layer: str,
        table_name: str,
        partition_cols: Optional[List[str]] = None,
    ) -> str:
        """Persiste uma tabela em uma camada Medallion (bronze, silver, gold)."""

    @abstractmethod
    def read_table(self, layer: str, table_name: str) -> DataFrame:
        """Lê uma tabela de uma camada Medallion."""


class LocalStorageAdapter(StorageAdapter):
    """Persistência local em disco (JSON na Landing e Parquet/Snappy no Medallion)."""

    def __init__(self, spark: SparkSession, base_dir: Path | str = "data") -> None:
        super().__init__(spark=spark)
        self._base_dir = Path(base_dir)

    def write_raw_json(self, source_name: str, payload: Any) -> str:
        landing_dir = self._base_dir / "landing"
        landing_dir.mkdir(parents=True, exist_ok=True)
        file_path = landing_dir / f"{source_name}.json"
        file_path.write_text(
            json.dumps(payload, ensure_ascii=False),
            encoding="utf-8",
        )
        self._logger.info("Landing JSON salvo localmente: %s", file_path)
        return str(file_path)

    def read_raw_json(self, source_name: str) -> DataFrame:
        file_path = self._base_dir / "landing" / f"{source_name}.json"
        if not file_path.exists():
            raise StorageError(f"Arquivo JSON bruto não encontrado: {file_path}")
        return self._spark.read.option("multiLine", "true").json(str(file_path))

    def write_table(
        self,
        df: DataFrame,
        layer: str,
        table_name: str,
        partition_cols: Optional[List[str]] = None,
    ) -> str:
        target_path = self._base_dir / layer / table_name
        target_path.parent.mkdir(parents=True, exist_ok=True)

        self._spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        writer = df.write.mode("overwrite").option("compression", "snappy")
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)
        writer.parquet(str(target_path))

        self._logger.info("Tabela local [%s.%s] salva em: %s", layer, table_name, target_path)
        return str(target_path)

    def read_table(self, layer: str, table_name: str) -> DataFrame:
        target_path = self._base_dir / layer / table_name
        if not target_path.exists():
            raise StorageError(f"Tabela local não encontrada: {target_path}")
        return self._spark.read.parquet(str(target_path))


class DatabricksStorageAdapter(StorageAdapter):
    """Persistência no Databricks Unity Catalog (Volumes na Landing + Delta Tables)."""

    def __init__(self, spark: SparkSession, settings: PipelineSettings) -> None:
        super().__init__(spark=spark)
        self._cfg = settings.databricks
        self._volume_base = Path(
            f"/Volumes/{self._cfg.catalog}/{self._cfg.schema_landing}/raw_apis"
        )
        self._output_volume_base = Path(
            f"/Volumes/{self._cfg.catalog}/{self._cfg.schema_landing}/output"
        )

    def _schema_for_layer(self, layer: str) -> str:
        mapping = {
            "landing": self._cfg.schema_landing,
            "bronze": self._cfg.schema_bronze,
            "silver": self._cfg.schema_silver,
            "gold": self._cfg.schema_gold,
        }
        if layer not in mapping:
            raise StorageError(f"Camada Medallion inválida: '{layer}'")
        return mapping[layer]

    def _full_table_name(self, layer: str, table_name: str) -> str:
        schema = self._schema_for_layer(layer)
        return f"{self._cfg.catalog}.{schema}.{table_name}"

    def _ensure_schema(self, layer: str) -> None:
        schema = self._schema_for_layer(layer)
        self._spark.sql(f"CREATE SCHEMA IF NOT EXISTS {self._cfg.catalog}.{schema}")

    def ensure_output_base(self) -> Path:
        """Garante o schema e o Volume de saída no Unity Catalog para artefatos da Etapa 4."""
        self._ensure_schema("landing")
        self._spark.sql(
            f"CREATE VOLUME IF NOT EXISTS "
            f"{self._cfg.catalog}.{self._cfg.schema_landing}.output"
        )
        self._output_volume_base.mkdir(parents=True, exist_ok=True)
        return self._output_volume_base

    def write_raw_json(self, source_name: str, payload: Any) -> str:
        self._ensure_schema("landing")
        self._spark.sql(
            f"CREATE VOLUME IF NOT EXISTS "
            f"{self._cfg.catalog}.{self._cfg.schema_landing}.raw_apis"
        )
        self._volume_base.mkdir(parents=True, exist_ok=True)
        file_path = self._volume_base / f"{source_name}.json"
        file_path.write_text(
            json.dumps(payload, ensure_ascii=False),
            encoding="utf-8",
        )
        self._logger.info("Landing JSON salvo no Unity Catalog Volume: %s", file_path)
        return str(file_path)

    def read_raw_json(self, source_name: str) -> DataFrame:
        file_path = self._volume_base / f"{source_name}.json"
        if not file_path.exists():
            raise StorageError(f"Arquivo JSON não encontrado no Volume: {file_path}")
        return self._spark.read.option("multiLine", "true").json(str(file_path))

    def write_table(
        self,
        df: DataFrame,
        layer: str,
        table_name: str,
        partition_cols: Optional[List[str]] = None,
    ) -> str:
        self._ensure_schema(layer)
        full_name = self._full_table_name(layer, table_name)

        writer = df.write.format("delta").mode("overwrite")
        if partition_cols:
            writer = (
                writer.option("partitionOverwriteMode", "dynamic")
                .partitionBy(*partition_cols)
            )
        else:
            writer = writer.option("overwriteSchema", "true")

        writer.saveAsTable(full_name)
        self._logger.info("Delta Table salva no Unity Catalog: %s", full_name)
        return full_name

    def read_table(self, layer: str, table_name: str) -> DataFrame:
        full_name = self._full_table_name(layer, table_name)
        return self._spark.table(full_name)


class StorageFactory:
    """Fábrica para instanciar o StorageAdapter adequado ao ambiente."""

    @staticmethod
    def create(spark: SparkSession, settings: PipelineSettings) -> StorageAdapter:
        if settings.execution_env == "databricks":
            return DatabricksStorageAdapter(spark=spark, settings=settings)
        return LocalStorageAdapter(spark=spark, base_dir=settings.local_data_dir)
