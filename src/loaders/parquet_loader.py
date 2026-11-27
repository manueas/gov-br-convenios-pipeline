"""Loader idempotente para exportação final em Parquet/Snappy particionado."""

from pathlib import Path
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession

from src.core.logger import get_logger


class ParquetLoader:
    """Exporta datasets analíticos em Parquet + Snappy com overwrite dinâmico e compactação."""

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark
        self._logger = get_logger(self.__class__.__name__)

    def save(
        self,
        df: DataFrame,
        output_path: Path | str,
        partition_cols: Optional[List[str]] = None,
    ) -> Path:
        """Persiste o DataFrame de forma idempotente (1 arquivo compacto por partição)."""
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)

        try:
            self._spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        except Exception as exc:
            self._logger.warning(
                "spark.conf.set('partitionOverwriteMode') indisponível neste runtime (%s); "
                "aplicando via DataFrameWriter.option('partitionOverwriteMode', 'dynamic').",
                exc,
            )

        df_to_write = df.repartition(*partition_cols) if partition_cols else df.coalesce(1)
        writer = df_to_write.write.mode("overwrite").option("compression", "snappy")
        if partition_cols:
            writer = writer.option("partitionOverwriteMode", "dynamic").partitionBy(*partition_cols)

        writer.parquet(str(target))
        self._logger.info(
            "Dataset Parquet/Snappy exportado com sucesso em: %s (partições=%s)",
            target,
            partition_cols,
        )
        return target
