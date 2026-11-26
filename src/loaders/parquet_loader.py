"""Loader idempotente para exportação final em Parquet/Snappy particionado."""

from pathlib import Path
from typing import List, Optional

from pyspark.sql import DataFrame, SparkSession

from src.core.logger import get_logger


class ParquetLoader:
    """Exporta datasets analíticos em Parquet + Snappy com overwrite dinâmico de partições."""

    def __init__(self, spark: SparkSession) -> None:
        self._spark = spark
        self._logger = get_logger(self.__class__.__name__)

    def save(
        self,
        df: DataFrame,
        output_path: Path | str,
        partition_cols: Optional[List[str]] = None,
    ) -> Path:
        """Persiste o DataFrame de forma idempotente nas partições afetadas."""
        target = Path(output_path)
        target.parent.mkdir(parents=True, exist_ok=True)

        # self._spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        
        try:
            self._spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
        except Exception as exc:
            self._logger.warning(
                "Não foi possível alterar 'spark.sql.sources.partitionOverwriteMode' neste runtime (ignorado): %s",
                exc,
            )

        writer = df.write.mode("overwrite").option("compression", "snappy")
        if partition_cols:
            writer = writer.partitionBy(*partition_cols)

        writer.parquet(str(target))
        self._logger.info(
            "Dataset Parquet/Snappy exportado com sucesso em: %s (partições=%s)",
            target,
            partition_cols,
        )
        return target
