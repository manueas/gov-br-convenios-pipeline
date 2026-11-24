"""Executor desacoplado de scripts SQL (.sql) sobre Spark SQL."""

from pathlib import Path
from typing import Dict

from pyspark.sql import DataFrame, SparkSession

from src.core.logger import get_logger


class SQLTransformer:
    """Lê scripts .sql do disco, registra views temporárias e executa transformações."""

    def __init__(self, spark: SparkSession, sql_base_dir: Path | str = "sql") -> None:
        self._spark = spark
        self._sql_base_dir = Path(sql_base_dir)
        self._logger = get_logger(self.__class__.__name__)

    def register_views(self, views: Dict[str, DataFrame]) -> None:
        """Registra DataFrames como views temporárias para consumo nos scripts SQL."""
        for view_name, df in views.items():
            df.createOrReplaceTempView(view_name)
            self._logger.info("View temporária registrada: %s", view_name)

    def run_sql_file(self, relative_path: str) -> DataFrame:
        """Carrega e executa um arquivo .sql relativo a sql_base_dir."""
        sql_path = self._sql_base_dir / relative_path
        if not sql_path.exists():
            raise FileNotFoundError(f"Script SQL não encontrado: {sql_path}")

        query = sql_path.read_text(encoding="utf-8").strip()
        self._logger.info("Executando script SQL: %s", relative_path)
        return self._spark.sql(query)
