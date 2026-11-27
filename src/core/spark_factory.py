"""Fábrica de SparkSession desacoplada para ambientes local e Databricks."""

from pyspark.sql import SparkSession

from src.core.logger import get_logger


class SparkSessionFactory:
    """Cria ou reutiliza a SparkSession conforme o ambiente de execução."""

    @staticmethod
    def get_or_create(
        app_name: str = "gov-br-convenios-pipeline",
        execution_env: str = "local",
    ) -> SparkSession:
        """Retorna sessão ativa no Databricks ou cria sessão local configurada."""
        logger = get_logger("SparkSessionFactory")

        active = SparkSession.getActiveSession()
        if active is not None:
            logger.info("Reutilizando SparkSession ativa (env=%s).", execution_env)
            return active

        builder = (
            SparkSession.builder.appName(app_name)
            .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
            .config("spark.sql.parquet.compression.codec", "snappy")
            .config("spark.sql.session.timeZone", "UTC")
        )

        if execution_env == "local":
            builder = (
                builder.master("local[*]")
                .config("spark.ui.enabled", "false")
                .config("spark.sql.shuffle.partitions", "4")
            )

        spark = builder.getOrCreate()
        spark.sparkContext.setLogLevel("WARN")
        logger.info("SparkSession criada com sucesso (env=%s).", execution_env)
        return spark
