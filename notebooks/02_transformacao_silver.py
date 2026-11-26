# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Transformação (Delta Bronze -> Delta Silver via Spark SQL)

# COMMAND ----------

import json
import os
import sys
from pathlib import Path

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

os.environ.setdefault("EXECUTION_ENV", "databricks")

from src.config.settings import PipelineSettings
from src.core.spark_factory import SparkSessionFactory
from src.loaders.storage import StorageFactory
from src.main import ConveniosPipeline

settings = PipelineSettings.from_env(require_api_key=False)
spark_session = SparkSessionFactory.get_or_create(execution_env=settings.execution_env)
storage = StorageFactory.create(spark=spark_session, settings=settings)
pipeline = ConveniosPipeline(
    settings=settings,
    spark=spark_session,
    storage=storage,
    sql_dir=f"{repo_root}/sql",
)

counts = pipeline.run_silver()
dbutils.notebook.exit(json.dumps({"step": "silver", "status": "OK", "counts": counts}))
