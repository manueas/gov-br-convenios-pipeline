# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Enriquecimento Analítico (Delta Silver -> Delta Gold)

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

gold_rows = pipeline.run_gold()
dbutils.notebook.exit(json.dumps({"step": "gold", "status": "OK", "gold_rows": gold_rows}))
