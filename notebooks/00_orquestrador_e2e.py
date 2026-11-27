# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Orquestrador Ponta a Ponta (Fail-Fast)
# MAGIC Executa o *Quality Gate* de testes unitários (`pytest`) compatíveis com o runtime Databricks (sem escrita de bytecode/cache no Workspace) e, se aprovado, dispara sequencialmente as 4 camadas do Medallion (`01 -> 02 -> 03 -> 04`, com WAP na etapa 04).

# COMMAND ----------

import builtins
import json
import os
import sys
from pathlib import Path
from typing import Any

sys.dont_write_bytecode = True
os.environ["PYTHONDONTWRITEBYTECODE"] = "1"

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

import pytest

# Executa os testes unitários puros no Databricks (os testes de integração PySpark local
# com SparkContext/session.stop rodam automaticamente no CI e no ./run.sh).
exit_code = pytest.main(
    [
        f"{repo_root}/tests/test_http_client.py",
        f"{repo_root}/tests/test_extractors.py",
        "-v",
        "-p",
        "no:cacheprovider",
    ]
)
if exit_code != 0:
    raise RuntimeError(f"Quality Gate de testes unitários reprovado (exit_code={exit_code}).")

print("Testes unitários aprovados! Iniciando pipeline Medallion...")

# COMMAND ----------

dbutils: Any = globals().get("dbutils")
if dbutils is None:
    dbutils = getattr(builtins, "dbutils", None)
if dbutils is None:
    raise RuntimeError(
        "Objeto 'dbutils' não encontrado. Execute este notebook no ambiente Databricks."
    )

steps = [
    ("./01_ingestao_bronze", 1800),
    ("./02_transformacao_silver", 1800),
    ("./03_enriquecimento_gold", 1800),
    ("./04_data_quality_e_export", 1800),
]

execution_summary: dict[str, Any] = {}

for notebook_path, timeout_sec in steps:
    print(f"Executando {notebook_path}...")
    raw_result = dbutils.notebook.run(notebook_path, timeout_sec)
    execution_summary[notebook_path] = json.loads(raw_result) if raw_result else {"status": "OK"}
    print(f"Concluído {notebook_path}: {execution_summary[notebook_path]}")

dbutils.notebook.exit(
    json.dumps({"status": "SUCCESS", "steps": execution_summary}, ensure_ascii=False)
)
