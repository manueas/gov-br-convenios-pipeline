# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Orquestrador Ponta a Ponta (Fail-Fast)
# MAGIC Executa a suíte de testes unitários (`pytest`) como *Quality Gate* inicial e, se aprovado, dispara sequencialmente as 4 camadas do Medallion (`01 -> 02 -> 03 -> 04`).

# COMMAND ----------

import builtins
import json
import sys
from pathlib import Path
from typing import Any

repo_root = str(Path.cwd().parent)
if repo_root not in sys.path:
    sys.path.insert(0, repo_root)

import pytest

exit_code = pytest.main([f"{repo_root}/tests", "-v"])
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

dbutils.notebook.exit(json.dumps({"status": "SUCCESS", "steps": execution_summary}, ensure_ascii=False))
