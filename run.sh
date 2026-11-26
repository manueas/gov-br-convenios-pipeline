#!/usr/bin/env bash
set -euo pipefail

echo "============================================================"
echo " Gov-BR Convenios Pipeline - Execucao Ponta a Ponta"
echo "============================================================"

if [ -f ".venv/bin/activate" ]; then
  # shellcheck disable=SC1091
  source ".venv/bin/activate"
fi

echo "[1/2] Executando Quality Gate de testes unitarios (pytest)..."
pytest -v

echo "[2/2] Executando pipeline Medallion (Bronze -> Silver -> Gold -> DQ -> Parquet)..."
python -m src.main --step all

echo "============================================================"
echo " Pipeline concluido com sucesso! Saidas em: output/"
echo "============================================================"
