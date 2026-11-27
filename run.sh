#!/usr/bin/env bash
set -euo pipefail

echo "============================================================"
echo " Gov-BR Convenios Pipeline - Execucao Ponta a Ponta"
echo "============================================================"

if [ -f ".venv/bin/activate" ]; then
  # shellcheck disable=SC1091
  source ".venv/bin/activate"
fi

if ! command -v java >/dev/null 2>&1; then
  echo "ERRO: Java (JDK 17 recomendado) não encontrado no PATH. O PySpark requer Java para execução local." >&2
  exit 1
fi

if [ ! -f ".env" ] && [ -z "${TRANSPARENCIA_API_KEY:-}" ]; then
  echo "ERRO: Arquivo .env não encontrado e TRANSPARENCIA_API_KEY não definida no ambiente." >&2
  echo "Copie o template: cp .env.example .env e informe sua chave da API do Portal da Transparência." >&2
  exit 1
fi

echo "[1/2] Executando Quality Gate de testes unitarios e integracao (pytest)..."
pytest -v

echo "[2/2] Executando pipeline Medallion (Bronze -> Silver -> Gold Staging -> WAP/DQ -> Parquet)..."
python -m src.main --step all

echo "============================================================"
echo " Pipeline concluido com sucesso! Saidas em: output/"
echo "============================================================"
