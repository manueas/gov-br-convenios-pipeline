
## ADR-005: Motor de Data Quality com Padrão Strategy e Auditoria Fail-Fast
- **Contexto:** O desafio exige validações automatizadas (schema, *null ratio*, unicidade e intervalos) com exportação de relatório em JSON ou CSV, garantindo que dados corrompidos não cheguem ao consumidor final.
- **Decisão:** Implementar `DataQualityRule` (classe abstrata) com regras desacopladas (`RowCountRule`, `SchemaRule`, `NullRatioRule`, `UniquenessRule`, `RangeCheckRule`) injetadas na `DataQualityEngine`. O relatório de auditoria é sempre exportado em **JSON e CSV** antes de lançar `DataQualityError` em caso de falha de severidade `CRITICAL`.
- **Consequências:** Facilita a adição de novas regras sem alterar o motor (Princípio Aberto/Fechado) e garante rastreabilidade completa mesmo quando o Quality Gate bloqueia a publicação.

## ADR-006: Persistência Desacoplada (StorageAdapter) e Idempotência por Partição Dinâmica
- **Contexto:** O pipeline precisa rodar no Databricks (Unity Catalog Volumes + Delta Tables) e localmente via `run.sh`, sempre gerando a saída obrigatória em `output/` (`.parquet` com compressão Snappy) particionada por `ano`/`mes` sem duplicar dados em reprocessamentos.
- **Decisão:** Aplicar o padrão *Adapter/Factory* (`StorageAdapter` -> `LocalStorageAdapter` e `DatabricksStorageAdapter`) e configurar `spark.sql.sources.partitionOverwriteMode=dynamic` na escrita particionada (`ParquetLoader`).
- **Consequências:** Reexecutar o pipeline para o mesmo período sobrescreve apenas as partições `(ano, mes)` afetadas, preservando partições históricas e garantindo idempotência comprovada por teste automatizado (`tests/test_idempotency.py`).

## ADR-007: Testes Automatizados Fail-Fast e Integração Contínua (CI)
- **Contexto:** Alterações em regras SQL, cliente HTTP ou motor de qualidade podem introduzir regressões silenciosas antes da execução das APIs.
- **Decisão:** Integrar `pytest -v` como *Quality Gate* obrigatório no início do `run.sh`, no notebook `00_orquestrador_e2e.py` e em um workflow de GitHub Actions (`.github/workflows/ci.yml`) com Python 3.12 e Java 17.
- **Consequências:** Qualquer regressão aborta a execução imediatamente antes de consumir cota das APIs externas.
