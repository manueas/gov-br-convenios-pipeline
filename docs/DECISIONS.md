# Registro de Decisões de Arquitetura (ADRs)

Este documento registra as decisões técnicas e de negócio tomadas durante a construção do pipeline **Raio-X de Convênios Federais vs. Contexto Geodemográfico e Macroeconômico**, servindo como referência de governança e material de estudo.

---

## ADR-001: Arquitetura Híbrida (Databricks Lakehouse + Execução Local via PySpark)
- **Contexto:** O projeto é orquestrado no Databricks Free Edition (Unity Catalog + Delta Tables), porém o desafio exige reprodutibilidade ponta a ponta via `run.sh` e `requirements.txt` em repositório público.
- **Decisão:** Isolar 100% da lógica de negócio em módulos Python (`src/`) e scripts Spark SQL (`sql/`). Utilizar `SparkSessionFactory` e `StorageAdapter` para que o mesmo código rode com Unity Catalog/Delta no Databricks e com PySpark local via `run.sh`, sempre gerando a saída obrigatória em `output/` (`.parquet` com compressão Snappy).
- **Alternativas Consideradas:** (1) Código acoplado exclusivamente a notebooks Databricks (inviabilizaria execução local pelo avaliador); (2) Usar DuckDB local e PySpark no Databricks (exigiria manter dois dialetos SQL diferentes).
- **Consequências:** Zero duplicação de lógica SQL/Python e alta testabilidade, sem dependência de funções exclusivas de notebook (`dbutils`) dentro de `src/`.

## ADR-002: Seleção das 3 APIs Públicas e Domínios de Negócio
- **Contexto:** Necessidade de responder como recursos federais via convênios são distribuídos e executados no Brasil frente à população, inflação regional e câmbio, utilizando no mínimo 2 APIs de domínios distintos com dados aninhados.
- **Decisão:** Integrar 3 fontes oficiais brasileiras:
  1. **Portal da Transparência (CGU — `/api-de-dados/convenios`):** Finanças Públicas, chave em header (`chave-api-dados`) via `.env`, JSON aninhado em 3–4 níveis.
  2. **IBGE (Localidades + Agregados/SIDRA População + Tabela 7060 IPCA):** Geografia, Demografia e Inflação Regional, com arrays multinível para desaninhamento via `EXPLODE` em SQL.
  3. **Banco Central (BCB — API SGS Série 1):** Macroeconomia/Câmbio (Dólar PTAX diário agregado mensalmente).
- **Consequências:** Permite `JOIN` geográfico (UF/município) e `JOIN` temporal (`ano/mês`), além de gestão segura de credenciais com `.env`. A análise de recorrência de convenentes foi implementada via *Window Functions* em SQL, evitando chamadas N+1 a APIs de CNPJ (registrado como Fase 2).

## ADR-003: Estratégia de Fallback Estatístico para o IPCA Regionalizado
- **Contexto:** O IBGE (Tabela 7060) calcula o IPCA para 16 localidades (10 Regiões Metropolitanas e 6 Capitais) + índice Brasil, não cobrindo isoladamente as 27 UFs.
- **Decisão:** Realizar `LEFT JOIN` por `(uf, ano_mes)` e aplicar `COALESCE` com o índice **Brasil (Nacional)** para as 11 UFs sem medição local, adicionando a coluna de linhagem/auditoria `tipo_referencia_ipca` (`'REGIONAL_UF'` ou `'NACIONAL_FALLBACK'`).
- **Consequências:** Garante 100% de cobertura sem nulos indevidos nas métricas ajustadas, preservando total transparência estatística.

## ADR-004: Medallion com Delta Tables + Dupla Orquestração com Quality Gates
- **Contexto:** Pipelines monolíticos dificultam o reprocessamento parcial e aumentam o risco de propagar dados corrompidos para a camada analítica.
- **Decisão:** Separar a orquestração em 4 notebooks por camada (`01_ingestao_bronze`, `02_transformacao_silver`, `03_enriquecimento_gold`, `04_data_quality_e_export`) usando Unity Catalog (Volumes no Landing + Delta Tables no Medallion) e exportando a Gold validada para `output/` em Parquet/Snappy. Implementar duas formas de orquestração no Databricks: (a) Notebook mestre `00_orquestrador_e2e.py` (*Fail-Fast* com `pytest` inicial) e (b) Databricks Workflow versionado em `workflows/convenios_pipeline_job.json`.
- **Consequências:** Reprocessamento granular por camada, transações ACID/idempotência no Delta Lake e bloqueio automático da publicação caso algum *Quality Gate* falhe.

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
- **Decisão:** Integrar `pytest -v` como *Quality Gate* obrigatório no início do `run.sh`, no notebook `00_orquestrador_e2e.py` e no GitHub Actions (`.github/workflows/ci.yml`) com Python 3.12 e Java 17.
- **Consequências:** Qualquer regressão aborta a execução imediatamente antes de consumir cota das APIs externas.

## ADR-008: Tratamento Defensivo de Contratos Reais da API da CGU
- **Contexto:** Durante a integração real com `/api-de-dados/convenios`, identificaram-se 3 comportamentos não triviais da API: (1) limite máximo de janela de 1 mês por consulta; (2) campos `municipioConvenente.uf.sigla` e `municipioConvenente.uf.nome` retornados invertidos no payload; (3) datas no formato ISO (`yyyy-MM-dd`).
- **Decisão:** Implementar fatiamento automático em janelas mensais no `TransparenciaConveniosExtractor` (`build_monthly_windows`), detecção defensiva da sigla de 2 caracteres na Silver SQL e parsing tolerante a múltiplos formatos de data (`COALESCE(TO_DATE(..., 'yyyy-MM-dd'), TO_DATE(..., 'dd/MM/yyyy'))`).
- **Consequências:** O pipeline aceita janelas trimestrais/anuais transparentemente sem violar o limite da CGU e permanece resiliente a inconsistências do payload governamental.
EOF

cat << 'EOF' > README.md
# Gov-BR Convênios Pipeline — Engenharia de Dados (Python + Spark SQL)

Pipeline resiliente e idempotente de Engenharia de Dados em arquitetura **Medallion (Landing → Bronze → Silver → Gold)** para análise da distribuição, execução financeira, equidade *per capita*, contexto inflacionário regional (IPCA) e paridade cambial (Dólar PTAX) dos **Convênios Federais do Brasil**.

---

## 1. Problema de Negócio

> *"Como os recursos federais via convênios estão sendo distribuídos e efetivamente liberados pelas regiões e estados do Brasil em relação ao tamanho de sua população, à inflação regional (IPCA) e ao câmbio (Dólar PTAX), e onde existem gargalos de execução ou concentração de convenentes?"*

O produto final entregue em `output/gold/convenios_enriquecidos/` é uma tabela analítica pronta para consumo em BI (Power BI, Looker, Databricks SQL), acompanhada de relatório de auditoria de qualidade (`output/reports/data_quality_report.json` e `.csv`).

---

## 2. Fontes de Dados (3 APIs Públicas de Domínios Distintos)

| Domínio | API / Endpoint | Autenticação | Papel no Pipeline |
| :--- | :--- | :--- | :--- |
| **Finanças Públicas** | **Portal da Transparência (CGU)** — `/api-de-dados/convenios` | Chave gratuita no header `chave-api-dados` via `.env` | Tabela Fato; paginação com fatiamento automático mensal; JSON aninhado (3–4 níveis). |
| **Geografia, Demografia & Inflação** | **IBGE** — Localidades (`/v1/localidades/municipios`), População Censo 2022 (`/v3/agregados/4714`) e IPCA Regional (`/v3/agregados/7060`) | Pública (aberta) | Dimensão geodemográfica + IPCA por UF/Brasil; arrays multinível desaninhados com `EXPLODE` em Spark SQL. |
| **Macroeconomia / Câmbio** | **Banco Central (BCB)** — API SGS Série 1 (`/dados/serie/bcdata.sgs.1/dados`) | Pública (aberta) | Série temporal diária do Dólar PTAX (venda) agregada mensalmente para conversão cambial (`USD`). |

---

## 3. Arquitetura e Boas Práticas

- **Arquitetura Híbrida (Databricks Lakehouse + Execução Local):** Toda a lógica fica isolada em `src/` (POO + Type Hints) e `sql/` (Spark SQL). O mesmo código roda no **Databricks Free Edition** (Unity Catalog Volumes + Delta Tables) e localmente via `./run.sh` (PySpark local).
- **Resiliência HTTP:** `RateLimiter` thread-safe + `ResilientHTTPClient` com *retry*, *exponential backoff*, suporte a `Retry-After` (HTTP 429) e tratamento explícito de exceções.
- **Transformações SQL (Silver & Gold):** Desaninhamento de structs e `LATERAL VIEW EXPLODE` em arrays/mapas, padronização de tipos e datas ISO, tratamento de nulos, deduplicação (`ROW_NUMBER()`), `JOIN` geográfico e temporal, *fallback* estatístico de IPCA (`REGIONAL_UF` → `NACIONAL_FALLBACK`) e *Window Functions* de recorrência de convenentes.
- **Governança & Data Quality:** Motor em POO (`DataQualityEngine`) validando contagem, schema, *null ratio*, unicidade e intervalos. Exporta relatórios em **JSON e CSV** antes de aplicar *Fail-Fast* (`DataQualityError`).
- **Idempotência:** Escrita em **Parquet + Snappy** particionada por `ano`/`mes` com `spark.sql.sources.partitionOverwriteMode=dynamic`.
- **Decisões de Arquitetura:** Documentadas em [`docs/DECISIONS.md`](docs/DECISIONS.md).

---

## 4. Estrutura do Repositório

```text
gov-br-convenios-pipeline/
├── .github/workflows/ci.yml              # CI automático (Python 3.12 + Java 17 + pytest)
├── docs/DECISIONS.md                     # Registro de Decisões de Arquitetura (ADRs 001–008)
├── notebooks/                            # Notebooks modulares de orquestração no Databricks (00 a 05)
├── workflows/convenios_pipeline_job.json # Definição versionada do Databricks Workflow (DAG)
├── sql/
│   ├── silver/                           # 01_convenios, 02_ibge_localidades_pop, 03_ibge_ipca, 04_bcb_dolar
│   └── gold/                             # 01_convenios_enriquecidos.sql
├── src/
│   ├── config/settings.py                # Carregamento seguro via .env / os.getenv
│   ├── core/                             # exceptions, logger, http_client, spark_factory
│   ├── extractors/                       # base, transparencia, ibge, bcb
│   ├── transformers/sql_runner.py        # Executor de scripts .sql em Spark SQL
│   ├── quality/                          # rules.py e validator.py (DataQualityEngine)
│   ├── loaders/                          # storage.py (Local vs Databricks) e parquet_loader.py
│   └── main.py                           # Orquestrador CLI (--step all|bronze|silver|gold|quality)
├── tests/                                # Suíte pytest (HTTP, extratores, SQL, DQ e idempotência)
├── output/
│   ├── gold/convenios_enriquecidos/      # Dataset final particionado (Parquet + Snappy)
│   └── reports/                          # data_quality_report.json e data_quality_report.csv
├── .env.example
├── requirements.txt
└── run.sh                                # Execução ponta a ponta (pytest Fail-Fast + pipeline)
