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
