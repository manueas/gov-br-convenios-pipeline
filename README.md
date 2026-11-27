# Gov-BR Convênios Pipeline — Engenharia de Dados (Python + Spark SQL + Databricks)

Pipeline resiliente, auditável e idempotente de Engenharia de Dados em arquitetura **Medallion (Landing → Bronze → Silver → Gold Staging → WAP/DQ → Gold Publicada)** para análise da distribuição, execução financeira, equidade *per capita*, contexto inflacionário regional (IPCA) e paridade cambial (Dólar PTAX) dos **Convênios Federais do Brasil**.

> **Execução Híbrida:** O mesmo código-fonte em `src/` e `sql/` executa localmente via `./run.sh` (**PySpark + Parquet/Snappy**) e no **Databricks Lakehouse** (**Unity Catalog Volumes + Delta Tables + Notebooks Modulares + Databricks Workflow**).

---

## 1. Problema de Negócio

> *"Como os recursos federais via convênios estão sendo distribuídos e efetivamente liberados pelas regiões e estados do Brasil em relação ao tamanho de sua população, à inflação regional (IPCA) e ao câmbio (Dólar PTAX), e onde existem gargalos de execução ou concentração de convenentes?"*

O produto analítico final em [`output/gold/convenios_enriquecidos/`](output/gold/convenios_enriquecidos/) é particionado por `ano/mes` em **Parquet + Snappy**, acompanhado pelos relatórios de auditoria de qualidade em [`output/reports/data_quality_report.json`](output/reports/data_quality_report.json) e [`output/reports/data_quality_report.csv`](output/reports/data_quality_report.csv).

---

## 2. Arquitetura do Pipeline (Medallion + Write-Audit-Publish)

```text
[CGU Convênios]  [IBGE Localidades/Pop/IPCA]  [BCB Dólar PTAX]
       \                      |                      /
        v                     v                     v
   ResilientHTTPClient (RateLimiter + Retry + Exponential Backoff + Jitter)
                              |
                              v
          [1] LANDING (JSON bruto — Local data/landing ou UC Volume)
              + detecção de _corrupt_record
                              |
                              v
          [2] BRONZE (Delta Table / Parquet + metadados _ingested_at_utc, _source)
                              |
                              v
          [3] SILVER (Spark SQL em sql/silver/*.sql)
              • Desaninhamento de structs e LATERAL VIEW EXPLODE + FROM_JSON
              • Padronização de tipos/datas (ISO + BR), NULLIF(TRIM(...), '')
              • Deduplicação determinística (ROW_NUMBER) e limpeza de UF/CNPJ
                              |
                              v
          [4] GOLD STAGING (Spark SQL em sql/gold/01_convenios_enriquecidos.sql)
              • JOIN geográfico (município IBGE + UF/População)
              • JOIN temporal por ano_mes (IPCA Regional/Nacional + Dólar PTAX)
              • Métricas derivadas + Window Functions de concentração de convenentes
                              |
                              v
          [5] DATA QUALITY GATE (WAP — DataQualityEngine)
              • Schema, Null Ratio, Unicidade, Intervalos, Domínio (UFs/IPCA)
              • Exporta JSON + CSV ANTES do Fail-Fast (DataQualityError)
                              | (somente se 100% das regras CRITICAL passarem)
                              v
          [6] PUBLICAÇÃO GOLD (UC Delta Table + output/gold/ Parquet + Snappy)
              • Particionado por ano/mes com partitionOverwriteMode=dynamic
```

---

## 3. Documentação das APIs Consumidas (3 Domínios Distintos)

| Domínio | API / Endpoint | Autenticação | Parâmetros & Limites | Papel & Tratamento Defensivo |
| :--- | :--- | :--- | :--- | :--- |
| **Finanças Públicas** | **Portal da Transparência (CGU)**<br>`GET https://api.portaldatransparencia.gov.br/api-de-dados/convenios` | Header `chave-api-dados` via `.env` | `dataInicial`, `dataFinal` (`DD/MM/YYYY`), `pagina`; limite de **1 mês por consulta** e rate-limit controlado (`TRANSPARENCIA_RATE_LIMIT_PER_MIN`). | Tabela Fato (JSON aninhado 3–4 níveis). Fatiamento mensal automático (`build_monthly_windows`), detecção da inversão `uf.sigla` ↔ `uf.nome`, parsing dual de datas e alerta de truncamento por `MAX_PAGINAS_CONVENIOS`. |
| **Geografia, Demografia & Inflação** | **IBGE Localidades & SIDRA**<br>• `/api/v1/localidades/municipios`<br>• `/api/v3/agregados/4714/periodos/2022/variaveis/93`<br>• `/api/v3/agregados/7060/periodos/{YYYYMM}/variaveis/63` | Pública (aberta) | `localidades=N3[all]` (População Censo 2022); `localidades=N1[all]\|N7[all]\|N6[all]` e `classificacao=315[7169]` (IPCA). Chunking automático a cada 12 períodos. | Dimensão geodemográfica (5.571 municípios + população por UF) e IPCA mensal. Arrays multinível desaninhados via `LATERAL VIEW EXPLODE` + `FROM_JSON`; tratamento de `'...'`/`'-'`; *fallback* `REGIONAL_UF` → `NACIONAL_FALLBACK`. |
| **Macroeconomia / Câmbio** | **Banco Central (BCB — SGS Série 1)**<br>`GET https://api.bcb.gov.br/dados/serie/bcdata.sgs.1/dados` | Pública (aberta) | `formato=json`, `dataInicial`, `dataFinal` (`DD/MM/YYYY`). | Série diária do Dólar PTAX (venda) agregada mensalmente (`AVG`, `MIN`, `MAX`, dias úteis) para conversão em `USD`. Validação explícita de payload `list` e filtro pós-cast. |

---

## 4. Pré-requisitos e Variáveis de Ambiente

### Pré-requisitos (Execução Local)
- **Python 3.12** (testado com `3.12.10`)
- **Java JDK 17** (necessário para o motor local do PySpark)
- Chave gratuita da API do Portal da Transparência (cadastro em [portaldatransparencia.gov.br/api-de-dados/cadastrar-email](https://portaldatransparencia.gov.br/api-de-dados/cadastrar-email))

### Variáveis de Ambiente (`.env`)
Copie [`.env.example`](.env.example) para `.env` e preencha sua chave (o arquivo `.env` está no `.gitignore` e nunca é versionado):

| Variável | Obrigatória | Padrão | Descrição |
| :--- | :---: | :--- | :--- |
| `TRANSPARENCIA_API_KEY` | Sim (Bronze) | — | Chave de autenticação da API da CGU (enviada no header `chave-api-dados`). |
| `DATA_INICIO` | Não | `01/01/2025` | Data inicial da janela de extração (`DD/MM/YYYY`). |
| `DATA_FIM` | Não | `31/03/2025` | Data final da janela de extração (`DD/MM/YYYY`, deve ser `>= DATA_INICIO`). |
| `MAX_PAGINAS_CONVENIOS` | Não | `10` | Limite máximo de páginas coletadas por janela mensal da CGU. |
| `HTTP_TIMEOUT_SECONDS` | Não | `30` | Timeout (em segundos) por requisição HTTP. |
| `HTTP_MAX_RETRIES` | Não | `4` | Quantidade máxima de retentativas em falhas transitórias/rede. |
| `HTTP_BACKOFF_FACTOR` | Não | `1.5` | Fator base do backoff exponencial (com jitter de 20% em produção). |
| `TRANSPARENCIA_RATE_LIMIT_PER_MIN` | Não | `60` | Limite máximo de chamadas por minuto à API da CGU. |
| `EXECUTION_ENV` | Não | `local` | Ambiente de execução: `local` (PySpark/Parquet) ou `databricks` (Unity Catalog/Delta). |
| `DATABRICKS_CATALOG` | Não | `workspace` | Catálogo do Unity Catalog usado quando `EXECUTION_ENV=databricks`. |
| `DATABRICKS_SCHEMA_LANDING` | Não | `landing` | Schema de Volumes Landing/Output no Unity Catalog. |
| `DATABRICKS_SCHEMA_BRONZE` | Não | `bronze` | Schema das Delta Tables Bronze. |
| `DATABRICKS_SCHEMA_SILVER` | Não | `silver` | Schema das Delta Tables Silver. |
| `DATABRICKS_SCHEMA_GOLD` | Não | `gold` | Schema das Delta Tables Gold (staging e publicada). |
| `OUTPUT_DIR` | Não | `output` | Diretório local de saída do dataset Parquet e dos relatórios de qualidade. |

---

## 5. Como Executar

### Opção A — Execução Local Ponta a Ponta (`./run.sh`)

```bash
# 1. Crie e ative o ambiente virtual (Python 3.12)
python3.12 -m venv .venv
source .venv/bin/activate

# 2. Instale as dependências pinadas
pip install -r requirements.txt

# 3. Configure sua chave de API
cp .env.example .env
# Edite .env e preencha TRANSPARENCIA_API_KEY=<sua_chave>

# 4. Execute o Quality Gate (pytest) + pipeline completo ponta a ponta
./run.sh
```

Você também pode executar etapas isoladas via CLI:

```bash
python -m src.main --step bronze   # Extração APIs -> Landing JSON -> Bronze
python -m src.main --step silver   # Bronze -> Silver (Spark SQL)
python -m src.main --step gold     # Silver -> Gold Staging (WAP)
python -m src.main --step quality  # Data Quality Gate -> Publicação Gold -> Parquet/Snappy
python -m src.main --step all      # Pipeline completo
```

### Opção B — Execução no Databricks (Unity Catalog + Delta + Workflow)

1. Conecte este repositório no Databricks via **Workspace → Git Folders** (branch `main`).
2. Configure a variável `TRANSPARENCIA_API_KEY` (via Databricks Secrets / variáveis do cluster ou `.env` local no workspace).
3. Escolha uma das duas formas de orquestração:
   - **Notebook Orquestrador Fail-Fast:** execute [`notebooks/00_orquestrador_e2e.py`](notebooks/00_orquestrador_e2e.py), que roda os testes unitários (`pytest` sem escrita de cache/bytecode no Workspace) e dispara sequencialmente os notebooks `01` → `02` → `03` → `04`.
   - **Databricks Workflow (DAG versionada):** importe [`workflows/convenios_pipeline_job.json`](workflows/convenios_pipeline_job.json) em **Workflows → Jobs**.
4. Para explorar as respostas de negócio sobre a tabela Delta publicada (`workspace.gold.convenios_enriquecidos`), execute [`notebooks/05_exploracao_negocio.py`](notebooks/05_exploracao_negocio.py).

---

## 6. Governança, Data Quality & Testes Automatizados

- **Motor de Data Quality (`src/quality/`):** valida **19 regras** sobre a Gold Staging antes da publicação (WAP):
  - Contagem mínima (`RowCountRule`);
  - Contrato de schema e tipos (`SchemaRule` cobrindo colunas base e enriquecidas);
  - Unicidade da chave primária `id_convenio` (`UniquenessRule`);
  - Completude (`NullRatioRule`) em chaves, valores financeiros e colunas enriquecidas (`ipca_mensal_pct`, `dolar_ptax_medio`, `valor_global_usd`);
  - Domínio permitido (`AllowedValuesRule`) para as 27 UFs brasileiras e `tipo_referencia_ipca` (`REGIONAL_UF` / `NACIONAL_FALLBACK`);
  - Intervalos (`RangeCheckRule`) para valores financeiros, `mes` (`1..12`), `taxa_execucao_financeira` e `duracao_vigencia_dias`.
- **Relatórios de Auditoria:** sempre persistidos em **JSON** e **CSV** em `output/reports/` antes de lançar `DataQualityError` em caso de falha `CRITICAL`.
- **Testes Automatizados e CI:** execute `pytest -v` localmente ou acompanhe o pipeline de CI em [`.github/workflows/ci.yml`](.github/workflows/ci.yml) (Python 3.12 + Java 17 + `pytest`).
- **Decisões de Arquitetura (ADRs 001–009):** documentadas em [`docs/DECISIONS.md`](docs/DECISIONS.md).

---

## 7. Estrutura do Repositório

```text
gov-br-convenios-pipeline/
├── .github/workflows/ci.yml              # CI automático (Python 3.12 + Java 17 + pytest)
├── docs/DECISIONS.md                     # Registro de Decisões de Arquitetura (ADRs 001–009)
├── notebooks/                            # Notebooks modulares no Databricks (00 a 05)
├── workflows/convenios_pipeline_job.json # Definição versionada do Databricks Workflow (DAG)
├── sql/
│   ├── silver/                           # 01_convenios, 02_ibge_localidades_pop, 03_ibge_ipca, 04_bcb_dolar
│   └── gold/                             # 01_convenios_enriquecidos.sql
├── src/
│   ├── config/settings.py                # Carregamento e validação via .env / os.getenv
│   ├── core/                             # exceptions, logger, http_client, spark_factory
│   ├── extractors/                       # base, transparencia, ibge, bcb
│   ├── transformers/sql_runner.py        # Executor de scripts .sql em Spark SQL
│   ├── quality/                          # rules.py e validator.py (DataQualityEngine)
│   ├── loaders/                          # storage.py (Local vs Databricks) e parquet_loader.py
│   └── main.py                           # Orquestrador CLI (--step all|bronze|silver|gold|quality)
├── tests/                                # Suíte pytest (HTTP, extratores, SQL, DQ/WAP e idempotência)
├── output/
│   ├── gold/convenios_enriquecidos/      # Dataset final particionado por ano/mes (Parquet + Snappy)
│   └── reports/                          # data_quality_report.json e data_quality_report.csv
├── .env.example
├── requirements.txt
└── run.sh                                # Execução ponta a ponta (pré-checks + pytest + pipeline)
```
