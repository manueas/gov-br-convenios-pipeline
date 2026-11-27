# Registro de Decisões de Arquitetura (ADRs)

Este documento registra as decisões técnicas e de negócio tomadas durante a construção do pipeline **Raio-X de Convênios Federais vs. Contexto Geodemográfico e Macroeconômico**, servindo como referência de arquitetura e governança.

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
- **Consequências:** Permite `JOIN` geográfico (município/UF) e `JOIN` temporal (`ano/mês`), além de gestão segura de credenciais com `.env`. A análise de recorrência de convenentes foi implementada via *Window Functions* em SQL, evitando chamadas N+1 a APIs de CNPJ (registrado como Fase 2).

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
- **Decisão:** Implementar `DataQualityRule` (classe abstrata) com regras desacopladas (`RowCountRule`, `SchemaRule`, `NullRatioRule`, `UniquenessRule`, `RangeCheckRule`, `AllowedValuesRule`) injetadas na `DataQualityEngine`. O relatório de auditoria é sempre exportado em **JSON e CSV** antes de lançar `DataQualityError` em caso de falha de severidade `CRITICAL`.
- **Consequências:** Facilita a adição de novas regras sem alterar o motor (Princípio Aberto/Fechado) e garante rastreabilidade completa mesmo quando o Quality Gate bloqueia a publicação.

## ADR-006: Persistência Desacoplada (StorageAdapter) e Idempotência por Partição Dinâmica
- **Contexto:** O pipeline precisa rodar no Databricks (Unity Catalog Volumes + Delta Tables) e localmente via `run.sh`, sempre gerando a saída obrigatória em `output/` (`.parquet` com compressão Snappy) particionada por `ano`/`mes` sem duplicar dados em reprocessamentos.
- **Decisão:** Aplicar o padrão *Adapter/Factory* (`StorageAdapter` -> `LocalStorageAdapter` e `DatabricksStorageAdapter`) e aplicar `partitionOverwriteMode=dynamic` diretamente no `DataFrameWriter` (além de `spark.conf.set` quando permitido pelo runtime), garantindo segurança também em Databricks Serverless.
- **Consequências:** Reexecutar o pipeline para o mesmo período sobrescreve apenas as partições `(ano, mes)` afetadas, preservando partições históricas e garantindo idempotência comprovada por teste automatizado (`tests/test_idempotency.py`).

## ADR-007: Testes Automatizados Fail-Fast e Integração Contínua (CI)
- **Contexto:** Alterações em regras SQL, cliente HTTP ou motor de qualidade podem introduzir regressões silenciosas antes da execução das APIs.
- **Decisão:** Integrar `pytest -v` como *Quality Gate* obrigatório no início do `run.sh`, no notebook `00_orquestrador_e2e.py` (executando os testes unitários puros com `PYTHONDONTWRITEBYTECODE=1` e `-p no:cacheprovider`) e no GitHub Actions (`.github/workflows/ci.yml`) com Python 3.12 e Java 17 (suíte completa unitária + integração PySpark).
- **Consequências:** Qualquer regressão aborta a execução imediatamente antes de consumir cota das APIs externas.

## ADR-008: Tratamento Defensivo de Contratos Reais da API da CGU
- **Contexto:** Durante a integração real com `/api-de-dados/convenios`, identificaram-se 3 comportamentos não triviais da API: (1) limite máximo de janela de 1 mês por consulta; (2) campos `municipioConvenente.uf.sigla` e `municipioConvenente.uf.nome` retornados invertidos no payload; (3) datas no formato ISO (`yyyy-MM-dd`).
- **Decisão:** Implementar fatiamento automático em janelas mensais no `TransparenciaConveniosExtractor` (`build_monthly_windows`), detecção defensiva da sigla de 2 caracteres na Silver SQL e parsing tolerante a múltiplos formatos de data (`COALESCE(TO_DATE(..., 'yyyy-MM-dd'), TO_DATE(..., 'dd/MM/yyyy'))`).
- **Consequências:** O pipeline aceita janelas trimestrais/anuais transparentemente sem violar o limite da CGU e permanece resiliente a inconsistências do payload governamental.

## ADR-009: Alinhamento Temporal por `dataReferencia` e Padrão Write-Audit-Publish (WAP)
- **Contexto:** A API `/api-de-dados/convenios` filtra `dataInicial`/`dataFinal` sobre `dataReferencia` do snapshot, retornando convênios ativos cuja `dataInicioVigencia` remonta a anos anteriores (1996–2024). Usar `dataInicioVigencia` como chave de `JOIN` com IPCA/PTAX da janela extraída causava 0% de match e fragmentava a Gold em 76 micro-partições. Além disso, gravar diretamente na Gold antes do Quality Gate expunha dados não auditados.
- **Decisão:** (1) Adotar `COALESCE(data_referencia, data_inicio_vigencia, data_publicacao)` como eixo temporal (`ano`, `mes`, `ano_mes`) para particionamento e cruzamento macroeconômico, preservando `data_inicio_vigencia`/`data_fim_vigencia` como colunas analíticas; (2) Eliminar sentinelas que mascaram nulos (`'ND'`, `'00000000000000'`) mantendo `NULL` real e validando completude dos joins (`ipca_mensal_pct`, `dolar_ptax_medio`, `valor_global_usd`) e domínio (`AllowedValuesRule`); (3) Persistir a etapa Gold primeiro em `convenios_enriquecidos_staging` e só publicar em `convenios_enriquecidos` e `output/gold/` após aprovação do `DataQualityEngine` (WAP).
- **Consequências:** Cobertura de 100% no cruzamento macroeconômico, particionamento enxuto (`ano=2025/mes=1..3`), prevenção de *small files* e garantia real de que dados inválidos jamais chegam à camada Gold publicada.

## ADR-010: Gold Multi-Produto (OBT + 2 Data Marts), Compactação Anti-*Small-Files* e Portabilidade de Tipos Complexos (`STRUCT/ARRAY/MAP` vs. `VARIANT`)
- **Contexto:** Consumir apenas uma OBT (`convenios_enriquecidos`) em ferramentas de BI expõe analistas a erros clássicos de agregação (como somar `populacao_uf` repetida ou tirar média simples de `taxa_execucao_financeira`). Além disso, o padrão `spark.sql.shuffle.partitions=200` do Spark local fragmentava a Silver em 380 micro-arquivos Parquet e a Gold em 17 arquivos. Por fim, era necessário desaninhar payloads multinível (até 4 níveis + chaves dinâmicas de período no IBGE) mantendo compatibilidade total entre PySpark 3.5.3 local e Databricks.
- **Decisão:**
  1. **3 Tabelas Gold auditadas sob WAP (40 regras DQ ao todo):** manter `convenios_enriquecidos` (OBT) para drill-down e adicionar `mart_equidade_regional_uf` (grão `ano_mes + sigla_uf`) e `mart_gargalos_execucao_orgao` (grão `ano_mes + orgao_maximo + tipo_instrumento + situacao`), enriquecidos com `valor_contrapartida`, `tipo_instrumento`, `flag_execucao_parada` e `erosao_inflacionaria_mensal_pendente_brl`, além de `COMMENT ON TABLE` automático no Unity Catalog.
  2. **Otimização de Storage:** configurar `spark.sql.shuffle.partitions=4` no ambiente local e compactar a escrita com `repartition(*partition_cols)` / `coalesce(1)` (reduzindo a Silver de 380 → 4 arquivos e cada tabela Gold para exatamente 1 arquivo `.parquet` por partição `ano/mes`).
  3. **Tipos Complexos Portáveis:** optar por `STRUCT`, `ARRAY`, `MAP`, triplo `LATERAL VIEW EXPLODE` e `FROM_JSON(TO_JSON(...), 'MAP<STRING, STRING>')` em vez do tipo `VARIANT` (exclusivo de DBR 15.3+ / Spark 4.0+), preservando execução idêntica no PySpark 3.5.3 local, CI e Databricks.
- **Consequências:** Data Products prontos para BI sem ambiguidade de cálculo, redução de 98,9% na quantidade de arquivos da Silver e 82,4% na Gold OBT, e 100% de portabilidade sem vendor lock-in.

