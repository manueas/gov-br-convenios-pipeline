# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Exploração de Negócio (Camada Gold: OBT + Data Marts)
# MAGIC Consultas analíticas sobre as **3 tabelas Gold publicadas**:
# MAGIC - `workspace.gold.convenios_enriquecidos` (Fato detalhada / OBT)
# MAGIC - `workspace.gold.mart_equidade_regional_uf` (Data Mart geodemográfico & macro)
# MAGIC - `workspace.gold.mart_gargalos_execucao_orgao` (Data Mart executivo de gargalos)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. KPIs Executivos / Resumo Geral do Pipeline (OBT)
# MAGIC SELECT
# MAGIC     COUNT(*) AS total_convenios,
# MAGIC     COUNT(DISTINCT cnpj_convenente) AS total_convenentes_unicos,
# MAGIC     COUNT(DISTINCT sigla_uf) AS ufs_com_convenios,
# MAGIC     ROUND(SUM(valor_global), 2) AS soma_valor_global_brl,
# MAGIC     ROUND(SUM(valor_liberado), 2) AS soma_valor_liberado_brl,
# MAGIC     ROUND(SUM(valor_pendente_liberacao), 2) AS soma_valor_pendente_brl,
# MAGIC     ROUND(SUM(valor_contrapartida), 2) AS soma_contrapartida_brl,
# MAGIC     ROUND(SUM(valor_liberado) * 100.0 / NULLIF(SUM(valor_global), 0), 2) AS taxa_execucao_geral_pct,
# MAGIC     ROUND(SUM(valor_global_usd), 2) AS soma_valor_global_usd,
# MAGIC     ROUND(SUM(valor_liberado_usd), 2) AS soma_valor_liberado_usd,
# MAGIC     SUM(CASE WHEN flag_execucao_parada THEN 1 ELSE 0 END) AS qtd_convenios_parados,
# MAGIC     ROUND(SUM(erosao_inflacionaria_mensal_pendente_brl), 2) AS erosao_mensal_pendente_brl,
# MAGIC     SUM(CASE WHEN tipo_referencia_ipca = 'REGIONAL_UF' THEN 1 ELSE 0 END) AS qtd_ipca_regional,
# MAGIC     SUM(CASE WHEN tipo_referencia_ipca = 'NACIONAL_FALLBACK' THEN 1 ELSE 0 END) AS qtd_ipca_fallback,
# MAGIC     SUM(CASE WHEN tipo_referencia_ipca = 'INDISPONIVEL' THEN 1 ELSE 0 END) AS qtd_ipca_indisponivel
# MAGIC FROM workspace.gold.convenios_enriquecidos;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2. Top 10 Convenentes por Concentração de Recursos e Recorrência (Window Functions)
# MAGIC WITH total_nacional AS (
# MAGIC     SELECT SUM(valor_global) AS total_global_brl
# MAGIC     FROM workspace.gold.convenios_enriquecidos
# MAGIC ),
# MAGIC convenentes_unicos AS (
# MAGIC     SELECT
# MAGIC         cnpj_convenente,
# MAGIC         FIRST(nome_convenente) AS nome_convenente,
# MAGIC         FIRST(sigla_uf) AS sigla_uf,
# MAGIC         MAX(qtd_convenios_convenente) AS qtd_convenios_convenente,
# MAGIC         MAX(valor_total_convenente) AS valor_total_convenente_brl,
# MAGIC         ROUND(SUM(valor_liberado), 2) AS valor_liberado_convenente_brl
# MAGIC     FROM workspace.gold.convenios_enriquecidos
# MAGIC     WHERE cnpj_convenente IS NOT NULL
# MAGIC     GROUP BY cnpj_convenente
# MAGIC )
# MAGIC SELECT
# MAGIC     c.cnpj_convenente,
# MAGIC     c.nome_convenente,
# MAGIC     c.sigla_uf,
# MAGIC     c.qtd_convenios_convenente,
# MAGIC     ROUND(c.valor_total_convenente_brl, 2) AS valor_total_convenente_brl,
# MAGIC     c.valor_liberado_convenente_brl,
# MAGIC     ROUND(c.valor_liberado_convenente_brl * 100.0 / NULLIF(c.valor_total_convenente_brl, 0), 2) AS taxa_execucao_pct,
# MAGIC     ROUND(c.valor_total_convenente_brl * 100.0 / NULLIF(t.total_global_brl, 0), 2) AS share_nacional_pct
# MAGIC FROM convenentes_unicos c
# MAGIC CROSS JOIN total_nacional t
# MAGIC ORDER BY valor_total_convenente_brl DESC NULLS LAST
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. Distribuição por UF, Equidade Per Capita, Contrapartida e IPCA (via Mart Equidade)
# MAGIC SELECT
# MAGIC     nome_regiao,
# MAGIC     sigla_uf,
# MAGIC     MAX(populacao_uf) AS populacao_uf,
# MAGIC     SUM(qtd_convenios) AS qtd_convenios,
# MAGIC     SUM(qtd_convenios_parados) AS qtd_parados,
# MAGIC     ROUND(SUM(valor_global_brl), 2) AS valor_global_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl), 2) AS valor_liberado_brl,
# MAGIC     ROUND(SUM(valor_contrapartida_brl), 2) AS contrapartida_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl) * 100.0 / NULLIF(SUM(valor_global_brl), 0), 2) AS taxa_execucao_pct,
# MAGIC     ROUND(SUM(valor_global_brl) / NULLIF(MAX(populacao_uf), 0), 2) AS valor_per_capita_brl,
# MAGIC     MAX(tipo_referencia_ipca) AS referencia_ipca,
# MAGIC     ROUND(AVG(ipca_mensal_pct), 4) AS ipca_medio_pct,
# MAGIC     ROUND(SUM(erosao_inflacionaria_mensal_pendente_brl), 2) AS erosao_mensal_pendente_brl
# MAGIC FROM workspace.gold.mart_equidade_regional_uf
# MAGIC GROUP BY nome_regiao, sigla_uf
# MAGIC ORDER BY valor_per_capita_brl DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 4. Evolução Mensal, Câmbio e Erosão Inflacionária do Saldo Pendente (via Mart Equidade)
# MAGIC SELECT
# MAGIC     ano_mes,
# MAGIC     SUM(qtd_convenios) AS qtd_convenios,
# MAGIC     SUM(qtd_convenios_parados) AS qtd_parados,
# MAGIC     ROUND(SUM(valor_global_brl), 2) AS valor_global_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl), 2) AS valor_liberado_brl,
# MAGIC     ROUND(SUM(valor_pendente_brl), 2) AS valor_pendente_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl) * 100.0 / NULLIF(SUM(valor_global_brl), 0), 2) AS taxa_execucao_pct,
# MAGIC     ROUND(AVG(dolar_ptax_medio), 4) AS dolar_medio_mes,
# MAGIC     ROUND(SUM(valor_global_usd), 2) AS valor_global_usd,
# MAGIC     ROUND(AVG(ipca_mensal_pct), 4) AS ipca_medio_ufs_pct,
# MAGIC     ROUND(SUM(erosao_inflacionaria_mensal_pendente_brl), 2) AS erosao_mensal_pendente_brl
# MAGIC FROM workspace.gold.mart_equidade_regional_uf
# MAGIC GROUP BY ano_mes
# MAGIC ORDER BY ano_mes;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 5. Gargalos de Execução por Órgão Máximo (via Mart Gargalos)
# MAGIC SELECT
# MAGIC     orgao_maximo,
# MAGIC     SUM(qtd_convenios) AS qtd_convenios,
# MAGIC     SUM(qtd_convenios_parados) AS qtd_parados,
# MAGIC     ROUND(SUM(valor_global_brl), 2) AS valor_global_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl), 2) AS valor_liberado_brl,
# MAGIC     ROUND(SUM(valor_pendente_liberacao_brl), 2) AS valor_pendente_liberacao_brl,
# MAGIC     ROUND(SUM(erosao_inflacionaria_mensal_pendente_brl), 2) AS erosao_mensal_pendente_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl) * 100.0 / NULLIF(SUM(valor_global_brl), 0), 2) AS taxa_execucao_pct,
# MAGIC     ROUND(AVG(duracao_media_vigencia_dias), 0) AS duracao_media_dias
# MAGIC FROM workspace.gold.mart_gargalos_execucao_orgao
# MAGIC GROUP BY orgao_maximo
# MAGIC ORDER BY valor_pendente_liberacao_brl DESC
# MAGIC LIMIT 10;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 6. Eficiência de Liberação por Tipo de Instrumento Jurídico (via Mart Gargalos)
# MAGIC SELECT
# MAGIC     tipo_instrumento,
# MAGIC     SUM(qtd_convenios) AS qtd_convenios,
# MAGIC     SUM(qtd_convenios_parados) AS qtd_parados,
# MAGIC     ROUND(SUM(valor_global_brl), 2) AS valor_global_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl), 2) AS valor_liberado_brl,
# MAGIC     ROUND(SUM(valor_contrapartida_brl), 2) AS contrapartida_brl,
# MAGIC     ROUND(SUM(valor_pendente_liberacao_brl), 2) AS valor_pendente_brl,
# MAGIC     ROUND(SUM(valor_liberado_brl) * 100.0 / NULLIF(SUM(valor_global_brl), 0), 2) AS taxa_execucao_pct
# MAGIC FROM workspace.gold.mart_gargalos_execucao_orgao
# MAGIC GROUP BY tipo_instrumento
# MAGIC ORDER BY valor_global_brl DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 7. Cobertura do Fallback Estatístico de IPCA (ADR-003: Regional vs. Nacional)
# MAGIC WITH total AS (
# MAGIC     SELECT COUNT(*) AS total_registros
# MAGIC     FROM workspace.gold.convenios_enriquecidos
# MAGIC )
# MAGIC SELECT
# MAGIC     g.tipo_referencia_ipca,
# MAGIC     COUNT(*) AS qtd_convenios,
# MAGIC     ROUND(COUNT(*) * 100.0 / NULLIF(MAX(t.total_registros), 0), 2) AS pct_cobertura,
# MAGIC     ROUND(AVG(g.ipca_mensal_pct), 4) AS ipca_medio_pct,
# MAGIC     ROUND(SUM(g.valor_global), 2) AS total_conveniado_brl,
# MAGIC     ROUND(SUM(g.valor_global_usd), 2) AS total_conveniado_usd
# MAGIC FROM workspace.gold.convenios_enriquecidos g
# MAGIC CROSS JOIN total t
# MAGIC GROUP BY g.tipo_referencia_ipca
# MAGIC ORDER BY qtd_convenios DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 8. Distribuição e Gargalos por Porte do Convênio (faixa_valor) e Situação
# MAGIC SELECT
# MAGIC     faixa_valor,
# MAGIC     situacao,
# MAGIC     COUNT(*) AS qtd_convenios,
# MAGIC     SUM(CASE WHEN flag_execucao_parada THEN 1 ELSE 0 END) AS qtd_parados,
# MAGIC     ROUND(SUM(valor_global), 2) AS valor_global_brl,
# MAGIC     ROUND(SUM(valor_liberado), 2) AS valor_liberado_brl,
# MAGIC     ROUND(SUM(valor_pendente_liberacao), 2) AS valor_pendente_brl,
# MAGIC     ROUND(SUM(valor_liberado) * 100.0 / NULLIF(SUM(valor_global), 0), 2) AS taxa_execucao_pct
# MAGIC FROM workspace.gold.convenios_enriquecidos
# MAGIC GROUP BY faixa_valor, situacao
# MAGIC ORDER BY
# MAGIC     CASE faixa_valor
# MAGIC         WHEN 'ESTRATEGICO' THEN 1
# MAGIC         WHEN 'GRANDE' THEN 2
# MAGIC         WHEN 'MEDIO' THEN 3
# MAGIC         ELSE 4
# MAGIC     END,
# MAGIC     valor_global_brl DESC;
