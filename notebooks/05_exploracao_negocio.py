# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Exploração de Negócio (Camada Gold)
# MAGIC Consultas analíticas respondendo às perguntas de negócio do projeto.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 1. Equidade Regional (Valor Global e Per Capita por Região/UF)
# MAGIC SELECT
# MAGIC     nome_regiao,
# MAGIC     sigla_uf,
# MAGIC     COUNT(*) AS qtd_convenios,
# MAGIC     ROUND(SUM(valor_global), 2) AS total_conveniado_brl,
# MAGIC     ROUND(SUM(valor_liberado), 2) AS total_liberado_brl,
# MAGIC     ROUND(AVG(taxa_execucao_financeira) * 100, 2) AS taxa_execucao_media_pct,
# MAGIC     ROUND(SUM(valor_global) / MAX(populacao_uf), 2) AS valor_per_capita_brl
# MAGIC FROM workspace.gold.convenios_enriquecidos
# MAGIC WHERE populacao_uf > 0
# MAGIC GROUP BY nome_regiao, sigla_uf
# MAGIC ORDER BY valor_per_capita_brl DESC;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 2. Cobertura do Fallback Estatístico de IPCA (Regional vs Nacional)
# MAGIC SELECT
# MAGIC     tipo_referencia_ipca,
# MAGIC     COUNT(*) AS qtd_convenios,
# MAGIC     ROUND(AVG(ipca_mensal_pct), 4) AS ipca_medio_pct,
# MAGIC     ROUND(SUM(valor_global_usd), 2) AS total_conveniado_usd
# MAGIC FROM workspace.gold.convenios_enriquecidos
# MAGIC GROUP BY tipo_referencia_ipca;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- 3. Top 10 Convenentes por Concentração de Recursos (Window Functions)
# MAGIC SELECT DISTINCT
# MAGIC     nome_convenente,
# MAGIC     sigla_uf,
# MAGIC     qtd_convenios_convenente,
# MAGIC     valor_total_convenente
# MAGIC FROM workspace.gold.convenios_enriquecidos
# MAGIC ORDER BY valor_total_convenente DESC
# MAGIC LIMIT 10;
