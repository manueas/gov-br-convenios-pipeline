WITH agregado_uf_mes AS (
    SELECT
        ano,
        mes,
        ano_mes,
        nome_regiao,
        sigla_uf,
        nome_uf,
        MAX(populacao_uf) AS populacao_uf,
        COUNT(*) AS qtd_convenios,
        COUNT(DISTINCT cnpj_convenente) AS qtd_convenentes_unicos,
        SUM(CASE WHEN flag_execucao_parada THEN 1 ELSE 0 END) AS qtd_convenios_parados,
        CAST(ROUND(SUM(valor_global), 2) AS DECIMAL(18, 2)) AS valor_global_brl,
        CAST(ROUND(SUM(valor_liberado), 2) AS DECIMAL(18, 2)) AS valor_liberado_brl,
        CAST(ROUND(SUM(valor_pendente_liberacao), 2) AS DECIMAL(18, 2)) AS valor_pendente_brl,
        CAST(ROUND(SUM(valor_contrapartida), 2) AS DECIMAL(18, 2)) AS valor_contrapartida_brl,
        CAST(ROUND(SUM(valor_total_projeto), 2) AS DECIMAL(18, 2)) AS valor_total_projeto_brl,
        CAST(ROUND(SUM(valor_liberado) * 100.0 / NULLIF(SUM(valor_global), 0), 2) AS DOUBLE) AS taxa_execucao_ponderada_pct,
        CAST(
            ROUND(
                SUM(valor_contrapartida) * 100.0 / NULLIF(SUM(valor_total_projeto), 0),
                2
            ) AS DOUBLE
        ) AS taxa_contrapartida_ponderada_pct,
        CASE
            WHEN MAX(populacao_uf) > 0
            THEN CAST(ROUND(SUM(valor_global) / MAX(populacao_uf), 4) AS DOUBLE)
            ELSE NULL
        END AS valor_per_capita_brl,
        CAST(ROUND(AVG(dolar_ptax_medio), 4) AS DECIMAL(10, 4)) AS dolar_ptax_medio,
        CAST(ROUND(SUM(valor_global_usd), 2) AS DECIMAL(18, 2)) AS valor_global_usd,
        CAST(ROUND(SUM(valor_liberado_usd), 2) AS DECIMAL(18, 2)) AS valor_liberado_usd,
        MAX(tipo_referencia_ipca) AS tipo_referencia_ipca,
        CAST(ROUND(AVG(ipca_mensal_pct), 4) AS DOUBLE) AS ipca_mensal_pct,
        CAST(ROUND(SUM(erosao_inflacionaria_mensal_pendente_brl), 2) AS DECIMAL(18, 2)) AS erosao_inflacionaria_mensal_pendente_brl
    FROM gold_convenios_enriquecidos
    WHERE sigla_uf IS NOT NULL
    GROUP BY ano, mes, ano_mes, nome_regiao, sigla_uf, nome_uf
)
SELECT
    *,
    DENSE_RANK() OVER (
        PARTITION BY ano_mes
        ORDER BY valor_per_capita_brl DESC NULLS LAST
    ) AS ranking_per_capita_no_mes
FROM agregado_uf_mes
