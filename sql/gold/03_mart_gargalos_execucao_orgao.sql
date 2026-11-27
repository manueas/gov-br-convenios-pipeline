WITH agregado_orgao AS (
    SELECT
        ano,
        mes,
        ano_mes,
        orgao_maximo,
        tipo_instrumento,
        situacao,
        COUNT(*) AS qtd_convenios,
        SUM(CASE WHEN flag_execucao_parada THEN 1 ELSE 0 END) AS qtd_convenios_parados,
        COUNT(DISTINCT sigla_uf) AS qtd_ufs_atendidas,
        CAST(ROUND(SUM(valor_global), 2) AS DECIMAL(18, 2)) AS valor_global_brl,
        CAST(ROUND(SUM(valor_liberado), 2) AS DECIMAL(18, 2)) AS valor_liberado_brl,
        CAST(ROUND(SUM(valor_pendente_liberacao), 2) AS DECIMAL(18, 2)) AS valor_pendente_liberacao_brl,
        CAST(ROUND(SUM(valor_contrapartida), 2) AS DECIMAL(18, 2)) AS valor_contrapartida_brl,
        CAST(ROUND(SUM(valor_global_usd), 2) AS DECIMAL(18, 2)) AS valor_global_usd,
        CAST(ROUND(SUM(erosao_inflacionaria_mensal_pendente_brl), 2) AS DECIMAL(18, 2)) AS erosao_inflacionaria_mensal_pendente_brl,
        CAST(ROUND(SUM(valor_liberado) * 100.0 / NULLIF(SUM(valor_global), 0), 2) AS DOUBLE) AS taxa_execucao_ponderada_pct,
        CAST(ROUND(AVG(duracao_vigencia_dias), 1) AS DOUBLE) AS duracao_media_vigencia_dias,
        CAST(ROUND(AVG(dias_desde_ultima_liberacao), 1) AS DOUBLE) AS media_dias_sem_liberacao
    FROM gold_convenios_enriquecidos
    GROUP BY ano, mes, ano_mes, orgao_maximo, tipo_instrumento, situacao
)
SELECT
    *,
    DENSE_RANK() OVER (
        PARTITION BY ano_mes
        ORDER BY valor_pendente_liberacao_brl DESC
    ) AS ranking_gargalo_pendente_no_mes
FROM agregado_orgao
