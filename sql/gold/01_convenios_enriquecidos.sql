WITH dim_mun AS (
    SELECT DISTINCT
        codigo_ibge_municipio,
        nome_municipio_ibge,
        sigla_uf
    FROM silver_ibge_localidades_pop
    WHERE codigo_ibge_municipio IS NOT NULL
),
dim_uf AS (
    SELECT DISTINCT
        sigla_uf,
        nome_uf,
        nome_regiao,
        populacao_uf
    FROM silver_ibge_localidades_pop
    WHERE sigla_uf IS NOT NULL
),
convenios_geo AS (
    SELECT
        c.*,
        COALESCE(c.sigla_uf, m.sigla_uf) AS sigla_uf_resolvida,
        COALESCE(m.nome_municipio_ibge, c.nome_municipio) AS nome_municipio_padronizado
    FROM silver_convenios c
    LEFT JOIN dim_mun m
        ON c.codigo_ibge_municipio = m.codigo_ibge_municipio
),
base_enriquecida AS (
    SELECT
        c.id_convenio,
        c.numero_convenio,
        c.objeto_convenio,
        c.situacao,
        c.tipo_instrumento,
        c.data_referencia,
        c.data_inicio_vigencia,
        c.data_fim_vigencia,
        c.data_publicacao,
        c.data_ultima_liberacao,
        c.ano,
        c.mes,
        c.ano_mes,
        c.orgao_maximo,
        c.orgao_vinculado,
        c.funcao_governo,
        c.nome_convenente,
        c.cnpj_convenente,
        c.codigo_ibge_municipio,
        c.nome_municipio_padronizado AS nome_municipio,
        c.sigla_uf_resolvida AS sigla_uf,
        COALESCE(u.nome_uf, 'NAO_INFORMADO') AS nome_uf,
        COALESCE(u.nome_regiao, 'NAO_INFORMADO') AS nome_regiao,
        u.populacao_uf,
        c.valor_global,
        c.valor_liberado,
        c.valor_contrapartida,
        c.valor_ultima_liberacao,
        CAST(c.valor_global + c.valor_contrapartida AS DECIMAL(18, 2)) AS valor_total_projeto,
        CASE
            WHEN c.valor_global >= c.valor_liberado
            THEN CAST(c.valor_global - c.valor_liberado AS DECIMAL(18, 2))
            ELSE CAST(0.00 AS DECIMAL(18, 2))
        END AS valor_pendente_liberacao,
        CASE
            WHEN c.valor_global > 0 THEN CAST(ROUND(c.valor_liberado / c.valor_global, 4) AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS taxa_execucao_financeira,
        CASE
            WHEN (c.valor_global + c.valor_contrapartida) > 0
            THEN CAST(ROUND(c.valor_contrapartida * 100.0 / (c.valor_global + c.valor_contrapartida), 2) AS DOUBLE)
            ELSE CAST(0.0 AS DOUBLE)
        END AS taxa_contrapartida_pct,
        CASE
            WHEN u.populacao_uf > 0 THEN CAST(ROUND(c.valor_global / u.populacao_uf, 6) AS DOUBLE)
            ELSE NULL
        END AS valor_per_capita_uf,
        CASE
            WHEN c.data_fim_vigencia IS NOT NULL AND c.data_inicio_vigencia IS NOT NULL
            THEN DATEDIFF(c.data_fim_vigencia, c.data_inicio_vigencia)
            ELSE NULL
        END AS duracao_vigencia_dias,
        CASE
            WHEN c.data_ultima_liberacao IS NOT NULL AND c.data_referencia IS NOT NULL
            THEN DATEDIFF(c.data_referencia, c.data_ultima_liberacao)
            ELSE NULL
        END AS dias_desde_ultima_liberacao,
        CASE
            WHEN c.situacao = 'EM EXECUÇÃO'
                 AND (
                     c.valor_liberado = 0
                     OR (
                         c.data_ultima_liberacao IS NOT NULL
                         AND c.data_referencia IS NOT NULL
                         AND DATEDIFF(c.data_referencia, c.data_ultima_liberacao) > 180
                     )
                 )
            THEN TRUE
            ELSE FALSE
        END AS flag_execucao_parada,
        CASE
            WHEN c.valor_global < 250000 THEN 'PEQUENO'
            WHEN c.valor_global < 1000000 THEN 'MEDIO'
            WHEN c.valor_global < 5000000 THEN 'GRANDE'
            ELSE 'ESTRATEGICO'
        END AS faixa_valor,
        COALESCE(ipca_uf.ipca_mensal_pct, ipca_br.ipca_mensal_pct) AS ipca_mensal_pct,
        CASE
            WHEN ipca_uf.ipca_mensal_pct IS NOT NULL THEN 'REGIONAL_UF'
            WHEN ipca_br.ipca_mensal_pct IS NOT NULL THEN 'NACIONAL_FALLBACK'
            ELSE 'INDISPONIVEL'
        END AS tipo_referencia_ipca,
        CASE
            WHEN COALESCE(ipca_uf.ipca_mensal_pct, ipca_br.ipca_mensal_pct) IS NOT NULL
            THEN CAST(
                ROUND(
                    (
                        CASE
                            WHEN c.valor_global >= c.valor_liberado
                            THEN c.valor_global - c.valor_liberado
                            ELSE CAST(0.00 AS DECIMAL(18, 2))
                        END
                    ) * (COALESCE(ipca_uf.ipca_mensal_pct, ipca_br.ipca_mensal_pct) / 100.0),
                    2
                ) AS DECIMAL(18, 2)
            )
            ELSE NULL
        END AS erosao_inflacionaria_mensal_pendente_brl,
        d.dolar_ptax_medio,
        CASE
            WHEN d.dolar_ptax_medio > 0 THEN CAST(ROUND(c.valor_global / d.dolar_ptax_medio, 2) AS DECIMAL(18, 2))
            ELSE NULL
        END AS valor_global_usd,
        CASE
            WHEN d.dolar_ptax_medio > 0 THEN CAST(ROUND(c.valor_liberado / d.dolar_ptax_medio, 2) AS DECIMAL(18, 2))
            ELSE NULL
        END AS valor_liberado_usd
    FROM convenios_geo c
    LEFT JOIN dim_uf u
        ON c.sigla_uf_resolvida = u.sigla_uf
    LEFT JOIN silver_ibge_ipca_regional ipca_uf
        ON c.ano_mes = ipca_uf.ano_mes AND c.sigla_uf_resolvida = ipca_uf.sigla_uf
    LEFT JOIN silver_ibge_ipca_regional ipca_br
        ON c.ano_mes = ipca_br.ano_mes AND ipca_br.sigla_uf = 'BR'
    LEFT JOIN silver_bcb_dolar_mensal d
        ON c.ano_mes = d.ano_mes
)
SELECT
    *,
    CASE
        WHEN cnpj_convenente IS NOT NULL
        THEN COUNT(*) OVER (PARTITION BY cnpj_convenente)
        ELSE NULL
    END AS qtd_convenios_convenente,
    CASE
        WHEN cnpj_convenente IS NOT NULL
        THEN ROUND(SUM(valor_global) OVER (PARTITION BY cnpj_convenente), 2)
        ELSE NULL
    END AS valor_total_convenente,
    DENSE_RANK() OVER (PARTITION BY sigla_uf ORDER BY valor_global DESC) AS ranking_valor_na_uf
FROM base_enriquecida
