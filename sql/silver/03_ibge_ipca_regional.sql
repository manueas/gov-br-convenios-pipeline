WITH ipca_exploded AS (
    SELECT
        ser.localidade.nivel.id AS nivel_geografico,
        ser.localidade.nome AS nome_localidade,
        ano_mes,
        CAST(NULLIF(NULLIF(ipca_str, '...'), '-') AS DOUBLE) AS ipca_mensal_pct
    FROM raw_ibge_ipca
    LATERAL VIEW EXPLODE(resultados) r AS res
    LATERAL VIEW EXPLODE(res.series) s AS ser
    LATERAL VIEW EXPLODE(
        FROM_JSON(TO_JSON(ser.serie), 'MAP<STRING, STRING>')
    ) p AS ano_mes, ipca_str
),
ipca_mapeado AS (
    SELECT
        ano_mes,
        CASE
            WHEN nivel_geografico = 'N1' THEN 'BR'
            ELSE UPPER(REGEXP_EXTRACT(nome_localidade, '-\\s*([A-Za-z]{2})$', 1))
        END AS sigla_uf,
        ipca_mensal_pct
    FROM ipca_exploded
    WHERE ipca_mensal_pct IS NOT NULL
)
SELECT
    ano_mes,
    sigla_uf,
    ROUND(AVG(ipca_mensal_pct), 4) AS ipca_mensal_pct
FROM ipca_mapeado
WHERE sigla_uf <> ''
GROUP BY ano_mes, sigla_uf
