WITH cotacoes_diarias AS (
    SELECT
        TO_DATE(data, 'dd/MM/yyyy') AS data_cotacao,
        CAST(REPLACE(CAST(valor AS STRING), ',', '.') AS DECIMAL(10, 4)) AS valor_ptax
    FROM raw_bcb_dolar
    WHERE data IS NOT NULL AND valor IS NOT NULL
)
SELECT
    DATE_FORMAT(data_cotacao, 'yyyyMM') AS ano_mes,
    ROUND(AVG(valor_ptax), 4) AS dolar_ptax_medio,
    MIN(valor_ptax) AS dolar_ptax_min,
    MAX(valor_ptax) AS dolar_ptax_max,
    COUNT(*) AS qtd_dias_uteis_cotacao
FROM cotacoes_diarias
WHERE data_cotacao IS NOT NULL
  AND valor_ptax IS NOT NULL
  AND valor_ptax > 0
GROUP BY DATE_FORMAT(data_cotacao, 'yyyyMM')
