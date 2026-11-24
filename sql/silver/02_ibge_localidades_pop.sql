WITH localidades_flat AS (
    SELECT
        CAST(id AS STRING) AS codigo_ibge_municipio,
        TRIM(nome) AS nome_municipio_ibge,
        CAST(microrregiao.mesorregiao.UF.id AS STRING) AS codigo_uf,
        UPPER(TRIM(microrregiao.mesorregiao.UF.sigla)) AS sigla_uf,
        TRIM(microrregiao.mesorregiao.UF.nome) AS nome_uf,
        TRIM(microrregiao.mesorregiao.UF.regiao.nome) AS nome_regiao
    FROM raw_ibge_localidades
),
populacao_exploded AS (
    SELECT
        CAST(ser.localidade.id AS STRING) AS codigo_uf,
        CAST(
            ELEMENT_AT(
                FROM_JSON(TO_JSON(ser.serie), 'MAP<STRING, STRING>'),
                '2022'
            ) AS BIGINT
        ) AS populacao_uf
    FROM raw_ibge_populacao
    LATERAL VIEW EXPLODE(resultados) r AS res
    LATERAL VIEW EXPLODE(res.series) s AS ser
)
SELECT DISTINCT
    l.codigo_ibge_municipio,
    l.nome_municipio_ibge,
    l.codigo_uf,
    l.sigla_uf,
    l.nome_uf,
    l.nome_regiao,
    COALESCE(p.populacao_uf, 0) AS populacao_uf
FROM localidades_flat l
LEFT JOIN populacao_exploded p
    ON l.codigo_uf = p.codigo_uf
