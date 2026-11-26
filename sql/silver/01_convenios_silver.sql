WITH base AS (
    SELECT
        CAST(id AS BIGINT) AS id_convenio,
        TRIM(CAST(dimConvenio.numero AS STRING)) AS numero_convenio,
        COALESCE(TRIM(CAST(dimConvenio.objeto AS STRING)), 'NAO_INFORMADO') AS objeto_convenio,
        COALESCE(TRIM(CAST(situacao AS STRING)), 'DESCONHECIDA') AS situacao,
        COALESCE(
            TO_DATE(dataInicioVigencia, 'yyyy-MM-dd'),
            TO_DATE(dataInicioVigencia, 'dd/MM/yyyy')
        ) AS data_inicio_vigencia,
        COALESCE(
            TO_DATE(dataFinalVigencia, 'yyyy-MM-dd'),
            TO_DATE(dataFinalVigencia, 'dd/MM/yyyy')
        ) AS data_fim_vigencia,
        COALESCE(
            TO_DATE(dataPublicacao, 'yyyy-MM-dd'),
            TO_DATE(dataPublicacao, 'dd/MM/yyyy')
        ) AS data_publicacao,
        COALESCE(CAST(valor AS DECIMAL(18, 2)), CAST(0.00 AS DECIMAL(18, 2))) AS valor_global,
        COALESCE(CAST(valorLiberado AS DECIMAL(18, 2)), CAST(0.00 AS DECIMAL(18, 2))) AS valor_liberado,
        COALESCE(TRIM(unidadeGestora.orgaoMaximo.nome), 'NAO_INFORMADO') AS orgao_maximo,
        COALESCE(TRIM(unidadeGestora.orgaoVinculado.nome), 'NAO_INFORMADO') AS orgao_vinculado,
        COALESCE(TRIM(subfuncao.funcao.descricaoFuncao), 'NAO_INFORMADO') AS funcao_governo,
        COALESCE(TRIM(convenente.nome), 'NAO_INFORMADO') AS nome_convenente,
        COALESCE(
            REGEXP_REPLACE(CAST(convenente.cnpjFormatado AS STRING), '[^0-9]', ''),
            '00000000000000'
        ) AS cnpj_convenente,
        CAST(municipioConvenente.codigoIBGE AS STRING) AS codigo_ibge_municipio,
        UPPER(
            TRIM(
                CASE
                    WHEN LENGTH(TRIM(COALESCE(municipioConvenente.uf.nome, ''))) = 2
                        THEN municipioConvenente.uf.nome
                    WHEN LENGTH(TRIM(COALESCE(municipioConvenente.uf.sigla, ''))) = 2
                        THEN municipioConvenente.uf.sigla
                    ELSE 'ND'
                END
            )
        ) AS sigla_uf,
        TRIM(COALESCE(municipioConvenente.nomeIBGE, 'NAO_INFORMADO')) AS nome_municipio
    FROM raw_convenios
    WHERE id IS NOT NULL
),
deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY id_convenio
            ORDER BY data_publicacao DESC, valor_liberado DESC
        ) AS rn
    FROM base
)
SELECT
    id_convenio,
    numero_convenio,
    objeto_convenio,
    situacao,
    data_inicio_vigencia,
    data_fim_vigencia,
    data_publicacao,
    YEAR(COALESCE(data_inicio_vigencia, data_publicacao)) AS ano,
    MONTH(COALESCE(data_inicio_vigencia, data_publicacao)) AS mes,
    DATE_FORMAT(COALESCE(data_inicio_vigencia, data_publicacao), 'yyyyMM') AS ano_mes,
    valor_global,
    valor_liberado,
    orgao_maximo,
    orgao_vinculado,
    funcao_governo,
    nome_convenente,
    cnpj_convenente,
    codigo_ibge_municipio,
    sigla_uf,
    nome_municipio
FROM deduplicated
WHERE rn = 1
