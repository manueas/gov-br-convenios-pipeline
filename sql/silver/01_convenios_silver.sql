WITH base AS (
    SELECT
        CAST(id AS BIGINT) AS id_convenio,
        NULLIF(TRIM(CAST(dimConvenio.numero AS STRING)), '') AS numero_convenio,
        COALESCE(NULLIF(TRIM(CAST(dimConvenio.objeto AS STRING)), ''), 'NAO_INFORMADO') AS objeto_convenio,
        COALESCE(NULLIF(TRIM(CAST(situacao AS STRING)), ''), 'DESCONHECIDA') AS situacao,
        COALESCE(NULLIF(TRIM(CAST(tipoInstrumento.descricao AS STRING)), ''), 'NAO_INFORMADO') AS tipo_instrumento,
        COALESCE(
            TO_DATE(dataReferencia, 'yyyy-MM-dd'),
            TO_DATE(dataReferencia, 'dd/MM/yyyy')
        ) AS data_referencia,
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
        COALESCE(
            TO_DATE(dataUltimaLiberacao, 'yyyy-MM-dd'),
            TO_DATE(dataUltimaLiberacao, 'dd/MM/yyyy')
        ) AS data_ultima_liberacao,
        CAST(valor AS DECIMAL(18, 2)) AS valor_global,
        COALESCE(CAST(valorLiberado AS DECIMAL(18, 2)), CAST(0.00 AS DECIMAL(18, 2))) AS valor_liberado,
        COALESCE(CAST(valorContrapartida AS DECIMAL(18, 2)), CAST(0.00 AS DECIMAL(18, 2))) AS valor_contrapartida,
        COALESCE(CAST(valorDaUltimaLiberacao AS DECIMAL(18, 2)), CAST(0.00 AS DECIMAL(18, 2))) AS valor_ultima_liberacao,
        COALESCE(NULLIF(TRIM(unidadeGestora.orgaoMaximo.nome), ''), 'NAO_INFORMADO') AS orgao_maximo,
        COALESCE(NULLIF(TRIM(unidadeGestora.orgaoVinculado.nome), ''), 'NAO_INFORMADO') AS orgao_vinculado,
        COALESCE(NULLIF(TRIM(subfuncao.funcao.descricaoFuncao), ''), 'NAO_INFORMADO') AS funcao_governo,
        COALESCE(NULLIF(TRIM(convenente.nome), ''), 'NAO_INFORMADO') AS nome_convenente,
        NULLIF(
            REGEXP_REPLACE(CAST(convenente.cnpjFormatado AS STRING), '[^0-9]', ''),
            ''
        ) AS cnpj_convenente,
        NULLIF(TRIM(CAST(municipioConvenente.codigoIBGE AS STRING)), '') AS codigo_ibge_municipio,
        CASE
            WHEN LENGTH(TRIM(COALESCE(municipioConvenente.uf.nome, ''))) = 2
                THEN UPPER(TRIM(municipioConvenente.uf.nome))
            WHEN LENGTH(TRIM(COALESCE(municipioConvenente.uf.sigla, ''))) = 2
                THEN UPPER(TRIM(municipioConvenente.uf.sigla))
            ELSE NULL
        END AS sigla_uf,
        COALESCE(NULLIF(TRIM(municipioConvenente.nomeIBGE), ''), 'NAO_INFORMADO') AS nome_municipio
    FROM raw_convenios
    WHERE id IS NOT NULL
),
deduplicated AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY id_convenio
            ORDER BY
                data_referencia DESC NULLS LAST,
                data_publicacao DESC NULLS LAST,
                valor_liberado DESC NULLS LAST,
                valor_global DESC NULLS LAST
        ) AS rn
    FROM base
)
SELECT
    id_convenio,
    numero_convenio,
    objeto_convenio,
    situacao,
    tipo_instrumento,
    data_referencia,
    data_inicio_vigencia,
    data_fim_vigencia,
    data_publicacao,
    data_ultima_liberacao,
    YEAR(COALESCE(data_referencia, data_inicio_vigencia, data_publicacao)) AS ano,
    MONTH(COALESCE(data_referencia, data_inicio_vigencia, data_publicacao)) AS mes,
    DATE_FORMAT(COALESCE(data_referencia, data_inicio_vigencia, data_publicacao), 'yyyyMM') AS ano_mes,
    valor_global,
    valor_liberado,
    valor_contrapartida,
    valor_ultima_liberacao,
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
