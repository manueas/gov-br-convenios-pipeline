"""Testes de integração leve (PySpark local) para os scripts SQL Silver e Gold."""

import json
import pytest
from pyspark.sql import SparkSession

from src.core.spark_factory import SparkSessionFactory
from src.transformers.sql_runner import SQLTransformer


@pytest.fixture(scope="module")
def spark() -> SparkSession:
    had_active = SparkSession.getActiveSession() is not None
    session = SparkSessionFactory.get_or_create(
        app_name="test-sql-transformations",
        execution_env="local",
    )
    yield session
    if not had_active:
        session.stop()


def test_silver_and_gold_sql_pipeline(spark: SparkSession) -> None:
    transformer = SQLTransformer(spark=spark, sql_base_dir="sql")

    raw_convenios = [
        {
            "id": 1001,
            "dimConvenio": {"numero": "90001/2025", "objeto": "Pavimentação"},
            "situacao": "Em execução",
            "dataReferencia": "2025-01-31",
            "dataInicioVigencia": "2023-06-10",
            "dataFinalVigencia": "2025-07-10",
            "dataPublicacao": "2023-06-12",
            "valor": 1000000.0,
            "valorLiberado": 500000.0,
            "unidadeGestora": {
                "orgaoVinculado": {"nome": "Secretaria Nacional"},
                "orgaoMaximo": {"nome": "Ministério das Cidades"},
            },
            "subfuncao": {"funcao": {"descricaoFuncao": "Urbanismo"}},
            "convenente": {"nome": "Prefeitura de Fortaleza", "cnpjFormatado": "07.954.605/0001-60"},
            "municipioConvenente": {
                "codigoIBGE": "2304400",
                "nomeIBGE": "FORTALEZA",
                "uf": {"sigla": "CEARÁ", "nome": "CE"},
            },
        },
        {
            "id": 1001,
            "dimConvenio": {"numero": "90001/2025", "objeto": "Pavimentação (duplicado antigo)"},
            "situacao": "Em execução",
            "dataReferencia": "2025-01-15",
            "dataInicioVigencia": "2023-06-10",
            "dataFinalVigencia": "2025-07-10",
            "dataPublicacao": "2023-06-11",
            "valor": 1000000.0,
            "valorLiberado": 200000.0,
            "unidadeGestora": {
                "orgaoVinculado": {"nome": "Secretaria Nacional"},
                "orgaoMaximo": {"nome": "Ministério das Cidades"},
            },
            "subfuncao": {"funcao": {"descricaoFuncao": "Urbanismo"}},
            "convenente": {"nome": "Prefeitura de Fortaleza", "cnpjFormatado": "07.954.605/0001-60"},
            "municipioConvenente": {
                "codigoIBGE": "2304400",
                "nomeIBGE": "FORTALEZA",
                "uf": {"sigla": "CEARÁ", "nome": "CE"},
            },
        },
        {
            "id": 1002,
            "dimConvenio": {"numero": "90002/2025", "objeto": "   "},
            "situacao": "Em execução",
            "dataReferencia": "2025-01-31",
            "dataInicioVigencia": "15/01/2024",
            "dataFinalVigencia": "15/01/2026",
            "dataPublicacao": "16/01/2024",
            "valor": 2000000.0,
            "valorLiberado": 1000000.0,
            "unidadeGestora": {
                "orgaoVinculado": {"nome": "Fundo Nacional de Saúde"},
                "orgaoMaximo": {"nome": "Ministério da Saúde"},
            },
            "subfuncao": {"funcao": {"descricaoFuncao": "Saúde"}},
            "convenente": {"nome": "Estado do Tocantins", "cnpjFormatado": ""},
            "municipioConvenente": {
                "codigoIBGE": "1721000",
                "nomeIBGE": "PALMAS",
                "uf": {"sigla": "TOCANTINS", "nome": "TO"},
            },
        },
    ]

    raw_localidades = [
        {
            "id": 2304400,
            "nome": "Fortaleza",
            "microrregiao": {
                "mesorregiao": {
                    "UF": {"id": 23, "sigla": "CE", "nome": "Ceará", "regiao": {"nome": "Nordeste"}}
                }
            },
        },
        {
            "id": 1721000,
            "nome": "Palmas",
            "microrregiao": {
                "mesorregiao": {
                    "UF": {"id": 17, "sigla": "TO", "nome": "Tocantins", "regiao": {"nome": "Norte"}}
                }
            },
        },
    ]

    raw_populacao = [
        {
            "id": "93",
            "resultados": [
                {
                    "series": [
                        {"localidade": {"id": "23", "nome": "Ceará"}, "serie": {"2022": "8794957"}},
                        {"localidade": {"id": "17", "nome": "Tocantins"}, "serie": {"2022": "1511460"}},
                    ]
                }
            ],
        }
    ]

    raw_ipca = [
        {
            "id": "63",
            "resultados": [
                {
                    "series": [
                        {
                            "localidade": {"id": "1", "nivel": {"id": "N1"}, "nome": "Brasil"},
                            "serie": {"202501": "0.16"},
                        },
                        {
                            "localidade": {"id": "2301", "nivel": {"id": "N7"}, "nome": "Fortaleza - CE"},
                            "serie": {"202501": "0.25"},
                        },
                    ]
                }
            ],
        }
    ]

    raw_dolar = [
        {"data": "02/01/2025", "valor": "6.0000"},
        {"data": "10/01/2025", "valor": "6.0000"},
        {"data": "data_invalida", "valor": "abc"},
    ]

    def to_df(records: list[dict]) -> object:
        rdd = spark.sparkContext.parallelize([json.dumps(r) for r in records])
        return spark.read.json(rdd)

    transformer.register_views(
        {
            "raw_convenios": to_df(raw_convenios),
            "raw_ibge_localidades": to_df(raw_localidades),
            "raw_ibge_populacao": to_df(raw_populacao),
            "raw_ibge_ipca": to_df(raw_ipca),
            "raw_bcb_dolar": to_df(raw_dolar),
        }
    )

    silver_conv = transformer.run_sql_file("silver/01_convenios_silver.sql")
    silver_ibge = transformer.run_sql_file("silver/02_ibge_localidades_pop.sql")
    silver_ipca = transformer.run_sql_file("silver/03_ibge_ipca_regional.sql")
    silver_dolar = transformer.run_sql_file("silver/04_bcb_dolar_mensal.sql")

    assert silver_dolar.count() == 1  # registro BCB malformado deve ser descartado

    transformer.register_views(
        {
            "silver_convenios": silver_conv,
            "silver_ibge_localidades_pop": silver_ibge,
            "silver_ibge_ipca_regional": silver_ipca,
            "silver_bcb_dolar_mensal": silver_dolar,
        }
    )

    gold_df = transformer.run_sql_file("gold/01_convenios_enriquecidos.sql")
    rows = {row["id_convenio"]: row.asDict() for row in gold_df.collect()}

    assert len(rows) == 2
    # Alinhamento temporal por dataReferencia (2025-01) mesmo com vigência iniciada em 2023
    assert rows[1001]["ano"] == 2025
    assert rows[1001]["mes"] == 1
    assert rows[1001]["ano_mes"] == "202501"
    assert rows[1001]["nome_municipio"] == "Fortaleza"
    assert rows[1001]["tipo_referencia_ipca"] == "REGIONAL_UF"
    assert rows[1001]["ipca_mensal_pct"] == pytest.approx(0.25)
    assert rows[1001]["taxa_execucao_financeira"] == pytest.approx(0.5)
    assert float(rows[1001]["valor_global_usd"]) == pytest.approx(166666.67, rel=1e-2)
    assert rows[1001]["qtd_convenios_convenente"] == 1

    # String em branco tratada via NULLIF(TRIM(...), '') e CNPJ ausente não aglutinado em window function
    assert rows[1002]["objeto_convenio"] == "NAO_INFORMADO"
    assert rows[1002]["cnpj_convenente"] is None
    assert rows[1002]["qtd_convenios_convenente"] is None
    assert rows[1002]["tipo_referencia_ipca"] == "NACIONAL_FALLBACK"
    assert rows[1002]["ipca_mensal_pct"] == pytest.approx(0.16)
    assert rows[1002]["nome_regiao"] == "Norte"
