"""Testes unitários para os extratores (com ResilientHTTPClient mockado)."""

from unittest.mock import MagicMock

import pytest

from src.core.exceptions import APIRequestError
from src.extractors.bcb_extractor import BCBDolarExtractor
from src.extractors.ibge_extractor import IBGEExtractor
from src.extractors.transparencia_extractor import TransparenciaConveniosExtractor


def test_transparencia_build_monthly_windows() -> None:
    windows = TransparenciaConveniosExtractor.build_monthly_windows(
        "01/01/2025", "31/03/2025"
    )
    assert windows == [
        ("01/01/2025", "31/01/2025"),
        ("01/02/2025", "28/02/2025"),
        ("01/03/2025", "31/03/2025"),
    ]


def test_transparencia_extractor_paginates_and_stops_on_empty() -> None:
    mock_client = MagicMock()
    mock_client.get_json.side_effect = [
        [{"id": 1}, {"id": 2}],
        [{"id": 3}],
        [],
    ]

    extractor = TransparenciaConveniosExtractor(
        http_client=mock_client,
        api_key="token_teste",
        data_inicio="01/01/2025",
        data_fim="31/01/2025",
        max_pages=5,
    )
    result = extractor.extract()

    assert len(result) == 3
    assert mock_client.get_json.call_count == 3
    first_call_kwargs = mock_client.get_json.call_args_list[0].kwargs
    assert first_call_kwargs["headers"]["chave-api-dados"] == "token_teste"
    assert first_call_kwargs["params"]["pagina"] == 1


def test_ibge_build_year_month_periods() -> None:
    periods = IBGEExtractor.build_year_month_periods("01/11/2024", "15/02/2025")
    assert periods == ["202411", "202412", "202501", "202502"]


def test_ibge_extractor_returns_all_datasets() -> None:
    mock_client = MagicMock()
    mock_client.get_json.side_effect = [
        [{"id": 2304400, "nome": "Fortaleza"}],
        [{"id": "93", "resultados": []}],
        [{"id": "63", "resultados": []}],
    ]

    extractor = IBGEExtractor(
        http_client=mock_client,
        data_inicio="01/01/2025",
        data_fim="31/03/2025",
    )
    result = extractor.extract()

    assert set(result.keys()) == {"localidades", "populacao_uf", "ipca_regional"}
    assert mock_client.get_json.call_count == 3


def test_bcb_dolar_extractor_passes_period_params() -> None:
    mock_client = MagicMock()
    mock_client.get_json.return_value = [{"data": "02/01/2025", "valor": "6.1850"}]

    extractor = BCBDolarExtractor(
        http_client=mock_client,
        data_inicio="01/01/2025",
        data_fim="31/03/2025",
    )
    result = extractor.extract()

    assert len(result) == 1
    kwargs = mock_client.get_json.call_args.kwargs
    assert kwargs["params"]["formato"] == "json"
    assert kwargs["params"]["dataInicial"] == "01/01/2025"
    assert kwargs["params"]["dataFinal"] == "31/03/2025"


def test_bcb_dolar_extractor_rejects_non_list_payload() -> None:
    mock_client = MagicMock()
    mock_client.get_json.return_value = {"erro": "parametro invalido"}

    extractor = BCBDolarExtractor(
        http_client=mock_client,
        data_inicio="01/01/2025",
        data_fim="31/03/2025",
    )
    with pytest.raises(APIRequestError):
        extractor.extract()


def test_transparencia_build_monthly_windows_rejects_inverted_range() -> None:
    with pytest.raises(ValueError):
        TransparenciaConveniosExtractor.build_monthly_windows("31/03/2025", "01/01/2025")


def test_ibge_ipca_chunks_periods_over_12_months() -> None:
    mock_client = MagicMock()
    mock_client.get_json.return_value = [{"id": "63", "resultados": []}]

    extractor = IBGEExtractor(
        http_client=mock_client,
        data_inicio="01/01/2024",
        data_fim="31/03/2025",
    )
    result = extractor.extract_ipca_regional()

    assert mock_client.get_json.call_count == 2
    assert len(result) == 2

