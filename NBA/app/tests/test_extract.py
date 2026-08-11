"""
Testes unitários para extract.py.

Mockam a classe do nba_api (LeagueDashPlayerStats / LeagueStandingsV3) -- não fazem
nenhuma chamada de rede real. O objetivo é validar:
  1. o "shape" dos dados retornados no caminho feliz;
  2. os parâmetros que mandamos pra API (season, measure_type, etc.);
  3. o erro explícito quando o payload vem vazio;
  4. o retry automático (tenacity) em falha de conexão.
"""
import time

import pytest
from requests.exceptions import ConnectionError as RequestsConnectionError

from extract import fetch_player_stats, fetch_team_standings


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    """
    Remove o delay real do backoff exponencial do tenacity (wait_exponential min=2s).
    Sem isso, os testes de retry (5 tentativas) levariam ~1min pra rodar.
    """
    monkeypatch.setattr(time, "sleep", lambda seconds: None)


class FakeStatsResponse:
    """Simula o objeto retornado pelos endpoints do nba_api (tem .get_normalized_dict())."""

    def __init__(self, payload: dict):
        self._payload = payload

    def get_normalized_dict(self) -> dict:
        return self._payload


# ---------------------------------------------------------------------------
# fetch_player_stats
# ---------------------------------------------------------------------------

def test_fetch_player_stats_retorna_dados_no_caminho_feliz(mocker):
    fake_rows = [
        {"PLAYER_ID": 1, "PLAYER_NAME": "Jogador A", "PTS": 28.4, "AST": 7.1, "REB": 5.3},
        {"PLAYER_ID": 2, "PLAYER_NAME": "Jogador B", "PTS": 24.9, "AST": 9.8, "REB": 4.0},
    ]
    mock_cls = mocker.patch("extract.leaguedashplayerstats.LeagueDashPlayerStats")
    mock_cls.return_value = FakeStatsResponse({"LeagueDashPlayerStats": fake_rows})

    result = fetch_player_stats(season="2024-25", measure_type="Base")

    assert result == fake_rows


def test_fetch_player_stats_propaga_parametros_corretos_para_a_api(mocker):
    mock_cls = mocker.patch("extract.leaguedashplayerstats.LeagueDashPlayerStats")
    mock_cls.return_value = FakeStatsResponse({"LeagueDashPlayerStats": [{"PLAYER_ID": 1}]})

    fetch_player_stats(
        season="2024-25",
        season_type="Playoffs",
        measure_type="Advanced",
        per_mode="Totals",
    )

    _, kwargs = mock_cls.call_args
    assert kwargs["season"] == "2024-25"
    assert kwargs["season_type_all_star"] == "Playoffs"
    assert kwargs["measure_type_detailed_defense"] == "Advanced"
    assert kwargs["per_mode_detailed"] == "Totals"


def test_fetch_player_stats_levanta_erro_quando_payload_vazio(mocker):
    mock_cls = mocker.patch("extract.leaguedashplayerstats.LeagueDashPlayerStats")
    mock_cls.return_value = FakeStatsResponse({"LeagueDashPlayerStats": []})

    with pytest.raises(ValueError, match="Payload vazio"):
        fetch_player_stats(season="2024-25")


def test_fetch_player_stats_tenta_de_novo_apos_erro_de_conexao_e_depois_funciona(mocker):
    """1ª chamada falha com erro de conexão, 2ª tem sucesso -> retry do tenacity age."""
    fake_rows = [{"PLAYER_ID": 1, "PTS": 30.0}]
    mock_cls = mocker.patch("extract.leaguedashplayerstats.LeagueDashPlayerStats")
    mock_cls.side_effect = [
        RequestsConnectionError("falha de rede simulada"),
        FakeStatsResponse({"LeagueDashPlayerStats": fake_rows}),
    ]

    result = fetch_player_stats(season="2024-25")

    assert result == fake_rows
    assert mock_cls.call_count == 2


def test_fetch_player_stats_esgota_tentativas_e_relanca_o_erro(mocker):
    """Erro de conexão persistente -> depois de 5 tentativas (stop_after_attempt), relança."""
    mock_cls = mocker.patch("extract.leaguedashplayerstats.LeagueDashPlayerStats")
    mock_cls.side_effect = RequestsConnectionError("falha de rede simulada")

    with pytest.raises(RequestsConnectionError):
        fetch_player_stats(season="2024-25")

    assert mock_cls.call_count == 5


# ---------------------------------------------------------------------------
# fetch_team_standings
# ---------------------------------------------------------------------------

def test_fetch_team_standings_retorna_dados_no_caminho_feliz(mocker):
    fake_rows = [{"TeamID": 1610612747, "TeamName": "Lakers", "WinPCT": 0.65}]
    mock_cls = mocker.patch("extract.leaguestandingsv3.LeagueStandingsV3")
    mock_cls.return_value = FakeStatsResponse({"Standings": fake_rows})

    result = fetch_team_standings(season="2024-25")

    assert result == fake_rows


def test_fetch_team_standings_levanta_erro_quando_payload_vazio(mocker):
    mock_cls = mocker.patch("extract.leaguestandingsv3.LeagueStandingsV3")
    mock_cls.return_value = FakeStatsResponse({"Standings": []})

    with pytest.raises(ValueError, match="Payload vazio"):
        fetch_team_standings(season="2024-25")
