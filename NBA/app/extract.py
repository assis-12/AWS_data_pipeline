"""Extração de estatísticas de jogadores e times da NBA via stats.nba.com (nba_api)."""
import logging

from nba_api.stats.endpoints import leaguedashplayerstats, leaguestandingsv3
from requests.exceptions import ConnectionError, ReadTimeout, Timeout
from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

logger = logging.getLogger(__name__)

TIMEOUT_S = 30

# Colunas relevantes para o cálculo de MVP, por measure_type.
# Mantidas aqui como referência; o filtro efetivo de colunas fica na camada
# de transformação (staging/curated), não na extração raw.
BASE_STATS = ["PLAYER_ID", "PLAYER_NAME", "TEAM_ID", "TEAM_ABBREVIATION", "GP", "MIN", "PTS", "AST", "REB", "STL", "BLK"]
ADVANCED_STATS = ["PLAYER_ID", "PLAYER_NAME", "TEAM_ID", "TEAM_ABBREVIATION", "TS_PCT", "NET_RATING"]


@retry(
    reraise=True,
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    retry=retry_if_exception_type((ConnectionError, Timeout, ReadTimeout)),
)
def fetch_player_stats(
    season: str,
    season_type: str = "Regular Season",
    measure_type: str = "Base",
    per_mode: str = "PerGame",
) -> list[dict]:
    """
    Busca estatísticas de jogadores (season averages, atualizado pela NBA após cada jogo).

    season: ex. "2024-25"
    measure_type: "Base" (PTS, AST, REB, STL, BLK, ...) ou "Advanced" (TS_PCT, NET_RATING, ...)
    """
    logger.info("GET leaguedashplayerstats season=%s measure_type=%s", season, measure_type)

    resp = leaguedashplayerstats.LeagueDashPlayerStats(
        season=season,
        season_type_all_star=season_type,
        measure_type_detailed_defense=measure_type,
        per_mode_detailed=per_mode,
        timeout=TIMEOUT_S,
    )
    data = resp.get_normalized_dict()["LeagueDashPlayerStats"]

    if not data:
        raise ValueError(f"Payload vazio: player-stats season={season} measure_type={measure_type}")

    return data


@retry(
    reraise=True,
    stop=stop_after_attempt(5),
    wait=wait_exponential(multiplier=1, min=2, max=30),
    retry=retry_if_exception_type((ConnectionError, Timeout, ReadTimeout)),
)
def fetch_team_standings(season: str, season_type: str = "Regular Season") -> list[dict]:
    """Classificação das equipes, usada para obter a taxa de vitórias (WinPCT) do time do jogador."""
    logger.info("GET leaguestandingsv3 season=%s", season)

    resp = leaguestandingsv3.LeagueStandingsV3(
        season=season,
        season_type=season_type,
        timeout=TIMEOUT_S,
    )
    data = resp.get_normalized_dict()["Standings"]

    if not data:
        raise ValueError(f"Payload vazio: team-standings season={season}")

    return data