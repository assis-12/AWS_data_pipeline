"""
Entrypoint da task ECS. Parâmetros injetados via `overrides.containerOverrides.command`
no EcsRunTaskOperator (ver airflow/dags/extract_raw_data.py).
"""
import argparse
import logging
import os
import sys

from extract import fetch_player_stats, fetch_team_standings
from load import build_s3_key, upload_raw

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("nba.main")

DATASETS = ("player-stats-base", "player-stats-advanced", "team-standings")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--season", required=True, help="ex: 2024-25")
    p.add_argument("--dataset", required=True, choices=DATASETS)
    p.add_argument("--season-type", default="Regular Season", help="Regular Season | Playoffs")
    p.add_argument("--per-mode", default="PerGame", help="Usado apenas para player-stats-*")
    p.add_argument("--execution-date", required=True, help="ds do Airflow (YYYY-MM-DD)")
    p.add_argument("--s3-bucket", required=True)
    p.add_argument("--s3-prefix", default="raw/nba")
    return p.parse_args()


def run(args: argparse.Namespace) -> None:
    if args.dataset == "player-stats-base":
        data = fetch_player_stats(
            season=args.season,
            season_type=args.season_type,
            measure_type="Base",
            per_mode=args.per_mode,
        )
    elif args.dataset == "player-stats-advanced":
        data = fetch_player_stats(
            season=args.season,
            season_type=args.season_type,
            measure_type="Advanced",
            per_mode=args.per_mode,
        )
    else:  # team-standings
        data = fetch_team_standings(season=args.season, season_type=args.season_type)

    key = build_s3_key(
        season=args.season,
        dataset=args.dataset,
        execution_date=args.execution_date,
        prefix=args.s3_prefix,
    )
    upload_raw(data=data, bucket=args.s3_bucket, key=key)


def main() -> int:
    args = parse_args()
    try:
        run(args)
    except Exception:
        logger.exception("Falha na execução da task (dataset=%s season=%s)", args.dataset, args.season)
        return 1  # exit code != 0 -> ECS task FAILED -> EcsRunTaskOperator lança AirflowException
    return 0


if __name__ == "__main__":
    sys.exit(main())