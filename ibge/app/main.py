"""
Entrypoint da task ECS. Parâmetros injetados via `overrides.containerOverrides.command`
no EcsRunTaskOperator (ver airflow/dags/extract_raw_data.py).
"""
import argparse
import logging
import os
import sys

from extract import fetch_agregado
from load import build_s3_key, upload_raw

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(name)s %(message)s",
)
logger = logging.getLogger("ibge.main")


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser()
    p.add_argument("--agregado-id", required=True)
    p.add_argument("--variaveis", required=True, help="CSV, ex: 93,94")
    p.add_argument("--periodo", required=True, help="ex: 2023 ou 2020-2023")
    p.add_argument("--localidades-nivel", default="N1")
    p.add_argument("--localidades-ids", default="all")
    p.add_argument("--execution-date", required=True, help="ds do Airflow (YYYY-MM-DD)")
    p.add_argument("--s3-bucket", required=True)
    p.add_argument("--s3-prefix", default="raw/ibge/sidra")
    return p.parse_args()


def run(args: argparse.Namespace) -> None:
    variaveis = [v.strip() for v in args.variaveis.split(",")]

    data = fetch_agregado(
        agregado_id=args.agregado_id,
        variaveis=variaveis,
        periodo=args.periodo,
        localidades_nivel=args.localidades_nivel,
        localidades_ids=args.localidades_ids,
    )

    key = build_s3_key(
        agregado_id=args.agregado_id,
        periodo=args.periodo,
        execution_date=args.execution_date,
        prefix=args.s3_prefix,
    )
    upload_raw(data=data, bucket=args.s3_bucket, key=key)


def main() -> int:
    args = parse_args()
    try:
        run(args)
    except Exception:
        logger.exception("Falha na execução da task (agregado=%s)", args.agregado_id)
        return 1  # exit code != 0 -> ECS task FAILED -> EcsRunTaskOperator lança AirflowException
    return 0


if __name__ == "__main__":
    sys.exit(main())