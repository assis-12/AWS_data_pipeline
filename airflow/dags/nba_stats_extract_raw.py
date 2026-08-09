from __future__ import annotations

import json
from datetime import datetime

from airflow.decorators import task
from airflow.models import Variable
from airflow.models.dag import DAG
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator

AWS_CONN_ID = "aws_default"
ECS_CLUSTER = Variable.get("nba_ecs_cluster", default_var="nba-cluster")
ECS_TASK_DEFINITION = Variable.get("nba_ecs_task_definition", default_var="nba-stats-extract")
ECS_CONTAINER_NAME = Variable.get("nba_ecs_container_name", default_var="nba-stats-extract")
S3_BUCKET = Variable.get("nba_s3_bucket", default_var="my-data-lake-raw")
SUBNETS = json.loads(Variable.get("nba_ecs_subnets", default_var='["subnet-xxxxxx"]'))
SECURITY_GROUPS = json.loads(Variable.get("nba_ecs_security_groups", default_var='["sg-xxxxxx"]'))
LOG_GROUP = Variable.get("nba_ecs_log_group", default_var="/ecs/nba-stats-extract")

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": 300,  # segundos
}


def resolve_season(ds: str) -> str:
    """
    Deriva a temporada NBA (ex: "2024-25") a partir da data lógica da run.
    A NBA vira de temporada por volta de outubro; antes disso, a data ainda
    pertence à temporada iniciada no ano anterior (ex: fev/2025 -> "2024-25").
    """
    run_date = datetime.strptime(ds, "%Y-%m-%d")
    start_year = run_date.year if run_date.month >= 10 else run_date.year - 1
    return f"{start_year}-{str(start_year + 1)[2:]}"


@task
def load_datasets_config(ds: str) -> list[dict]:
    """
    Config-driven: cada item vira 1 ECS task mapeada dinamicamente.

    A temporada é resolvida automaticamente a partir de `ds`, então a Variable
    só precisa listar QUAIS datasets extrair -- não precisa ser editada a cada
    virada de temporada. Para backfill/reprocessamento histórico (ex: alimentar
    dashboards com temporadas passadas), defina `nba_season_override`.
    """
    dataset_names = json.loads(
        Variable.get(
            "nba_stats_datasets",
            default_var='["player-stats-base", "player-stats-advanced", "team-standings"]',
        )
    )
    # Overrides opcionais por dataset, ex: {"player-stats-advanced": {"season_type": "Playoffs"}}
    per_dataset_overrides = json.loads(Variable.get("nba_dataset_overrides", default_var="{}"))

    season_override = Variable.get("nba_season_override", default_var="")
    season = season_override or resolve_season(ds)

    configs = []
    for name in dataset_names:
        cfg = {"season": season, "dataset": name}
        cfg.update(per_dataset_overrides.get(name, {}))
        configs.append(cfg)
    return configs
    # Exemplo do JSON esperado em `nba_stats_datasets`:
    # ["player-stats-base", "player-stats-advanced", "team-standings"]
    # Exemplo do JSON esperado em `nba_dataset_overrides` (opcional):
    # {"player-stats-advanced": {"season_type": "Playoffs", "per_mode": "Totals"}}


@task
def build_ecs_overrides(cfg: dict, ds: str) -> dict:
    """Monta o containerOverrides.command a partir da config + data lógica da run."""
    command = [
        "--season", cfg["season"],
        "--dataset", cfg["dataset"],
        "--season-type", cfg.get("season_type", "Regular Season"),
        "--per-mode", cfg.get("per_mode", "PerGame"),
        "--execution-date", ds,
        "--s3-bucket", S3_BUCKET,
    ]
    return {
        "containerOverrides": [
            {"name": ECS_CONTAINER_NAME, "command": command}
        ]
    }


with DAG(
    dag_id="nba_stats_extract_raw",
    default_args=default_args,
    schedule="@weekly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_tasks=5,  # limita concorrência de ECS tasks (evita throttling do stats.nba.com/ECS)
    tags=["nba", "stats", "ecs", "raw"],
) as dag:

    configs = load_datasets_config(ds="{{ ds }}")
    overrides = build_ecs_overrides.partial(ds="{{ ds }}").expand(cfg=configs)

    extract_task = EcsRunTaskOperator.partial(
        task_id="extract_nba_stats",
        aws_conn_id=AWS_CONN_ID,
        cluster=ECS_CLUSTER,
        task_definition=ECS_TASK_DEFINITION,
        launch_type="FARGATE",
        network_configuration={
            "awsvpcConfiguration": {
                "subnets": SUBNETS,
                "securityGroups": SECURITY_GROUPS,
                "assignPublicIp": "DISABLED",
            }
        },
        awslogs_group=LOG_GROUP,
        awslogs_stream_prefix=f"ecs/{ECS_CONTAINER_NAME}",
        wait_for_completion=True,
        reattach=True,  # evita duplicar task ECS se o worker Airflow reiniciar
        number_logs_exception=20,
    ).expand(overrides=overrides)
