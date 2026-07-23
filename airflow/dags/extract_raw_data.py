
from __future__ import annotations

import json
from datetime import datetime

from airflow.decorators import task
from airflow.models import Variable
from airflow.models.dag import DAG
from airflow.providers.amazon.aws.operators.ecs import EcsRunTaskOperator

AWS_CONN_ID = "aws_default"
ECS_CLUSTER = Variable.get("ibge_ecs_cluster", default_var="ibge-cluster")
ECS_TASK_DEFINITION = Variable.get("ibge_ecs_task_definition", default_var="ibge-sidra-extract")
ECS_CONTAINER_NAME = Variable.get("ibge_ecs_container_name", default_var="ibge-sidra-extract")
S3_BUCKET = Variable.get("ibge_s3_bucket", default_var="my-data-lake-raw")
SUBNETS = json.loads(Variable.get("ibge_ecs_subnets", default_var='["subnet-xxxxxx"]'))
SECURITY_GROUPS = json.loads(Variable.get("ibge_ecs_security_groups", default_var='["sg-xxxxxx"]'))
LOG_GROUP = Variable.get("ibge_ecs_log_group", default_var="/ecs/ibge-sidra-extract")

default_args = {
    "owner": "data-engineering",
    "retries": 2,
    "retry_delay": 300,  # segundos
}


@task
def load_agregados_config() -> list[dict]:
    """
    Config-driven: cada item vira 1 ECS task mapeada dinamicamente.
    Fonte: Airflow Variable JSON (evita redeploy de DAG para adicionar agregado).
    """
    raw = Variable.get("ibge_sidra_agregados")
    return json.loads(raw)
    # Exemplo do JSON esperado na Variable:
    # [{"agregado_id": "1712", "variaveis": "93,94", "periodo": "2023",
    #   "localidades_nivel": "N1", "localidades_ids": "all"}]


@task
def build_ecs_overrides(cfg: dict, ds: str) -> dict:
    """Monta o containerOverrides.command a partir da config + data lógica da run."""
    command = [
        "--agregado-id", cfg["agregado_id"],
        "--variaveis", cfg["variaveis"],
        "--periodo", cfg["periodo"],
        "--localidades-nivel", cfg.get("localidades_nivel", "N1"),
        "--localidades-ids", cfg.get("localidades_ids", "all"),
        "--execution-date", ds,
        "--s3-bucket", S3_BUCKET,
    ]
    return {
        "containerOverrides": [
            {"name": ECS_CONTAINER_NAME, "command": command}
        ]
    }


with DAG(
    dag_id="ibge_sidra_extract_raw",
    default_args=default_args,
    schedule="@monthly",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_tasks=10,  # limita concorrência de ECS tasks (evita throttling da API IBGE/ECS)
    tags=["ibge", "sidra", "ecs", "raw"],
) as dag:

    configs = load_agregados_config()
    overrides = build_ecs_overrides.partial(ds="{{ ds }}").expand(cfg=configs)

    extract_task = EcsRunTaskOperator.partial(
        task_id="extract_agregado_sidra",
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