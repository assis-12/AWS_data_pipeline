"""Carga de dados brutos no S3 (camada raw/staging)."""
import json
import logging

import boto3
from botocore.exceptions import ClientError

logger = logging.getLogger(__name__)

s3_client = boto3.client("s3")


def build_s3_key(
    season: str,
    dataset: str,  # ex: "player-stats-base", "player-stats-advanced", "team-standings"
    execution_date: str,  # YYYY-MM-DD (ds do Airflow) -> idempotência por partição lógica
    prefix: str = "raw/nba",
) -> str:
    return (
        f"{prefix}/dataset={dataset}/season={season}"
        f"/ingestion_date={execution_date}/data.json"
    )


def upload_raw(
    data: list[dict] | dict,
    bucket: str,
    key: str,
) -> str:
    """Upload idempotente (overwrite por chave determinística = mesma partição)."""
    body = json.dumps(data, ensure_ascii=False).encode("utf-8")

    try:
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ContentType="application/json",
        )
    except ClientError:
        logger.exception("Falha no upload para s3://%s/%s", bucket, key)
        raise

    uri = f"s3://{bucket}/{key}"
    logger.info("Upload concluído: %s (%d bytes)", uri, len(body))
    return uri