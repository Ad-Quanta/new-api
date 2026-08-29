#!/usr/bin/env python3

import argparse
import json
import logging
import re
import sys
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import clickhouse_connect
import yaml
from google.cloud import bigquery
from google.oauth2 import service_account


LOGGER = logging.getLogger("ga4_clickhouse_sync")

CLICKHOUSE_COLUMNS = [
    "event_id",
    "event_date",
    "event_timestamp",
    "event_name",
    "platform",
    "ga_session_id",
    "engagement_time_msec",
    "session_engaged",
    "firebase_screen",
    "firebase_screen_class",
    "ad_id",
    "ad_url",
    "user_id",
    "user_pseudo_id",
    "user_first_touch_timestamp",
    "user_properties_json",
    "device_mobile_brand_name",
    "device_mobile_model_name",
    "device_operating_system",
    "device_operating_system_version",
    "device_language",
    "geo_country",
    "geo_region",
    "geo_city",
    "app_id",
    "app_version",
    "event_params_json",
]

PROJECT_ID_PATTERN = re.compile(r"^[a-z][a-z0-9-]{4,61}[a-z0-9]$")
IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Sync filtered GA4 events from BigQuery to ClickHouse."
    )
    parser.add_argument(
        "--config",
        default="config.yaml",
        help="Path to the YAML configuration file.",
    )
    parser.add_argument(
        "--date",
        help=(
            "Latest GA4 event date in YYYY-MM-DD format. Defaults to yesterday. "
            "Missing dates in the configured lookback window are synced."
        ),
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Force sync --date without checking whether it already exists.",
    )
    return parser.parse_args()


def load_config(config_path: Path) -> dict[str, Any]:
    with config_path.open("r", encoding="utf-8") as file:
        config = yaml.safe_load(file)

    if not isinstance(config, dict):
        raise ValueError("The configuration file must contain a YAML object.")

    for section in ("bigquery", "clickhouse", "sync"):
        if not isinstance(config.get(section), dict):
            raise ValueError(f"Missing configuration section: {section}")

    return config


def resolve_path(config_path: Path, value: str) -> Path:
    path = Path(value).expanduser()
    if path.is_absolute():
        return path
    return (config_path.parent / path).resolve()


def validate_identifier(value: str, label: str) -> str:
    if not IDENTIFIER_PATTERN.fullmatch(value):
        raise ValueError(f"Invalid {label}: {value}")
    return value


def validate_project_id(value: str) -> str:
    if not PROJECT_ID_PATTERN.fullmatch(value):
        raise ValueError(f"Invalid BigQuery project ID: {value}")
    return value


def resolve_target_dates(
    config: dict[str, Any], date_arg: str | None, force: bool
) -> tuple[list[date], bool]:
    if force and not date_arg:
        raise ValueError("--force requires --date.")

    timezone_name = str(config["bigquery"].get("timezone", "UTC"))
    if date_arg:
        latest_date = date.fromisoformat(date_arg)
    else:
        latest_date = (
            datetime.now(ZoneInfo(timezone_name)).date() - timedelta(days=1)
        )

    if force:
        return [latest_date], True

    lookback_days = int(config["sync"].get("lookback_days", 3))
    if lookback_days <= 0:
        raise ValueError("sync.lookback_days must be greater than zero.")

    target_dates = [
        latest_date - timedelta(days=offset)
        for offset in reversed(range(lookback_days))
    ]
    return target_dates, False


def create_bigquery_client(
    config: dict[str, Any], config_path: Path
) -> bigquery.Client:
    bigquery_config = config["bigquery"]
    project_id = validate_project_id(str(bigquery_config["project_id"]))
    credentials_file = str(bigquery_config.get("credentials_file", "")).strip()

    if not credentials_file:
        return bigquery.Client(project=project_id)

    credentials_path = resolve_path(config_path, credentials_file)
    credentials = service_account.Credentials.from_service_account_file(
        credentials_path
    )
    return bigquery.Client(project=project_id, credentials=credentials)


def create_clickhouse_client(
    config: dict[str, Any],
    host: str | None = None,
    database: str | None = None,
):
    clickhouse_config = config["clickhouse"]
    return clickhouse_connect.get_client(
        host=host or str(clickhouse_config["host"]),
        port=int(clickhouse_config.get("port", 8123)),
        username=str(clickhouse_config.get("username", "hadoop")),
        password=str(clickhouse_config.get("password", "")),
        database=database or str(clickhouse_config["database"]),
        secure=bool(clickhouse_config.get("secure", False)),
        connect_timeout=10,
        send_receive_timeout=300,
    )


def create_worker_clients(config: dict[str, Any]) -> list[tuple[str, Any]]:
    clickhouse_config = config["clickhouse"]
    worker_hosts = clickhouse_config.get("worker_hosts")
    if not isinstance(worker_hosts, list) or not worker_hosts:
        raise ValueError("clickhouse.worker_hosts must contain at least one host.")

    worker_database = validate_identifier(
        str(clickhouse_config.get("worker_database", "ods")),
        "ClickHouse worker database",
    )
    return [
        (
            str(host),
            create_clickhouse_client(
                config,
                host=str(host),
                database=worker_database,
            ),
        )
        for host in worker_hosts
    ]


def load_query(config: dict[str, Any], config_path: Path) -> str:
    bigquery_config = config["bigquery"]
    project_id = validate_project_id(str(bigquery_config["project_id"]))
    dataset_id = validate_identifier(
        str(bigquery_config["dataset_id"]), "BigQuery dataset ID"
    )
    query_path = resolve_path(
        config_path, str(bigquery_config.get("query_file", "query.sql"))
    )
    query_template = query_path.read_text(encoding="utf-8")
    return query_template.format(project_id=project_id, dataset_id=dataset_id)


def row_value(row: Any, key: str, default: Any = None) -> Any:
    if row is None:
        return default
    try:
        value = row[key]
    except (KeyError, TypeError, IndexError):
        return default
    return default if value is None else value


def ga4_value(value: Any) -> Any:
    if value is None:
        return None

    for key in ("string_value", "int_value", "double_value", "float_value"):
        item = row_value(value, key)
        if item is not None:
            return item

    return None


def ga4_parameters(items: Any) -> dict[str, Any]:
    parameters: dict[str, Any] = {}
    for item in items or ():
        key = row_value(item, "key")
        if key:
            parameters[str(key)] = ga4_value(row_value(item, "value"))
    return parameters


def compact_json(value: dict[str, Any]) -> str:
    return json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        default=str,
    )


def text(value: Any) -> str:
    return "" if value is None else str(value)


def unsigned_integer(value: Any) -> int:
    if value is None or value == "":
        return 0
    if isinstance(value, bool):
        return int(value)
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return 0


def boolean_integer(value: Any) -> int:
    if isinstance(value, str):
        return int(value.strip().lower() in {"1", "true", "yes"})
    return int(bool(value))


def transform_row(row: Any) -> tuple[Any, ...]:
    event_parameters = ga4_parameters(row_value(row, "event_params"))
    user_properties = ga4_parameters(row_value(row, "user_properties"))

    return (
        text(row_value(row, "event_id")),
        row_value(row, "event_date"),
        row_value(row, "event_timestamp"),
        text(row_value(row, "event_name")),
        text(row_value(row, "platform")),
        unsigned_integer(event_parameters.get("ga_session_id")),
        unsigned_integer(event_parameters.get("engagement_time_msec")),
        boolean_integer(event_parameters.get("session_engaged")),
        text(event_parameters.get("firebase_screen")),
        text(event_parameters.get("firebase_screen_class")),
        text(event_parameters.get("ad_id")),
        text(event_parameters.get("ad_url")),
        text(row_value(row, "user_id")),
        text(row_value(row, "user_pseudo_id")),
        row_value(row, "user_first_touch_timestamp"),
        compact_json(user_properties),
        text(row_value(row, "device_mobile_brand_name")),
        text(row_value(row, "device_mobile_model_name")),
        text(row_value(row, "device_operating_system")),
        text(row_value(row, "device_operating_system_version")),
        text(row_value(row, "device_language")),
        text(row_value(row, "geo_country")),
        text(row_value(row, "geo_region")),
        text(row_value(row, "geo_city")),
        text(row_value(row, "app_id")),
        text(row_value(row, "app_version")),
        compact_json(event_parameters),
    )


def table_names(config: dict[str, Any]) -> tuple[str, str]:
    clickhouse_config = config["clickhouse"]
    database = validate_identifier(
        str(clickhouse_config["database"]), "ClickHouse database"
    )
    target_table = validate_identifier(
        str(clickhouse_config["target_table"]), "ClickHouse target table"
    )
    temporary_table = validate_identifier(
        str(clickhouse_config.get("temporary_table", f"{target_table}_tmp")),
        "ClickHouse temporary table",
    )
    return f"{database}.{target_table}", f"{database}.{temporary_table}"


def worker_table_names(config: dict[str, Any]) -> tuple[str, str]:
    clickhouse_config = config["clickhouse"]
    database = validate_identifier(
        str(clickhouse_config.get("worker_database", "ods")),
        "ClickHouse worker database",
    )
    target_table = validate_identifier(
        str(clickhouse_config.get("worker_target_table", "ga4_events_local")),
        "ClickHouse worker target table",
    )
    temporary_table = validate_identifier(
        str(
            clickhouse_config.get(
                "worker_temporary_table",
                "ga4_events_tmp_local",
            )
        ),
        "ClickHouse worker temporary table",
    )
    return f"{database}.{target_table}", f"{database}.{temporary_table}"


def ensure_clickhouse_tables(client: Any, target: str, temporary: str) -> None:
    target_exists = client.command(f"EXISTS TABLE {target}")
    if int(target_exists) != 1:
        raise RuntimeError(f"ClickHouse target table does not exist: {target}")

    client.command(f"CREATE TABLE IF NOT EXISTS {temporary} AS {target}")

    target_columns = {
        row[0]: row[1]
        for row in client.query(f"DESCRIBE TABLE {target}").result_rows
    }
    temporary_columns = {
        row[0]: row[1]
        for row in client.query(f"DESCRIBE TABLE {temporary}").result_rows
    }
    missing_columns = [
        column for column in CLICKHOUSE_COLUMNS if column not in target_columns
    ]

    if missing_columns:
        raise RuntimeError(
            "ClickHouse target table is missing columns: "
            + ", ".join(missing_columns)
        )

    if target_columns != temporary_columns:
        raise RuntimeError(
            "ClickHouse temporary schema does not match the target schema. "
            f"Drop {temporary} and run the sync again."
        )


def ensure_worker_tables(
    worker_clients: list[tuple[str, Any]],
    target: str,
    temporary: str,
) -> None:
    for host, client in worker_clients:
        for table in (target, temporary):
            if int(client.command(f"EXISTS TABLE {table}")) != 1:
                raise RuntimeError(
                    f"ClickHouse worker table does not exist: host={host} "
                    f"table={table}"
                )

        target_columns = {
            row[0]: row[1]
            for row in client.query(f"DESCRIBE TABLE {target}").result_rows
        }
        temporary_columns = {
            row[0]: row[1]
            for row in client.query(f"DESCRIBE TABLE {temporary}").result_rows
        }
        if target_columns != temporary_columns:
            raise RuntimeError(
                "ClickHouse worker temporary schema does not match the "
                f"target schema: host={host}"
            )


def truncate_worker_table(
    worker_clients: list[tuple[str, Any]],
    table: str,
) -> None:
    for host, client in worker_clients:
        client.command(f"TRUNCATE TABLE {table}")
        LOGGER.info("Truncated worker table host=%s table=%s", host, table)


def replace_worker_partition(
    worker_clients: list[tuple[str, Any]],
    target: str,
    temporary: str,
    partition: str,
    source_count: int,
) -> None:
    for host, client in worker_clients:
        temporary_count = int(
            client.query(
                f"SELECT count() FROM {temporary} "
                "WHERE event_date = {target_date:Date}",
                parameters={"target_date": date.fromisoformat(partition)},
            ).result_rows[0][0]
        )
        if source_count == 0 or temporary_count == 0:
            client.command(
                f"ALTER TABLE {target} "
                f"DROP PARTITION IF EXISTS '{partition}'"
            )
        else:
            client.command(
                f"ALTER TABLE {target} REPLACE PARTITION '{partition}' "
                f"FROM {temporary}"
            )
        LOGGER.info(
            "Replaced worker partition host=%s table=%s partition=%s",
            host,
            target,
            partition,
        )


def insert_batch(client: Any, temporary: str, batch: list[tuple[Any, ...]]) -> None:
    if not batch:
        return
    client.insert(temporary, batch, column_names=CLICKHOUSE_COLUMNS)


def target_date_has_data(client: Any, target: str, target_date: date) -> bool:
    rows = client.query(
        f"SELECT 1 FROM {target} "
        "PREWHERE event_date = {target_date:Date} LIMIT 1",
        parameters={"target_date": target_date},
    ).result_rows
    return bool(rows)


def sync_date(
    config: dict[str, Any],
    target_date: date,
    query: str,
    bigquery_client: Any,
    clickhouse_client: Any,
    worker_clients: list[tuple[str, Any]],
    target_table: str,
    temporary_table: str,
    worker_target_table: str,
    worker_temporary_table: str,
) -> None:
    event_names = config["sync"].get("event_names")
    if not isinstance(event_names, list) or not event_names:
        raise ValueError("sync.event_names must contain at least one event name.")

    event_names = [str(name) for name in event_names]
    batch_size = int(config["sync"].get("batch_size", 10000))
    allow_empty = bool(config["sync"].get("allow_empty", False))
    if batch_size <= 0:
        raise ValueError("sync.batch_size must be greater than zero.")

    truncate_worker_table(worker_clients, worker_temporary_table)

    table_suffix = target_date.strftime("%Y%m%d")
    job_config = bigquery.QueryJobConfig(
        query_parameters=[
            bigquery.ScalarQueryParameter(
                "table_suffix", "STRING", table_suffix
            ),
            bigquery.ArrayQueryParameter("event_names", "STRING", event_names),
        ]
    )

    LOGGER.info(
        "Starting sync for date=%s events=%s",
        target_date.isoformat(),
        ",".join(event_names),
    )

    query_job = bigquery_client.query(query, job_config=job_config)
    rows = query_job.result(page_size=batch_size)
    batch: list[tuple[Any, ...]] = []
    source_count = 0

    for row in rows:
        batch.append(transform_row(row))
        source_count += 1

        if len(batch) >= batch_size:
            insert_batch(clickhouse_client, temporary_table, batch)
            LOGGER.info("Inserted temporary rows=%d", source_count)
            batch.clear()

    insert_batch(clickhouse_client, temporary_table, batch)

    if source_count == 0 and not allow_empty:
        raise RuntimeError(
            "BigQuery returned zero rows. The target partition was not replaced."
        )

    temporary_count = int(
        clickhouse_client.query(
            f"SELECT count() FROM {temporary_table} "
            "WHERE event_date = {target_date:Date}",
            parameters={"target_date": target_date},
        ).result_rows[0][0]
    )

    if temporary_count != source_count:
        raise RuntimeError(
            f"Row count mismatch: BigQuery={source_count}, "
            f"ClickHouse temporary={temporary_count}"
        )

    partition = target_date.isoformat()
    replace_worker_partition(
        worker_clients,
        worker_target_table,
        worker_temporary_table,
        partition,
        source_count,
    )

    target_count = int(
        clickhouse_client.query(
            f"SELECT count() FROM {target_table} "
            "WHERE event_date = {target_date:Date}",
            parameters={"target_date": target_date},
        ).result_rows[0][0]
    )

    if target_count != source_count:
        raise RuntimeError(
            f"Target validation failed: expected={source_count}, actual={target_count}"
        )

    truncate_worker_table(worker_clients, worker_temporary_table)
    LOGGER.info(
        "Sync completed date=%s rows=%d target=%s",
        target_date.isoformat(),
        source_count,
        target_table,
    )


def sync(
    config: dict[str, Any],
    config_path: Path,
    target_dates: list[date],
    force: bool,
) -> None:
    clickhouse_client = create_clickhouse_client(config)
    worker_clients = create_worker_clients(config)
    target_table, temporary_table = table_names(config)
    worker_target_table, worker_temporary_table = worker_table_names(config)
    ensure_clickhouse_tables(clickhouse_client, target_table, temporary_table)
    ensure_worker_tables(
        worker_clients,
        worker_target_table,
        worker_temporary_table,
    )

    missing_dates = target_dates
    if not force:
        missing_dates = []
        LOGGER.info(
            "Checking synced dates=%s target=%s",
            ",".join(target_date.isoformat() for target_date in target_dates),
            target_table,
        )
        for target_date in target_dates:
            if target_date_has_data(
                clickhouse_client, target_table, target_date
            ):
                LOGGER.info(
                    "Skipping synced date=%s target=%s",
                    target_date.isoformat(),
                    target_table,
                )
                continue
            LOGGER.info(
                "Missing target data date=%s target=%s, scheduling backfill",
                target_date.isoformat(),
                target_table,
            )
            missing_dates.append(target_date)

    if not missing_dates:
        LOGGER.info("All dates in the lookback window are already synced")
        return

    query = load_query(config, config_path)
    bigquery_client = create_bigquery_client(config, config_path)
    failed_dates: list[str] = []

    for target_date in missing_dates:
        try:
            if not force:
                LOGGER.info(
                    "Starting backfill date=%s target=%s",
                    target_date.isoformat(),
                    target_table,
                )
            sync_date(
                config,
                target_date,
                query,
                bigquery_client,
                clickhouse_client,
                worker_clients,
                target_table,
                temporary_table,
                worker_target_table,
                worker_temporary_table,
            )
            if not force:
                LOGGER.info(
                    "Backfill completed date=%s target=%s",
                    target_date.isoformat(),
                    target_table,
                )
        except Exception:
            failed_dates.append(target_date.isoformat())
            LOGGER.exception("Sync failed for date=%s", target_date.isoformat())

    if failed_dates:
        raise RuntimeError(
            "Sync failed for dates: " + ", ".join(failed_dates)
        )


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )
    args = parse_args()
    config_path = Path(args.config).expanduser().resolve()

    try:
        config = load_config(config_path)
        target_dates, force = resolve_target_dates(
            config, args.date, args.force
        )
        sync(config, config_path, target_dates, force)
    except Exception:
        LOGGER.exception("Sync failed")
        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
