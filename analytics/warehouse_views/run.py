#!/usr/bin/env python3

import argparse
import json
import os
from pathlib import Path
from urllib.parse import urlparse

import clickhouse_connect


TABLES = {
    "ods/new_api/logs": ("ods", "new_api_logs"),
    "dwd/new_api_usage_log": ("dwd", "new_api_usage_log"),
    "dws/new_api_usage_daily": ("dws", "new_api_usage_daily"),
    "ads/new_api_usage": ("ads", "new_api_usage"),
}


def load_environment(path: str) -> None:
    for raw_line in Path(path).read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip().strip('"').strip("'"))


def client_from_environment():
    endpoint = urlparse(os.environ["CLICKHOUSE_INGEST_HTTP_URL"])
    return clickhouse_connect.get_client(
        host=endpoint.hostname,
        port=endpoint.port or 8123,
        username=os.environ["CLICKHOUSE_INGEST_USER"],
        password=os.environ["CLICKHOUSE_INGEST_PASSWORD"],
    )


def main() -> int:
    parser = argparse.ArgumentParser(description="Publish shared warehouse views")
    parser.add_argument("--clickhouse-env-file", required=True)
    args = parser.parse_args()
    load_environment(args.clickhouse_env_file)
    client = client_from_environment()
    try:
        schema_path = Path(__file__).with_name("schema.sql")
        for statement in schema_path.read_text(encoding="utf-8").split(";"):
            if statement.strip():
                client.command(statement.strip())
        schemas = {}
        for asset, (database, table) in TABLES.items():
            rows = client.query(
                """
                SELECT name, type, comment
                FROM system.columns
                WHERE database = {database:String} AND table = {table:String}
                ORDER BY position
                """,
                parameters={"database": database, "table": table},
            ).result_rows
            if not rows:
                raise RuntimeError(f"Catalog table does not exist: {database}.{table}")
            schemas[asset] = {
                "table": f"{database}.{table}",
                "columns": [
                    {
                        "name": str(name),
                        "type": str(column_type),
                        "description": str(comment),
                    }
                    for name, column_type, comment in rows
                ],
            }
        print(
            json.dumps(
                {"event": "catalog_schema", "schemas": schemas},
                ensure_ascii=False,
                sort_keys=True,
            )
        )
    finally:
        client.close()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
