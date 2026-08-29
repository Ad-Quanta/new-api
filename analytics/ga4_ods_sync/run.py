#!/usr/bin/env python3

import json
from pathlib import Path

import sync


TABLES = {
    "ods/ga4_events": ("ods", "ga4_events"),
    "dwd/ga4_ads_click": ("dwd", "ga4_ads_click"),
    "dws/ga4_ads_click_daily": ("dws", "ga4_ads_click_daily"),
    "ads/ga4_ads_click": ("ads", "ga4_ads_click"),
    "ads/ga4_ads_click_daily": ("ads", "ga4_ads_click_daily"),
}


def apply_schema(config: dict[str, object]) -> dict[str, object]:
    client = sync.create_clickhouse_client(config)
    try:
        schema_path = Path(__file__).with_name("warehouse_schema.sql")
        statements = [
            statement.strip()
            for statement in schema_path.read_text(encoding="utf-8").split(";")
            if statement.strip()
        ]
        for statement in statements:
            client.command(statement)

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
        return schemas
    finally:
        client.close()


def main() -> int:
    status = sync.main()
    if status:
        return status
    args = sync.parse_args()
    config_path = Path(args.config).expanduser().resolve()
    config = sync.load_config(config_path)
    print(
        json.dumps(
            {"event": "catalog_schema", "schemas": apply_schema(config)},
            ensure_ascii=False,
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
