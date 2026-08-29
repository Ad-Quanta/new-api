#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import sys
from datetime import datetime
from functools import partial
from pathlib import Path
from urllib.parse import urlparse

import clickhouse_connect
import ray


LOGGER = logging.getLogger("pg_ods_sync")
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


def configure_logging() -> None:
    if LOGGER.handlers:
        return
    logging.getLogger("ray.data._internal.datasource.sql_datasource").setLevel(
        logging.WARNING
    )
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    LOGGER.addHandler(handler)
    LOGGER.setLevel(logging.INFO)
    LOGGER.propagate = False


def log_event(event: str, **fields: object) -> None:
    configure_logging()
    LOGGER.info(json.dumps({"event": event, **fields}, sort_keys=True))


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Synchronize one PostgreSQL partition to ClickHouse ODS with Ray Data"
    )
    parser.add_argument("--source-env-file", required=True)
    parser.add_argument("--source-dsn-env", required=True)
    parser.add_argument("--source-database", required=True)
    parser.add_argument("--source-schema", default="public")
    parser.add_argument("--table", action="append", required=True)
    parser.add_argument("--target-env-file", required=True)
    parser.add_argument("--target-database", default="ods")
    parser.add_argument("--target-prefix", required=True)
    parser.add_argument("--cluster", default="warehouse")
    parser.add_argument("--snapshot-date", required=True)
    parser.add_argument("--parallelism", type=int, default=4)
    parser.add_argument("--batch-size", type=int, default=10_000)
    parser.add_argument("--ray-address", default="auto")
    return parser.parse_args()


def load_environment(path: str) -> None:
    file = Path(path)
    if not file.is_file():
        raise RuntimeError(f"Environment file does not exist: {path}")
    for raw_line in file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        os.environ.setdefault(key.strip(), value)


def identifier(value: str) -> str:
    if not IDENTIFIER.fullmatch(value):
        raise ValueError(f"Invalid SQL identifier: {value}")
    return value


def pg_identifier(value: str) -> str:
    return f'"{identifier(value)}"'


def ch_identifier(value: str) -> str:
    return f"`{identifier(value)}`"


def postgres_type(column: dict[str, object]) -> str:
    data_type = str(column["data_type"])
    udt_name = str(column["udt_name"])
    if data_type == "bigint":
        result = "Int64"
    elif data_type == "integer":
        result = "Int32"
    elif data_type == "smallint":
        result = "Int16"
    elif data_type in {"numeric", "decimal"}:
        precision = column.get("numeric_precision")
        if precision is None:
            result = "String"
        else:
            precision = min(int(precision), 76)
            scale = min(int(column.get("numeric_scale") or 0), precision)
            result = f"Decimal({precision}, {scale})"
    elif data_type == "real":
        result = "Float32"
    elif data_type == "double precision":
        result = "Float64"
    elif data_type == "boolean":
        result = "Bool"
    elif data_type == "date":
        result = "Date"
    elif data_type in {"timestamp with time zone", "timestamp without time zone"}:
        precision = min(int(column.get("datetime_precision") or 6), 9)
        result = f"DateTime64({precision}, 'UTC')"
    elif data_type in {"character", "character varying", "text", "json", "jsonb"}:
        result = "String"
    elif data_type == "uuid" or udt_name == "uuid":
        result = "UUID"
    elif data_type == "bytea":
        result = "String"
    else:
        raise ValueError(
            f"Unsupported PostgreSQL type for {column['name']}: {data_type} ({udt_name})"
        )
    if bool(column["nullable"]):
        return f"Nullable({result})"
    return result


def source_expression(column: dict[str, object]) -> str:
    name = pg_identifier(str(column["name"]))
    data_type = str(column["data_type"])
    if data_type in {"json", "jsonb", "uuid"} or (
        data_type in {"numeric", "decimal"}
        and column.get("numeric_precision") is None
    ):
        return f"CAST({name} AS text) AS {name}"
    if data_type == "bytea":
        return f"encode({name}, 'hex') AS {name}"
    return name


def table_statements(
    database: str,
    table: str,
    cluster: str,
    columns: list[dict[str, object]],
    primary_key: list[str],
) -> list[str]:
    database_name = ch_identifier(database)
    table_name = ch_identifier(table)
    local_name = ch_identifier(f"{table}_local")
    stage_name = ch_identifier(f"{table}_stage")
    stage_local_name = ch_identifier(f"{table}_stage_local")
    cluster_name = identifier(cluster)
    definitions = [
        f"{ch_identifier(str(column['name']))} {postgres_type(column)}"
        for column in columns
    ]
    schema = ",\n    ".join(definitions)
    order_by = ", ".join(ch_identifier(name) for name in primary_key)
    return [
        f"""
        CREATE TABLE IF NOT EXISTS {database_name}.{local_name} ON CLUSTER {cluster_name}
        (
            {schema}
        )
        ENGINE = MergeTree
        ORDER BY ({order_by})
        """.strip(),
        f"""
        CREATE TABLE IF NOT EXISTS {database_name}.{table_name}
        (
            {schema}
        )
        ENGINE = Distributed(
            '{cluster_name}',
            '{identifier(database)}',
            '{identifier(table)}_local',
            cityHash64(tuple({order_by}))
        )
        """.strip(),
        f"""
        CREATE TABLE IF NOT EXISTS {database_name}.{stage_local_name}
        ON CLUSTER {cluster_name}
        (
            {schema}
        )
        ENGINE = MergeTree
        ORDER BY ({order_by})
        """.strip(),
        f"""
        CREATE TABLE IF NOT EXISTS {database_name}.{stage_name}
        (
            {schema}
        )
        ENGINE = Distributed(
            '{cluster_name}',
            '{identifier(database)}',
            '{identifier(table)}_stage_local',
            cityHash64(tuple({order_by}))
        )
        """.strip(),
    ]


def postgres_connection(dsn: str):
    try:
        import psycopg
    except ImportError as error:
        raise RuntimeError(
            "psycopg[binary] must be installed in the Ray image"
        ) from error
    connection = psycopg.connect(dsn)
    connection.read_only = True
    connection.execute("SET TIME ZONE 'UTC'")
    return connection


def discover_postgres_schema(
    dsn: str,
    schema: str,
    table: str,
) -> tuple[list[dict[str, object]], list[str]]:
    connection = postgres_connection(dsn)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT
                    column_name,
                    data_type,
                    udt_name,
                    is_nullable = 'YES',
                    numeric_precision,
                    numeric_scale,
                    datetime_precision,
                    pg_catalog.col_description(
                        format('%%I.%%I', table_schema, table_name)::regclass::oid,
                        ordinal_position
                    )
                FROM information_schema.columns
                WHERE table_schema = %s AND table_name = %s
                ORDER BY ordinal_position
                """,
                (schema, table),
            )
            columns = [
                {
                    "name": row[0],
                    "data_type": row[1],
                    "udt_name": row[2],
                    "nullable": row[3],
                    "numeric_precision": row[4],
                    "numeric_scale": row[5],
                    "datetime_precision": row[6],
                    "description": row[7] or "",
                }
                for row in cursor.fetchall()
            ]
            cursor.execute(
                """
                SELECT attribute.attname
                FROM pg_index index_info
                JOIN pg_class table_info ON table_info.oid = index_info.indrelid
                JOIN pg_namespace namespace_info
                    ON namespace_info.oid = table_info.relnamespace
                JOIN unnest(index_info.indkey) WITH ORDINALITY key_info(attnum, position)
                    ON true
                JOIN pg_attribute attribute
                    ON attribute.attrelid = table_info.oid
                    AND attribute.attnum = key_info.attnum
                WHERE namespace_info.nspname = %s
                    AND table_info.relname = %s
                    AND index_info.indisprimary
                ORDER BY key_info.position
                """,
                (schema, table),
            )
            primary_key = [str(row[0]) for row in cursor.fetchall()]
    finally:
        connection.close()
    if not columns:
        raise RuntimeError(f"PostgreSQL table does not exist: {schema}.{table}")
    return columns, primary_key


def clickhouse_client_from_environment():
    endpoint = urlparse(os.environ["CLICKHOUSE_INGEST_HTTP_URL"])
    if not endpoint.hostname:
        raise RuntimeError("CLICKHOUSE_INGEST_HTTP_URL must contain a host")
    return clickhouse_connect.get_client(
        host=endpoint.hostname,
        port=endpoint.port or (443 if endpoint.scheme == "https" else 8123),
        username=os.environ["CLICKHOUSE_INGEST_USER"],
        password=os.environ["CLICKHOUSE_INGEST_PASSWORD"],
        secure=endpoint.scheme == "https",
    )


def validate_target_schema(
    connection,
    database: str,
    table: str,
    columns: list[dict[str, object]],
) -> None:
    actual = connection.query(
        """
        SELECT name, type
        FROM system.columns
        WHERE database = {database:String} AND table = {table:String}
        ORDER BY position
        """,
        parameters={"database": database, "table": table},
    ).result_rows
    expected = [(str(column["name"]), postgres_type(column)) for column in columns]
    if [(str(name), str(column_type)) for name, column_type in actual] != expected:
        raise RuntimeError(
            f"ClickHouse schema mismatch for {database}.{table}; explicit migration is required"
        )


def source_query(schema: str, table: str, columns: list[dict[str, object]]) -> str:
    selected = ", ".join(source_expression(column) for column in columns)
    return f"SELECT {selected} FROM {pg_identifier(schema)}.{pg_identifier(table)}"


def sharded_source_queries(
    query: str,
    primary_key: list[str],
    parallelism: int,
) -> list[str]:
    if parallelism == 1:
        return [query]
    keys = ", ".join(
        f"CAST({pg_identifier(name)} AS TEXT)" for name in primary_key
    )
    hash_value = (
        f"hashtext(CONCAT_WS(CHR(31), {keys}))::bigint + 2147483648"
    )
    return [
        f"SELECT * FROM ({query}) AS source_rows "
        f"WHERE MOD(({hash_value}), {parallelism}) = {shard}"
        for shard in range(parallelism)
    ]


def read_postgres_dataset(
    dsn: str,
    query: str,
    primary_key: list[str],
    parallelism: int,
):
    shards = [
        ray.data.read_sql(
            shard_query,
            partial(postgres_connection, dsn),
            override_num_blocks=1,
        )
        for shard_query in sharded_source_queries(query, primary_key, parallelism)
    ]
    return shards[0].union(*shards[1:])


def target_name(prefix: str, table: str) -> str:
    return identifier(f"{identifier(prefix)}_{identifier(table)}")


def snapshot_table(
    args: argparse.Namespace,
    dsn: str,
    target,
    source_table: str,
) -> dict[str, object]:
    log_event("pg_table_sync_started", table=source_table)
    columns, primary_key = discover_postgres_schema(
        dsn,
        args.source_schema,
        source_table,
    )
    if not primary_key:
        raise RuntimeError(f"A PostgreSQL primary key is required: {source_table}")

    table = target_name(args.target_prefix, source_table)
    stage = f"{table}_stage"
    stage_local = f"{stage}_local"
    for statement in table_statements(
        args.target_database,
        table,
        args.cluster,
        columns,
        primary_key,
    ):
        target.command(statement)
    for name in (table, stage):
        validate_target_schema(target, args.target_database, name, columns)

    target.command(
        f"TRUNCATE TABLE {ch_identifier(args.target_database)}."
        f"{ch_identifier(stage_local)} ON CLUSTER {identifier(args.cluster)}"
    )
    dataset = read_postgres_dataset(
        dsn,
        source_query(args.source_schema, source_table, columns),
        primary_key,
        args.parallelism,
    )
    row_count = 0
    for batch in dataset.iter_batches(
        batch_size=args.batch_size,
        batch_format="pyarrow",
    ):
        target.insert_arrow(
            stage,
            batch,
            database=args.target_database,
        )
        row_count += batch.num_rows

    staged_count = int(
        target.query(
            f"SELECT count() FROM {ch_identifier(args.target_database)}."
            f"{ch_identifier(stage)}"
        ).result_rows[0][0]
    )
    if staged_count != row_count:
        raise RuntimeError(
            f"Snapshot row count mismatch for {source_table}: "
            f"read={row_count} staged={staged_count}"
        )

    target.command(
        f"EXCHANGE TABLES {ch_identifier(args.target_database)}."
        f"{ch_identifier(f'{table}_local')} AND "
        f"{ch_identifier(args.target_database)}.{ch_identifier(stage_local)} "
        f"ON CLUSTER {identifier(args.cluster)}"
    )
    published_count = int(
        target.query(
            f"SELECT count() FROM {ch_identifier(args.target_database)}."
            f"{ch_identifier(table)}"
        ).result_rows[0][0]
    )
    if published_count != row_count:
        raise RuntimeError(
            f"Published row count mismatch for {source_table}: "
            f"read={row_count} published={published_count}"
        )
    target.command(
        f"TRUNCATE TABLE {ch_identifier(args.target_database)}."
        f"{ch_identifier(stage_local)} ON CLUSTER {identifier(args.cluster)}"
    )
    result = {
        "source_table": f"{args.source_schema}.{source_table}",
        "target_table": f"{args.target_database}.{table}",
        "row_count": row_count,
        "schema": [
            {
                "name": str(column["name"]),
                "type": postgres_type(column),
                "description": str(column["description"]),
            }
            for column in columns
        ],
    }
    log_event(
        "pg_table_sync_finished",
        table=source_table,
        target_table=result["target_table"],
        row_count=row_count,
    )
    return result


def main() -> int:
    configure_logging()
    args = parse_args()
    if args.parallelism <= 0 or args.batch_size <= 0:
        raise ValueError("parallelism and batch-size must be positive")
    for value in (
        args.source_schema,
        args.source_database,
        args.target_database,
        args.target_prefix,
        args.cluster,
        *args.table,
    ):
        identifier(value)
    datetime.fromisoformat(args.snapshot_date)

    load_environment(args.source_env_file)
    load_environment(args.target_env_file)
    dsn = os.environ.get(args.source_dsn_env, "").strip()
    if not dsn:
        raise RuntimeError(f"{args.source_dsn_env} is required")

    target = clickhouse_client_from_environment()
    try:
        if args.ray_address == "local":
            ray.init(include_dashboard=False)
        else:
            ray.init(address=args.ray_address)
        try:
            results = [
                snapshot_table(args, dsn, target, table)
                for table in args.table
            ]
        finally:
            ray.shutdown()
    finally:
        target.close()

    log_event(
        "pg_ods_sync_finished",
        source_database=args.source_database,
        target_database=args.target_database,
        snapshot_date=args.snapshot_date,
        tables=results,
        row_count=sum(int(result["row_count"]) for result in results),
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        configure_logging()
        LOGGER.exception("PostgreSQL ODS sync failed: %s", error)
        raise
