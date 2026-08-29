#!/usr/bin/env python3

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import socket
import sys
import tomllib
import uuid
from collections import Counter, defaultdict
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlparse

import clickhouse_connect
import ray

from pi_rpc import PiRpcEvaluator

from transforms import (
    LOCAL_TIMEZONE,
    assign_turn_sequences,
    build_turn,
    evaluator_messages,
    apply_business_overrides,
    input_origin,
    is_reportable_input,
    normalize_request,
    normalize_context_resolution,
    parse_evaluator_output,
    stable_hash,
)


HERE = Path(__file__).resolve().parent
DEFAULT_CLICKHOUSE_ENV = "/home/hadoop/Projects/wedata-log/center/.env"
DEFAULT_CODEX_CONFIG = str(Path.home() / ".codex/config.toml")
DEFAULT_CODEX_AUTH = str(Path.home() / ".codex/auth.json")
RAW_BLOCK_SIZE = 8
RAW_ID_BATCH_SIZE = 256
PROGRESS_INTERVAL = 50

LOGGER = logging.getLogger("llm_turn_analysis")


def configure_logging() -> None:
    if LOGGER.handlers:
        return
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s"))
    LOGGER.addHandler(handler)
    LOGGER.setLevel(logging.INFO)
    LOGGER.propagate = False


def log_event(level: int, event: str, **fields: object) -> None:
    configure_logging()
    payload = {
        "event": event,
        "hostname": socket.gethostname(),
        "pid": os.getpid(),
        **fields,
    }
    LOGGER.log(level, json.dumps(payload, ensure_ascii=False, sort_keys=True))

REQUEST_COLUMNS = [
    "event_date", "event_time", "request_id", "response_id", "session_id",
    "turn_id", "root_turn_id", "user_id", "user", "api", "protocol",
    "provider", "model", "status_code", "interaction_status", "input_source",
    "input_origin", "user_text", "response_text", "reasoning_summary",
    "input_tokens", "cached_input_tokens", "cache_write_tokens", "output_tokens",
    "reasoning_output_tokens", "duration_ms", "ttft_ms", "request_tool_names",
    "called_tool_names", "request_tool_count", "called_tool_count",
    "event_payload", "quality_flags",
]

ODS_COLUMNS = [
    "event_date", "event_time", "source_key", "request_id", "trace_id",
    "span_id", "trace_flags", "severity_text", "severity_number",
    "service_name", "body", "resource_schema_url", "resource_attributes",
    "scope_schema_url", "scope_name", "scope_version", "scope_attributes",
    "log_attributes", "event_name",
]

EVENT_COLUMNS = [
    "event_date", "event_time", "event_id", "session_id", "turn_id",
    "request_id", "event_seq", "event_type", "input_source", "input_origin",
    "text", "tool_name", "tool_status", "truncated", "input_tokens",
    "output_tokens", "evidence_id",
]

TURN_COLUMNS = [
    "event_date", "processed_at", "turn_key", "input_hash", "session_id",
    "turn_id", "root_turn_id", "turn_seq", "user_id", "started_at",
    "finished_at", "base_model", "models", "providers", "input_count",
    "tool_event_count", "response_count", "interaction_count",
    "declared_tool_count", "called_tool_count", "input_tokens",
    "cache_read_input_tokens", "cache_write_input_tokens", "uncached_input_tokens",
    "output_tokens", "reasoning_output_tokens", "visible_output_tokens",
    "total_tokens", "cache_hit_ratio", "duration_ms", "high_input_tokens",
    "high_interaction_count", "long_turn_duration", "low_cache_hit_ratio",
    "tools_declared_not_called", "workload_flags", "input_coverage",
    "evidence_truncated", "user_input_text",
]

EVAL_COLUMNS = [
    "event_date", "eval_at", "entity_type", "entity_id", "session_id",
    "turn_id", "eval_name", "eval_version", "eval_status", "entity_hash",
    "input_hash", "labels", "scores", "flags", "tags", "summary", "reason",
    "suggestion", "evidence_ids", "evidence_truncated", "evidence_coverage",
    "evaluator_model", "evaluator_provider", "evaluator_input_tokens",
    "evaluator_output_tokens", "evaluator_latency_ms", "evaluator_error",
]

CATALOG_TABLES = {
    "source/new_api_otel_logs": ("source", "default", "otel_logs"),
    "ods/new_api_otel_logs": ("warehouse", "ods", "new_api_otel_logs"),
    "dwd/llm_request": ("warehouse", "dwd", "llm_request"),
    "dwd/llm_turn_event": ("warehouse", "dwd", "llm_turn_event"),
    "dws/llm_turn": ("warehouse", "dws", "llm_turn"),
    "dws/llm_eval": ("warehouse", "dws", "llm_eval"),
    "ads/llm_turn_analysis": ("warehouse", "ads", "llm_turn_analysis"),
    "ads/llm_daily": ("warehouse", "ads", "llm_daily"),
}

SOURCE_IDS_QUERY = """
SELECT LogAttributes['request_id']
FROM default.otel_logs
PREWHERE Timestamp >= parseDateTime64BestEffort(
    {window_start:String}, 9, 'Asia/Shanghai'
)
AND Timestamp < parseDateTime64BestEffort(
    {window_end:String}, 9, 'Asia/Shanghai'
)
AND ServiceName = 'new-api'
WHERE EventName = 'llm.interaction'
"""

SOURCE_RAW_QUERY = """
SELECT
    Timestamp,
    TraceId,
    SpanId,
    TraceFlags,
    SeverityText,
    SeverityNumber,
    ServiceName,
    Body,
    ResourceSchemaUrl,
    ResourceAttributes,
    ScopeSchemaUrl,
    ScopeName,
    ScopeVersion,
    ScopeAttributes,
    LogAttributes,
    EventName
FROM default.otel_logs
PREWHERE Timestamp >= parseDateTime64BestEffort(
    {window_start:String}, 9, 'Asia/Shanghai'
)
AND Timestamp < parseDateTime64BestEffort(
    {window_end:String}, 9, 'Asia/Shanghai'
)
AND ServiceName = 'new-api'
AND (
    LogAttributes['request_id'] IN {request_ids:Array(String)}
    OR ({include_missing:UInt8} = 1 AND LogAttributes['request_id'] = '')
)
WHERE EventName = 'llm.interaction'
"""

ODS_IDS_QUERY = """
SELECT request_id
FROM ods.new_api_otel_logs
PREWHERE event_time >= parseDateTime64BestEffort(
    {window_start:String}, 9, 'Asia/Shanghai'
)
AND event_time < parseDateTime64BestEffort(
    {window_end:String}, 9, 'Asia/Shanghai'
)
WHERE service_name = 'new-api'
AND event_name = 'llm.interaction'
"""

RAW_QUERY = """
SELECT event_time, body, log_attributes
FROM ods.new_api_otel_logs
PREWHERE event_time >= parseDateTime64BestEffort(
    {window_start:String}, 9, 'Asia/Shanghai'
)
AND event_time < parseDateTime64BestEffort(
    {window_end:String}, 9, 'Asia/Shanghai'
)
AND service_name = 'new-api'
AND (
    request_id IN {request_ids:Array(String)}
    OR ({include_missing:UInt8} = 1 AND request_id = '')
)
WHERE event_name = 'llm.interaction'
"""

CANDIDATE_TURNS_QUERY = """
SELECT DISTINCT session_id, turn_id
FROM dwd.llm_request FINAL
WHERE event_time >= parseDateTime64BestEffort(
    {window_start:String}, 9, 'Asia/Shanghai'
)
AND event_time < parseDateTime64BestEffort(
    {window_end:String}, 9, 'Asia/Shanghai'
)
AND session_id != ''
AND turn_id != ''
AND modulo(cityHash64(session_id), {partition_count:UInt64}) = {partition_id:UInt64}
"""

TURN_REQUESTS_QUERY = """
SELECT *
FROM
(
    SELECT *
    FROM dwd.llm_request
    PREWHERE event_time < parseDateTime64BestEffort(
        {window_end:String}, 9, 'Asia/Shanghai'
    )
    WHERE has(
        {turn_keys:Array(String)},
        concat(session_id, char(0), turn_id)
    )
    ORDER BY request_id, ingested_at DESC
    LIMIT 1 BY request_id
)
ORDER BY session_id, turn_id, event_time, request_id
"""

EVAL_CANDIDATE_TURNS_QUERY = """
SELECT *
FROM
(
    SELECT *
    FROM dws.llm_turn
    WHERE modulo(cityHash64(session_id), {partition_count:UInt64}) = {partition_id:UInt64}
    ORDER BY turn_key, processed_at DESC
    LIMIT 1 BY turn_key
)
WHERE finished_at >= parseDateTime64BestEffort(
    {window_start:String}, 9, 'Asia/Shanghai'
)
AND finished_at < parseDateTime64BestEffort(
    {window_end:String}, 9, 'Asia/Shanghai'
)
ORDER BY session_id, started_at, turn_id
"""


SESSION_TURNS_QUERY = """
SELECT *
FROM
(
    SELECT *
    FROM dws.llm_turn
    PREWHERE session_id IN {session_ids:Array(String)}
    AND started_at < parseDateTime64BestEffort(
        {window_end:String}, 9, 'Asia/Shanghai'
    )
    ORDER BY turn_key, processed_at DESC
    LIMIT 1 BY turn_key
)
ORDER BY session_id, started_at, turn_id
"""


SESSION_EVENTS_QUERY = """
SELECT *
FROM
(
    SELECT *
    FROM dwd.llm_turn_event
    PREWHERE session_id IN {session_ids:Array(String)}
    AND event_time < parseDateTime64BestEffort(
        {window_end:String}, 9, 'Asia/Shanghai'
    )
    ORDER BY event_id, ingested_at DESC
    LIMIT 1 BY event_id
)
ORDER BY session_id, turn_id, event_seq
"""


def parse_args() -> argparse.Namespace:
    now = datetime.now(LOCAL_TIMEZONE)
    parser = argparse.ArgumentParser(
        description="Run the standard ODS/DWD/DWS/ADS LLM analytics pipeline"
    )
    parser.add_argument("--from", dest="window_start", default="1970-01-01 00:00:00+08:00")
    parser.add_argument("--to", dest="window_end", default=now.isoformat(sep=" "))
    parser.add_argument("--config", default=str(HERE / "config.toml"))
    parser.add_argument("--clickhouse-env-file", default=DEFAULT_CLICKHOUSE_ENV)
    parser.add_argument("--codex-config", default=DEFAULT_CODEX_CONFIG)
    parser.add_argument("--codex-auth", default=DEFAULT_CODEX_AUTH)
    parser.add_argument("--ray-address", default="auto")
    parser.add_argument("--partitions", type=int, default=0)
    parser.add_argument("--batch-size", type=int, default=50)
    parser.add_argument("--request-timeout", type=int, default=180)
    parser.add_argument("--schema-only", action="store_true")
    parser.add_argument("--skip-schema", action="store_true")
    parser.add_argument("--skip-ods", action="store_true")
    parser.add_argument("--skip-request", action="store_true")
    parser.add_argument("--skip-turn", action="store_true")
    parser.add_argument("--skip-eval", action="store_true")
    parser.add_argument("--skip-daily", action="store_true")
    parser.add_argument("--force-turn", action="store_true")
    parser.add_argument("--force-eval", action="store_true")
    parser.add_argument("--turn-key", action="append", default=[])
    parser.add_argument("--dry-run", action="store_true")
    return parser.parse_args()


def parse_time(value: str) -> datetime:
    result = datetime.fromisoformat(value)
    return result if result.tzinfo else result.replace(tzinfo=LOCAL_TIMEZONE)


def local_date_bounds(window_start: str, window_end: str) -> tuple[date, date]:
    start = parse_time(window_start).astimezone(LOCAL_TIMEZONE)
    end = parse_time(window_end).astimezone(LOCAL_TIMEZONE)
    if end <= start:
        raise ValueError("window end must be after window start")
    return start.date(), (end - timedelta(microseconds=1)).date()


def load_environment(path: str) -> None:
    file = Path(path)
    if not file.is_file():
        return
    for raw_line in file.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        value = value.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in {'"', "'"}:
            value = value[1:-1]
        os.environ.setdefault(key.strip(), value)


def required_environment(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is required")
    return value


def clickhouse_connection(
    username: str,
    password: str,
    endpoint_name: str = "CLICKHOUSE_QUERY_HTTP_URL",
    *,
    readonly: bool = False,
) -> dict[str, object]:
    endpoint = urlparse(required_environment(endpoint_name))
    if not endpoint.hostname:
        raise RuntimeError(f"{endpoint_name} must contain a host")
    connection = {
        "host": endpoint.hostname,
        "port": endpoint.port or (443 if endpoint.scheme == "https" else 8123),
        "username": username,
        "password": password,
        "secure": endpoint.scheme == "https",
        "database": "default",
    }
    if readonly:
        connection["settings"] = {"readonly": 1}
    return connection


def clickhouse_client(config: dict[str, object]):
    return clickhouse_connect.get_client(**config)


def validate_ingest_profile(config: dict[str, object]) -> dict[str, object]:
    expected = {
        "async_insert": "0",
        "distributed_foreground_insert": "1",
        "wait_for_async_insert": "1",
    }
    client = clickhouse_client(config)
    try:
        rows = client.query(
            """
            SELECT currentUser(), name, value
            FROM system.settings
            WHERE name IN
            (
                'async_insert',
                'distributed_foreground_insert',
                'wait_for_async_insert'
            )
            ORDER BY name
            """
        ).result_rows
    finally:
        client.close()

    user = str(rows[0][0]) if rows else ""
    actual = {str(name): str(value) for _user, name, value in rows}
    invalid = [
        f"{name}={value}"
        for name, value in expected.items()
        if actual.get(name) != value
    ]
    if invalid:
        required = ", ".join(invalid)
        current = ", ".join(
            f"{name}={actual.get(name, 'missing')}" for name in expected
        )
        raise RuntimeError(
            f"ClickHouse ingest profile must set {required}; current settings: {current}"
        )
    return {"user": user, "settings": actual}


def load_config(path: str) -> dict[str, Any]:
    with Path(path).open("rb") as file:
        config = tomllib.load(file)
    required_sections = {"analysis", "company", "eval"}
    if not required_sections.issubset(config):
        raise ValueError(f"config must contain {sorted(required_sections)}")
    return config


def load_codex_evaluator(
    config_path: str,
    auth_path: str,
    eval_config: dict[str, object],
) -> dict[str, str]:
    with Path(config_path).open("rb") as file:
        codex = tomllib.load(file)
    auth = json.loads(Path(auth_path).read_text(encoding="utf-8"))
    provider_name = str(codex.get("model_provider", ""))
    providers = codex.get("model_providers", {})
    provider = providers.get(provider_name, {}) if isinstance(providers, dict) else {}
    if not provider_name or not isinstance(provider, dict):
        raise RuntimeError("Codex model provider is not configured")
    if provider.get("wire_api") != "responses":
        raise RuntimeError("Codex model provider must use the Responses API")
    api_key = str(auth.get("OPENAI_API_KEY", "")).strip()
    if not api_key:
        raise RuntimeError("Codex API key is not configured")
    return {
        "base_url": str(provider.get("base_url", "")).strip(),
        "model": str(codex.get("model", "")).strip(),
        "api_key": api_key,
        "model_provider": provider_name,
        "provider": str(eval_config["provider"]),
        "reasoning": str(eval_config.get("reasoning", "medium")),
        "service_tier": str(codex.get("service_tier", "")),
        "command": str(eval_config.get("command", "pi")),
    }


def apply_schema(config: dict[str, object]) -> None:
    schema_file = os.getenv("CLICKHOUSE_SCHEMA_FILE", "distributed_schema.sql")
    schema_path = Path(schema_file)
    if not schema_path.is_absolute():
        schema_path = HERE / schema_path
    statements = [
        statement.strip()
        for statement in schema_path.read_text(encoding="utf-8").split(";")
        if statement.strip()
    ]
    client = clickhouse_client(config)
    try:
        for statement in statements:
            table = re.match(
                r"CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+([A-Za-z_][A-Za-z0-9_]*)\.([A-Za-z_][A-Za-z0-9_]*)",
                statement,
                re.IGNORECASE,
            )
            if table and " ON CLUSTER " not in statement.upper():
                database, name = table.groups()
                if int(client.command(f"EXISTS TABLE `{database}`.`{name}`")):
                    continue
            client.command(statement)
    finally:
        client.close()


def write_dicts(
    ch: Any,
    database: str,
    table: str,
    columns: list[str],
    rows: list[dict[str, object]],
) -> int:
    if not rows:
        return 0
    ch.insert(
        table,
        [tuple(row[column] for column in columns) for row in rows],
        column_names=columns,
        database=database,
    )
    return len(rows)


def split_windows(start: datetime, end: datetime, minutes: int = 5) -> list[tuple[str, str]]:
    if end <= start:
        raise ValueError("window end must be after window start")
    result = []
    cursor = start
    step = timedelta(minutes=minutes)
    while cursor < end:
        next_cursor = min(end, cursor + step)
        result.append((cursor.isoformat(sep=" "), next_cursor.isoformat(sep=" ")))
        cursor = next_cursor
    return result


def source_start(config: dict[str, object], requested_start: datetime, end: datetime) -> datetime:
    ch = clickhouse_client(config)
    try:
        row = ch.query(
            """
            SELECT min(Timestamp)
            FROM default.otel_logs
            PREWHERE Timestamp < parseDateTime64BestEffort(
                {window_end:String}, 9, 'Asia/Shanghai'
            )
            AND ServiceName = 'new-api'
            WHERE EventName = 'llm.interaction'
            """,
            parameters={"window_end": end.isoformat(sep=" ")},
        ).first_row
    finally:
        ch.close()
    first = row[0]
    if first is None:
        return requested_start
    if first.tzinfo is None:
        first = first.replace(tzinfo=timezone.utc)
    return max(requested_start, first.astimezone(requested_start.tzinfo))


def normalize_otel_row(row: tuple[object, ...]) -> dict[str, object]:
    (
        event_time,
        trace_id,
        span_id,
        trace_flags,
        severity_text,
        severity_number,
        service_name,
        body,
        resource_schema_url,
        resource_attributes,
        scope_schema_url,
        scope_name,
        scope_version,
        scope_attributes,
        log_attributes,
        event_name,
    ) = row
    if not isinstance(event_time, datetime):
        raise ValueError("OTel Timestamp must be a datetime")
    if event_time.tzinfo is None:
        event_time = event_time.replace(tzinfo=LOCAL_TIMEZONE)
    attributes = dict(log_attributes or {})
    request_id = str(attributes.get("request_id") or "")
    source_key = request_id or stable_hash(event_time, trace_id, span_id, body)
    return {
        "event_date": event_time.astimezone(LOCAL_TIMEZONE).date(),
        "event_time": event_time,
        "source_key": source_key,
        "request_id": request_id,
        "trace_id": str(trace_id or ""),
        "span_id": str(span_id or ""),
        "trace_flags": int(trace_flags or 0),
        "severity_text": str(severity_text or ""),
        "severity_number": int(severity_number or 0),
        "service_name": str(service_name or ""),
        "body": str(body or ""),
        "resource_schema_url": str(resource_schema_url or ""),
        "resource_attributes": dict(resource_attributes or {}),
        "scope_schema_url": str(scope_schema_url or ""),
        "scope_name": str(scope_name or ""),
        "scope_version": str(scope_version or ""),
        "scope_attributes": dict(scope_attributes or {}),
        "log_attributes": attributes,
        "event_name": str(event_name or ""),
    }


def write_new_otel_rows(
    state_client: Any,
    write_client: Any | None,
    rows: list[dict[str, object]],
) -> tuple[int, int]:
    if not rows:
        return 0, 0
    existing = {
        str(row[0])
        for row in state_client.query(
            """
            SELECT source_key
            FROM ods.new_api_otel_logs
            WHERE source_key IN {source_keys:Array(String)}
            """,
            parameters={"source_keys": [str(row["source_key"]) for row in rows]},
            settings={"max_threads": 1},
        ).result_rows
    }
    pending = [row for row in rows if row["source_key"] not in existing]
    written = 0
    if write_client is not None:
        written = write_dicts(write_client, "ods", "new_api_otel_logs", ODS_COLUMNS, pending)
    return written, len(existing)


@ray.remote(num_cpus=1)
def sync_otel_partition(
    partition_id: int,
    windows: list[tuple[str, str]],
    source_connection: dict[str, object],
    warehouse_connection: dict[str, object],
    write_connection: dict[str, object] | None,
    batch_size: int,
) -> dict[str, object]:
    configure_logging()
    log_event(
        logging.INFO,
        "otel_partition_started",
        partition_id=partition_id,
        window_count=len(windows),
    )
    source = clickhouse_client(source_connection)
    state = clickhouse_client(warehouse_connection)
    writer = clickhouse_client(write_connection) if write_connection else None
    source_rows = 0
    written_rows = 0
    skipped_existing = 0
    try:
        for window_start, window_end in windows:
            source_ids = [
                str(row[0])
                for row in source.query(
                    SOURCE_IDS_QUERY,
                    parameters={"window_start": window_start, "window_end": window_end},
                    settings={"max_threads": 1},
                ).result_rows
            ]
            candidate_ids = sorted(set(source_ids).difference({""}))
            existing_ids: set[str] = set()
            for offset in range(0, len(candidate_ids), RAW_ID_BATCH_SIZE):
                existing_ids.update(
                    str(row[0])
                    for row in state.query(
                        """
                        SELECT request_id
                        FROM ods.new_api_otel_logs
                        WHERE request_id IN {request_ids:Array(String)}
                        """,
                        parameters={
                            "request_ids": candidate_ids[offset : offset + RAW_ID_BATCH_SIZE]
                        },
                        settings={"max_threads": 1},
                    ).result_rows
                )
            skipped_existing += len(existing_ids)
            missing_ids = [value for value in candidate_ids if value not in existing_ids]
            batches = [
                missing_ids[offset : offset + RAW_ID_BATCH_SIZE]
                for offset in range(0, len(missing_ids), RAW_ID_BATCH_SIZE)
            ]
            if "" in source_ids:
                batches = batches or [[]]
            for batch_index, request_ids in enumerate(batches):
                pending: list[dict[str, object]] = []
                with source.query_rows_stream(
                    SOURCE_RAW_QUERY,
                    parameters={
                        "window_start": window_start,
                        "window_end": window_end,
                        "request_ids": request_ids,
                        "include_missing": int("" in source_ids and batch_index == 0),
                    },
                    settings={
                        "max_threads": 1,
                        "max_block_size": RAW_BLOCK_SIZE,
                        "preferred_block_size_bytes": 4 * 1024 * 1024,
                    },
                ) as stream:
                    for raw_row in stream:
                        pending.append(normalize_otel_row(raw_row))
                        source_rows += 1
                        if len(pending) >= batch_size:
                            written, skipped = write_new_otel_rows(state, writer, pending)
                            written_rows += written
                            skipped_existing += skipped
                            pending.clear()
                written, skipped = write_new_otel_rows(state, writer, pending)
                written_rows += written
                skipped_existing += skipped
    finally:
        source.close()
        state.close()
        if writer is not None:
            writer.close()
    summary = {
        "hostname": socket.gethostname(),
        "partition_id": partition_id,
        "source_rows": source_rows,
        "written_rows": written_rows,
        "skipped_existing": skipped_existing,
    }
    log_event(logging.INFO, "otel_partition_finished", **summary)
    return summary


@ray.remote(num_cpus=1)
def ingest_partition(
    partition_id: int,
    windows: list[tuple[str, str]],
    query_connection: dict[str, object],
    state_connection: dict[str, object],
    write_connection: dict[str, object] | None,
    batch_size: int,
) -> dict[str, object]:
    configure_logging()
    log_event(
        logging.INFO,
        "request_partition_started",
        partition_id=partition_id,
        window_count=len(windows),
    )
    query_client = clickhouse_client(query_connection)
    state_client = clickhouse_client(state_connection)
    write_client = clickhouse_client(write_connection) if write_connection else None
    try:
        seen: set[str] = set()
        output: list[dict[str, object]] = []
        source_rows = 0
        normalized_rows = 0
        skipped_existing = 0
        invalid_rows = 0
        for window_index, (window_start, window_end) in enumerate(windows, 1):
            source_ids = [
                str(row[0])
                for row in query_client.query(
                    ODS_IDS_QUERY,
                    parameters={"window_start": window_start, "window_end": window_end},
                    settings={"max_threads": 1},
                ).result_rows
            ]
            source_rows += len(source_ids)
            candidate_ids = sorted(set(source_ids).difference({""}))
            existing_ids: set[str] = set()
            for offset in range(0, len(candidate_ids), RAW_ID_BATCH_SIZE):
                id_batch = candidate_ids[offset : offset + RAW_ID_BATCH_SIZE]
                existing_ids.update(
                    str(row[0])
                    for row in state_client.query(
                        """
                        SELECT request_id
                        FROM dwd.llm_request
                        WHERE request_id IN {request_ids:Array(String)}
                        """,
                        parameters={"request_ids": id_batch},
                        settings={"max_threads": 1},
                    ).result_rows
                )
            missing_ids = [request_id for request_id in candidate_ids if request_id not in existing_ids]
            skipped_existing += len(existing_ids)
            seen.update(existing_ids)
            batches = [
                missing_ids[offset : offset + RAW_ID_BATCH_SIZE]
                for offset in range(0, len(missing_ids), RAW_ID_BATCH_SIZE)
            ]
            if "" in source_ids and not batches:
                batches = [[]]
            for batch_index, request_ids in enumerate(batches):
                parameters = {
                    "window_start": window_start,
                    "window_end": window_end,
                    "request_ids": request_ids,
                    "include_missing": int("" in source_ids and batch_index == 0),
                }
                with query_client.query_rows_stream(
                    RAW_QUERY,
                    parameters=parameters,
                    settings={
                        "max_threads": 1,
                        "max_block_size": RAW_BLOCK_SIZE,
                        "preferred_block_size_bytes": 4 * 1024 * 1024,
                    },
                ) as stream:
                    for timestamp, body, attributes in stream:
                        try:
                            row = normalize_request(timestamp, body, attributes)
                        except (json.JSONDecodeError, TypeError, ValueError) as error:
                            invalid_rows += 1
                            log_event(
                                logging.WARNING,
                                "request_normalization_failed",
                                partition_id=partition_id,
                                window_start=window_start,
                                error=str(error)[:500],
                            )
                            continue
                        request_id = str(row["request_id"])
                        if request_id in seen:
                            skipped_existing += 1
                            continue
                        seen.add(request_id)
                        normalized_rows += 1
                        output.append(row)
                        if write_client and len(output) >= batch_size:
                            write_dicts(write_client, "dwd", "llm_request", REQUEST_COLUMNS, output)
                            output.clear()
            if window_index % PROGRESS_INTERVAL == 0:
                log_event(
                    logging.INFO,
                    "request_partition_progress",
                    partition_id=partition_id,
                    windows=window_index,
                    source_rows=source_rows,
                    normalized_rows=normalized_rows,
                )
        written_rows = normalized_rows if write_client else 0
        if write_client:
            write_dicts(write_client, "dwd", "llm_request", REQUEST_COLUMNS, output)
        summary = {
            "hostname": socket.gethostname(),
            "source_rows": source_rows,
            "normalized_rows": normalized_rows,
            "written_rows": written_rows,
            "skipped_existing": skipped_existing,
            "invalid_rows": invalid_rows,
        }
        log_event(logging.INFO, "request_partition_finished", **summary)
        return summary
    finally:
        query_client.close()
        state_client.close()
        if write_client:
            write_client.close()


@ray.remote(num_cpus=1)
def turn_partition(
    partition_id: int,
    partition_count: int,
    window_start: str,
    window_end: str,
    query_connection: dict[str, object],
    write_connection: dict[str, object] | None,
    excluded_user_ids: list[int],
    force: bool,
    batch_size: int,
) -> dict[str, object]:
    configure_logging()
    log_event(
        logging.INFO,
        "turn_partition_started",
        partition_id=partition_id,
        partition_count=partition_count,
        window_start=window_start,
        window_end=window_end,
    )
    query_client = clickhouse_client(query_connection)
    try:
        candidates = query_client.query(
            CANDIDATE_TURNS_QUERY,
            parameters={
                "window_start": window_start,
                "window_end": window_end,
                "partition_count": partition_count,
                "partition_id": partition_id,
            },
            settings={"max_threads": 1},
        ).result_rows
        turn_keys = [f"{session_id}\x00{turn_id}" for session_id, turn_id in candidates]
        if not turn_keys:
            summary = {
                "hostname": socket.gethostname(),
                "candidate_turns": 0,
                "eligible_turns": 0,
                "written_turns": 0,
                "written_events": 0,
                "skipped_unchanged": 0,
                "excluded_turns": 0,
            }
            log_event(logging.INFO, "turn_partition_finished", **summary)
            return summary
        requests = []
        for offset in range(0, len(turn_keys), 128):
            requests.extend(
                query_client.query(
                    TURN_REQUESTS_QUERY,
                    parameters={
                        "turn_keys": turn_keys[offset : offset + 128],
                        "window_end": window_end,
                    },
                    settings={"max_threads": 1},
                ).named_results()
            )
        grouped: dict[tuple[str, str], list[dict[str, object]]] = defaultdict(list)
        for request in requests:
            grouped[(str(request["session_id"]), str(request["turn_id"]))].append(request)
        candidate_turn_keys = [stable_hash(session_id, turn_id) for session_id, turn_id in candidates]
        existing = {
            str(row[0]): str(row[1])
            for row in query_client.query(
                """
                SELECT turn_key, argMax(input_hash, processed_at)
                FROM dws.llm_turn
                WHERE turn_key IN {turn_keys:Array(String)}
                GROUP BY turn_key
                """,
                parameters={"turn_keys": candidate_turn_keys},
                settings={"max_threads": 1},
            ).result_rows
        }
        session_ids = sorted({str(session_id) for session_id, _turn_id in candidates})
        prior_sequences = {
            str(row[0]): int(row[1])
            for row in query_client.query(
                """
                SELECT session_id, max(turn_seq)
                FROM dws.llm_turn
                WHERE session_id IN {session_ids:Array(String)}
                AND finished_at < parseDateTime64BestEffort(
                    {window_start:String}, 9, 'Asia/Shanghai'
                )
                GROUP BY session_id
                """,
                parameters={
                    "session_ids": session_ids,
                    "window_start": window_start,
                },
                settings={"max_threads": 1},
            ).result_rows
        }
    finally:
        query_client.close()

    turns: list[dict[str, object]] = []
    events_by_turn: dict[str, list[dict[str, object]]] = {}
    excluded_turns = 0
    for group in grouped.values():
        turn, events = build_turn(group)
        if turn is None:
            continue
        turn_key = str(turn["turn_key"])
        events_by_turn[turn_key] = events
        if int(turn["user_id"]) in excluded_user_ids:
            excluded_turns += 1
            continue
        turns.append(turn)

    assign_turn_sequences(turns)
    for turn in turns:
        turn["turn_seq"] = int(turn["turn_seq"]) + prior_sequences.get(str(turn["session_id"]), 0)
    changed = [
        turn
        for turn in turns
        if force or existing.get(str(turn["turn_key"])) != str(turn["input_hash"])
    ]
    changed_events = [
        event
        for turn in changed
        for event in events_by_turn[str(turn["turn_key"])]
    ]
    written_turns = 0
    written_events = 0
    if write_connection:
        write_client = clickhouse_client(write_connection)
        try:
            for offset in range(0, len(changed_events), batch_size):
                written_events += write_dicts(
                    write_client,
                    "dwd",
                    "llm_turn_event",
                    EVENT_COLUMNS,
                    changed_events[offset : offset + batch_size],
                )
            for offset in range(0, len(changed), batch_size):
                written_turns += write_dicts(
                    write_client,
                    "dws",
                    "llm_turn",
                    TURN_COLUMNS,
                    changed[offset : offset + batch_size],
                )
        finally:
            write_client.close()
    summary = {
        "hostname": socket.gethostname(),
        "candidate_turns": len(grouped),
        "eligible_turns": len(turns),
        "written_turns": written_turns,
        "written_events": written_events,
        "skipped_unchanged": len(turns) - len(changed),
        "excluded_turns": excluded_turns,
    }
    log_event(logging.INFO, "turn_partition_finished", **summary)
    return summary


def repair_prompt(error: str) -> str:
    return (
        "上一个输出不符合要求。请依据原始证据修复所有字段、枚举和布尔类型；"
        f"具体错误：{error}。中文字段使用简体中文，只返回 JSON。"
    )


def eval_partition(
    partition_id: int,
    partition_count: int,
    window_start: str,
    window_end: str,
    query_connection: dict[str, object],
    write_connection: dict[str, object] | None,
    evaluator: dict[str, str],
    eval_name: str,
    eval_version: str,
    company: dict[str, object],
    limits: dict[str, int],
    request_timeout: int,
    force: bool,
    dry_run: bool,
    batch_size: int,
    target_turn_keys: list[str],
    evaluator_client: PiRpcEvaluator,
) -> dict[str, object]:
    configure_logging()
    log_event(
        logging.INFO,
        "eval_partition_started",
        partition_id=partition_id,
        partition_count=partition_count,
        window_start=window_start,
        window_end=window_end,
    )
    query_client = clickhouse_client(query_connection)
    try:
        candidates = list(
            query_client.query(
                EVAL_CANDIDATE_TURNS_QUERY,
                parameters={
                    "window_start": window_start,
                    "window_end": window_end,
                    "partition_count": partition_count,
                    "partition_id": partition_id,
                },
                settings={"max_threads": 1},
            ).named_results()
        )
        selected_keys = set(target_turn_keys)
        if selected_keys:
            candidates = [
                turn for turn in candidates if str(turn["turn_key"]) in selected_keys
            ]
        if not candidates:
            summary = {
                "hostname": socket.gethostname(),
                "source_turns": 0,
                "completed": 0,
                "failed": 0,
                "previewed": 0,
                "written": 0,
                "skipped_unchanged": 0,
                "prompt_chars": 0,
                "max_prompt_chars": 0,
                "truncated_inputs": 0,
            }
            log_event(logging.INFO, "eval_partition_finished", **summary)
            return summary

        candidate_keys = {str(turn["turn_key"]) for turn in candidates}
        session_ids = sorted({str(turn["session_id"]) for turn in candidates})
        turns = list(
            query_client.query(
                SESSION_TURNS_QUERY,
                parameters={
                    "session_ids": session_ids,
                    "window_end": window_end,
                },
                settings={"max_threads": 1},
            ).named_results()
        )
        events = list(
            query_client.query(
                SESSION_EVENTS_QUERY,
                parameters={
                    "session_ids": session_ids,
                    "window_end": window_end,
                },
                settings={"max_threads": 1},
            ).named_results()
        )
        existing = {
            (str(row[0]), str(row[1]))
            for row in query_client.query(
                """
                SELECT entity_id, input_hash
                FROM dws.llm_eval
                WHERE eval_name = {eval_name:String}
                AND eval_version = {eval_version:String}
                AND evaluator_model = {evaluator_model:String}
                AND eval_status = 'completed'
                AND entity_id IN {entity_ids:Array(String)}
                """,
                parameters={
                    "eval_name": eval_name,
                    "eval_version": eval_version,
                    "evaluator_model": evaluator["model"],
                    "entity_ids": sorted(candidate_keys),
                },
                settings={"max_threads": 1},
            ).result_rows
        }
    finally:
        query_client.close()

    events_by_turn: dict[tuple[str, str], list[dict[str, object]]] = defaultdict(list)
    for event in events:
        events_by_turn[(str(event["session_id"]), str(event["turn_id"]))].append(event)
    history_by_session: dict[str, list[dict[str, object]]] = defaultdict(list)
    targets = []
    for turn in turns:
        for field in ("started_at", "finished_at"):
            value = turn[field]
            if value.tzinfo is None:
                turn[field] = value.replace(tzinfo=timezone.utc)
        turn_events = events_by_turn[(str(turn["session_id"]), str(turn["turn_id"]))]
        final_answers = [
            str(event["text"])
            for event in turn_events
            if event["event_type"] == "assistant_final"
        ]
        turn["final_response"] = final_answers[-1] if final_answers else ""
        has_user_input = any(
            event["event_type"] == "user_input"
            and input_origin(
                str(event.get("input_source", "")),
                str(event.get("text", "")),
            ) in {"human", "user_automation"}
            for event in turn_events
        )
        if (
            str(turn["turn_key"]) in candidate_keys
            and has_user_input
            and is_reportable_input(str(turn["user_input_text"]))
        ):
            targets.append(turn)
        history_by_session[str(turn["session_id"])].append(turn)

    output: list[dict[str, object]] = []
    write_client = clickhouse_client(write_connection) if write_connection else None
    written = 0
    skipped_unchanged = 0
    failed = 0
    previewed = 0
    completed = 0
    prompt_chars = 0
    max_prompt_chars = 0
    truncated_inputs = 0
    for index, turn in enumerate(targets, 1):
        session_history = history_by_session[str(turn["session_id"])]
        context_history, context_kind = select_context(
            turn,
            session_history,
            limits["context_turns"],
        )
        turn_events = events_by_turn[(str(turn["session_id"]), str(turn["turn_id"]))]
        messages, evidence_ids, evidence_truncated, evidence_coverage = evaluator_messages(
            turn,
            turn_events,
            context_history,
            company,
            limits,
            context_kind,
        )
        input_hash = stable_hash(
            eval_version,
            json.dumps(
                {
                    key: evaluator.get(key, "")
                    for key in (
                        "provider", "model_provider", "model", "reasoning", "service_tier"
                    )
                },
                sort_keys=True,
            ),
            json.dumps(messages, ensure_ascii=False, sort_keys=True),
        )
        current_prompt_chars = sum(len(message["content"]) for message in messages)
        prompt_chars += current_prompt_chars
        max_prompt_chars = max(max_prompt_chars, current_prompt_chars)
        truncated_inputs += int(evidence_truncated)
        if not force and (str(turn["turn_key"]), input_hash) in existing:
            skipped_unchanged += 1
            continue
        if dry_run:
            previewed += 1
            continue

        status = "completed"
        error_text = ""
        latency_ms = 0
        input_tokens = 0
        output_tokens = 0
        try:
            content, latency_ms = evaluator_client.start_turn(
                messages[0]["content"],
                messages[-1]["content"],
                request_timeout,
            )
            try:
                result = parse_evaluator_output(content, set(evidence_ids))
            except (json.JSONDecodeError, ValueError) as parse_error:
                repaired = content
                for _repair_attempt in range(2):
                    log_event(
                        logging.WARNING,
                        "evaluator_output_repair",
                        partition_id=partition_id,
                        turn_key=str(turn["turn_key"]),
                        attempt=_repair_attempt + 1,
                        error=str(parse_error)[:500],
                    )
                    repaired, repair_latency = evaluator_client.continue_turn(
                        repair_prompt(str(parse_error)),
                        request_timeout,
                    )
                    latency_ms += repair_latency
                    try:
                        result = parse_evaluator_output(repaired, set(evidence_ids))
                        break
                    except (json.JSONDecodeError, ValueError) as next_error:
                        parse_error = next_error
                        if _repair_attempt == 1:
                            raise
            input_tokens, output_tokens = evaluator_client.usage()
            result = normalize_context_resolution(result)
            result = apply_business_overrides(
                result,
                messages[-1]["content"],
                list(company.get("fixed_projects", [])),
            )
            completed += 1
        except Exception as error:
            status = "failed"
            error_text = str(error)[:1000]
            failed += 1
            log_event(
                logging.ERROR,
                "turn_evaluation_failed",
                partition_id=partition_id,
                turn_key=str(turn["turn_key"]),
                error=error_text,
            )
            result = {
                "labels": {}, "scores": {}, "flags": {}, "tags": [], "summary": "",
                "reason": "", "suggestion": "", "evidence_ids": [],
            }

        output.append(
            {
                "event_date": turn["event_date"],
                "eval_at": datetime.now(timezone.utc),
                "entity_type": "turn",
                "entity_id": turn["turn_key"],
                "session_id": turn["session_id"],
                "turn_id": turn["turn_id"],
                "eval_name": eval_name,
                "eval_version": eval_version,
                "eval_status": status,
                "entity_hash": turn["input_hash"],
                "input_hash": input_hash,
                "labels": result["labels"],
                "scores": result["scores"],
                "flags": result["flags"],
                "tags": result["tags"],
                "summary": result["summary"],
                "reason": result["reason"],
                "suggestion": result["suggestion"],
                "evidence_ids": result["evidence_ids"],
                "evidence_truncated": evidence_truncated,
                "evidence_coverage": evidence_coverage,
                "evaluator_model": evaluator["model"],
                "evaluator_provider": evaluator["provider"],
                "evaluator_input_tokens": input_tokens,
                "evaluator_output_tokens": output_tokens,
                "evaluator_latency_ms": latency_ms,
                "evaluator_error": error_text,
            }
        )
        if write_client and len(output) >= batch_size:
            written += write_dicts(
                write_client,
                "dws",
                "llm_eval",
                EVAL_COLUMNS,
                output,
            )
            output.clear()
        if index % PROGRESS_INTERVAL == 0:
            log_event(
                logging.INFO,
                "eval_partition_progress",
                partition_id=partition_id,
                processed=index,
                completed=completed,
                failed=failed,
                skipped_unchanged=skipped_unchanged,
            )

    if write_client:
        written += write_dicts(
            write_client,
            "dws",
            "llm_eval",
            EVAL_COLUMNS,
            output,
        )
        write_client.close()
    summary = {
        "hostname": socket.gethostname(),
        "source_turns": len(targets),
        "completed": completed,
        "failed": failed,
        "previewed": previewed,
        "written": written,
        "skipped_unchanged": skipped_unchanged,
        "prompt_chars": prompt_chars,
        "max_prompt_chars": max_prompt_chars,
        "truncated_inputs": truncated_inputs,
    }
    log_event(logging.INFO, "eval_partition_finished", **summary)
    return summary


@ray.remote(
    num_cpus=0.25,
    resources={"pi_agent": 1},
    max_concurrency=1,
    max_restarts=2,
    max_task_retries=1,
)
class PiEvalActor:
    def __init__(self, evaluator: dict[str, str], request_timeout: int) -> None:
        self.evaluator = evaluator
        self.request_timeout = request_timeout
        self.client = PiRpcEvaluator(evaluator)
        configure_logging()
        log_event(
            logging.INFO,
            "pi_eval_actor_started",
            model=evaluator.get("model", ""),
            request_timeout=request_timeout,
        )

    def run_partition(
        self,
        partition_id: int,
        partition_count: int,
        window_start: str,
        window_end: str,
        query_connection: dict[str, object],
        write_connection: dict[str, object] | None,
        eval_name: str,
        eval_version: str,
        company: dict[str, object],
        limits: dict[str, int],
        force: bool,
        dry_run: bool,
        batch_size: int,
        target_turn_keys: list[str],
    ) -> dict[str, object]:
        log_event(logging.INFO, "pi_eval_actor_partition", partition_id=partition_id)
        return eval_partition(
            partition_id,
            partition_count,
            window_start,
            window_end,
            query_connection,
            write_connection,
            self.evaluator,
            eval_name,
            eval_version,
            company,
            limits,
            self.request_timeout,
            force,
            dry_run,
            batch_size,
            target_turn_keys,
            self.client,
        )


def refresh_daily(
    write_connection: dict[str, object],
    window_start: str,
    window_end: str,
) -> None:
    start_date, end_date = local_date_bounds(window_start, window_end)
    ch = clickhouse_client(write_connection)
    try:
        ch.command(
            """
            INSERT INTO ads.llm_daily
            (
                event_date, user_id, base_model, turn_count, total_tokens,
                inefficient_count, prompt_improvement_count,
                non_work_count, suspected_non_work_count, outside_work_count,
                avg_cache_hit_ratio, avg_duration_ms
            )
            SELECT
                event_date, user_id, base_model, 0, 0, 0, 0, 0, 0, 0, 0, 0
            FROM ads.llm_daily FINAL
            WHERE event_date BETWEEN {start_date:Date} AND {end_date:Date}
            GROUP BY event_date, user_id, base_model
            """,
            parameters={"start_date": start_date, "end_date": end_date},
        )
        ch.command(
            """
            INSERT INTO ads.llm_daily
            (
                event_date, user_id, base_model, turn_count, total_tokens,
                inefficient_count, prompt_improvement_count,
                non_work_count, suspected_non_work_count, outside_work_count,
                avg_cache_hit_ratio, avg_duration_ms
            )
            SELECT
                toDate(finished_at, 'Asia/Shanghai') AS event_date,
                user_id, base_model, count(), sum(total_tokens),
                countIf(is_inefficient),
                countIf(needs_prompt_improvement),
                countIf(work_relevance = 'non_work'),
                countIf(suspected_non_work),
                countIf(non_work_type = 'outside_work'),
                avg(cache_hit_ratio), avg(duration_ms)
            FROM ads.llm_turn_analysis
            WHERE toDate(finished_at, 'Asia/Shanghai')
                BETWEEN {start_date:Date} AND {end_date:Date}
            GROUP BY event_date, user_id, base_model
            """,
            parameters={"start_date": start_date, "end_date": end_date},
        )
    finally:
        ch.close()


def collect_catalog_schemas(
    source_connection: dict[str, object],
    warehouse_connection: dict[str, object],
) -> dict[str, dict[str, object]]:
    clients = {
        "source": clickhouse_client(source_connection),
        "warehouse": clickhouse_client(warehouse_connection),
    }
    try:
        result = {}
        for asset, (location, database, table) in CATALOG_TABLES.items():
            rows = clients[location].query(
                """
                SELECT name, type, comment
                FROM system.columns
                WHERE database = {database:String}
                    AND table = {table:String}
                ORDER BY position
                """,
                parameters={"database": database, "table": table},
            ).result_rows
            if not rows:
                raise RuntimeError(f"Catalog table does not exist: {database}.{table}")
            result[asset] = {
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
        return result
    finally:
        for client in clients.values():
            client.close()


def summarize(items: list[dict[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {
        "workers": dict(sorted(Counter(str(item["hostname"]) for item in items).items()))
    }
    for key in items[0] if items else []:
        if key == "hostname" or not all(isinstance(item.get(key), int) for item in items):
            continue
        values = [int(item[key]) for item in items]
        result[key] = max(values) if key.startswith("max_") else sum(values)
    return result


def select_context(
    turn: dict[str, object],
    session_history: list[dict[str, object]],
    limit: int,
) -> tuple[list[dict[str, object]], str]:
    position = next(
        index
        for index, item in enumerate(session_history)
        if item["turn_key"] == turn["turn_key"]
    )
    if position:
        return session_history[max(0, position - limit):position], "previous"
    return session_history[1:1 + limit], "subsequent"


def main() -> int:
    configure_logging()
    args = parse_args()
    if args.batch_size <= 0:
        raise ValueError("batch-size must be positive")
    if args.partitions < 0:
        raise ValueError("partitions must not be negative")
    load_environment(args.clickhouse_env_file)
    config = load_config(args.config)
    query_connection = clickhouse_connection(
        required_environment("CLICKHOUSE_QUERY_USER"),
        required_environment("CLICKHOUSE_QUERY_PASSWORD"),
        readonly=True,
    )
    write_connection = clickhouse_connection(
        required_environment("CLICKHOUSE_INGEST_USER"),
        required_environment("CLICKHOUSE_INGEST_PASSWORD"),
        "CLICKHOUSE_INGEST_HTTP_URL",
    )
    ingest_profile = validate_ingest_profile(write_connection)
    log_event(
        logging.INFO,
        "clickhouse_ingest_profile_ready",
        **ingest_profile,
    )

    if not args.skip_schema:
        log_event(logging.INFO, "schema_apply_started")
        apply_schema(write_connection)
        log_event(logging.INFO, "schema_apply_finished")
    if args.schema_only:
        log_event(logging.INFO, "pipeline_finished", schema_applied=True)
        return 0

    requested_start = parse_time(args.window_start)
    window_end = parse_time(args.window_end)
    window_start = source_start(query_connection, requested_start, window_end)
    if window_start >= window_end:
        catalog_schemas = collect_catalog_schemas(query_connection, write_connection)
        log_event(logging.INFO, "catalog_schema", schemas=catalog_schemas)
        log_event(logging.INFO, "pipeline_finished", source_requests=0, window_end=args.window_end)
        return 0

    evaluator = {}
    if not args.skip_eval:
        evaluator = load_codex_evaluator(
            args.codex_config,
            args.codex_auth,
            dict(config["eval"]),
        )
        if not all(
            evaluator[key] for key in ("base_url", "model", "api_key", "model_provider")
        ):
            raise RuntimeError("Codex evaluator configuration is incomplete")

    if args.ray_address == "local":
        ray.init(
            include_dashboard=False,
            log_to_driver=True,
            resources={"pi_agent": 1},
        )
    else:
        ray.init(address=args.ray_address, log_to_driver=True)

    pipeline_run_id = str(uuid.uuid4())
    start_text = window_start.isoformat(sep=" ")
    end_text = window_end.isoformat(sep=" ")
    log_event(
        logging.INFO,
        "pipeline_started",
        pipeline_run_id=pipeline_run_id,
        window_start=start_text,
        window_end=end_text,
        skip_request=args.skip_request,
        skip_ods=args.skip_ods,
        skip_turn=args.skip_turn,
        skip_eval=args.skip_eval,
        dry_run=args.dry_run,
    )
    try:
        cpus = max(1, int(ray.cluster_resources().get("CPU", 1)))
        configured_partitions = int(config["analysis"]["partitions"])
        partition_count = min(cpus, args.partitions or configured_partitions)
        partition_count = max(1, partition_count)
        write_target = None if args.dry_run else write_connection

        windows = split_windows(window_start, window_end)
        window_groups = [windows[index::partition_count] for index in range(partition_count)]

        ods_summaries: list[dict[str, object]] = []
        if not args.skip_ods:
            log_event(logging.INFO, "ods_stage_started", partition_count=partition_count)
            ods_summaries = ray.get(
                [
                    sync_otel_partition.options(scheduling_strategy="SPREAD").remote(
                        index,
                        group,
                        query_connection,
                        write_connection,
                        write_target,
                        args.batch_size,
                    )
                    for index, group in enumerate(window_groups)
                ]
            )
            log_event(logging.INFO, "ods_stage_finished", summary=summarize(ods_summaries))

        request_summaries: list[dict[str, object]] = []
        if not args.skip_request:
            log_event(logging.INFO, "request_stage_started", partition_count=partition_count)
            request_summaries = ray.get(
                [
                    ingest_partition.options(scheduling_strategy="SPREAD").remote(
                        index,
                        group,
                        write_connection,
                        write_connection,
                        write_target,
                        args.batch_size,
                    )
                    for index, group in enumerate(window_groups)
                ]
            )
            log_event(logging.INFO, "request_stage_finished", summary=summarize(request_summaries))

        turn_summaries: list[dict[str, object]] = []
        if not args.skip_turn:
            log_event(logging.INFO, "turn_stage_started", partition_count=partition_count)
            turn_summaries = ray.get(
                [
                    turn_partition.options(scheduling_strategy="SPREAD").remote(
                        index,
                        partition_count,
                        start_text,
                        end_text,
                        write_connection,
                        write_target,
                        [int(value) for value in config["analysis"]["excluded_user_ids"]],
                        args.force_turn,
                        args.batch_size,
                    )
                    for index in range(partition_count)
                ]
            )
            log_event(logging.INFO, "turn_stage_finished", summary=summarize(turn_summaries))

        eval_summaries: list[dict[str, object]] = []
        eval_actor_count = 0
        if not args.skip_eval:
            eval_actor_count = int(ray.cluster_resources().get("pi_agent", 0))
            if eval_actor_count < 1:
                raise RuntimeError("No Ray worker exposes the pi_agent resource")
            log_event(logging.INFO, "eval_stage_started", actor_count=eval_actor_count)
            limits = {
                key: int(config["analysis"][key])
                for key in (
                    "context_turns", "max_current_input_chars", "max_context_chars",
                    "max_tool_trace_chars", "max_response_chars",
                )
            }
            actors = [
                PiEvalActor.options(scheduling_strategy="SPREAD").remote(
                    evaluator,
                    args.request_timeout,
                )
                for _ in range(eval_actor_count)
            ]
            eval_summaries = ray.get(
                [
                    actor.run_partition.remote(
                        index,
                        eval_actor_count,
                        start_text,
                        end_text,
                        write_connection,
                        write_target,
                        str(config["eval"]["name"]),
                        str(config["eval"]["version"]),
                        dict(config["company"]),
                        limits,
                        args.force_eval,
                        args.dry_run,
                        args.batch_size,
                        list(args.turn_key),
                    )
                    for index, actor in enumerate(actors)
                ]
            )
            log_event(logging.INFO, "eval_stage_finished", summary=summarize(eval_summaries))
    except Exception:
        log_event(
            logging.ERROR,
            "pipeline_failed",
            pipeline_run_id=pipeline_run_id,
        )
        raise
    finally:
        ray.shutdown()

    if not args.dry_run and not args.skip_daily:
        log_event(logging.INFO, "daily_stage_started")
        refresh_daily(write_connection, start_text, end_text)
        log_event(logging.INFO, "daily_stage_finished")
    catalog_schemas = collect_catalog_schemas(query_connection, write_connection)
    log_event(logging.INFO, "catalog_schema", schemas=catalog_schemas)
    summary = {
        "pipeline_run_id": pipeline_run_id,
        "window_start": start_text,
        "window_end": end_text,
        "partition_count": partition_count,
        "eval_actor_count": eval_actor_count,
        "ods": summarize(ods_summaries) if ods_summaries else {},
        "request": summarize(request_summaries),
        "turn": summarize(turn_summaries),
        "eval": summarize(eval_summaries) if eval_summaries else {},
        "dry_run": args.dry_run,
    }
    log_event(logging.INFO, "pipeline_finished", summary=summary)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as error:
        configure_logging()
        LOGGER.exception("LLM analytics pipeline failed: %s", error)
        raise
