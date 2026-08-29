# LLM Turn Analytics

This pipeline turns `llm.interaction` telemetry into stable ClickHouse datasets
for Grafana and management analysis. Ray performs JSON parsing, turn rebuilding,
evidence compression, semantic evaluation, and ClickHouse writes.

## Data layers

| Layer | Dataset | Grain |
| --- | --- | --- |
| ODS | `default.otel_logs` | Raw telemetry event |
| DWD | `dwd.llm_request` | Model request |
| DWD | `dwd.llm_turn_event` | Ordered turn event |
| DWS | `dws.llm_turn` | Turn facts and workload signals |
| DWS | `dws.llm_eval` | Generic evaluator result |
| ADS | `ads.llm_turn_analysis` | Grafana turn analysis view |
| ADS | `ads.llm_daily` | Grafana daily aggregate |

The source and target ClickHouse connections are independent. Raw
`default.otel_logs` events are read from `CLICKHOUSE_QUERY_HTTP_URL`, while all
DWD, DWS, and ADS writes go to `CLICKHOUSE_INGEST_HTTP_URL`. In the warehouse
cluster, the NUC exposes only Distributed tables and the ADS view; physical
`*_local` tables live on the four workers.

The runtime connection uses the `warehouse` service account. Its
`warehouse_rw` role owns read, write, table DDL, view DDL, truncate, and
optimize privileges within `ods`, `dwd`, `dws`, and `ads`. Database and access
management remain administrative operations. The centrally managed
`warehouse_batch_ingest` settings profile enforces synchronous Distributed
writes with `async_insert=0`, `distributed_foreground_insert=1`, and
`wait_for_async_insert=1`. The pipeline validates these effective settings at
startup and never embeds an account name, password, or session setting.

`ads.llm_turn_analysis.user_input_text` contains all human or user-automation inputs in
the turn after ordered consecutive deduplication. It is not limited to inputs
that need improvement. Use `needs_prompt_improvement`, `prompt_issue_tags`, and
`reason` to identify problematic requests.

The pipeline records token buckets but does not estimate monetary cost. Cost
requires a versioned price table or billing source and is intentionally outside
the current data contract.

The evaluator judges the current turn first. It uses the previous one to three
turns from the same session only when the current evidence is insufficient.
For a session's first turn only, it may use the next one to three turns when
the first turn alone is insufficient. Later evidence is explicitly labeled and
is used only to resolve the request's subject or work relevance.
Token volume is a workload signal, not an efficiency threshold: a low-token
meaningless, accidental, duplicate, or unresolvable request can still be
inefficient. Stable Codex platform prompts such as title generation, approval
transcripts, and internal goal continuation are excluded from ADS reporting.
Pure greetings, availability probes, numeric-only inputs, and question-mark-only
inputs are also excluded because they carry no business meaning.

Company facts live in `config.toml`. Reviewed fixed projects receive a small
classification override: Finance-Agent is personal finance, while the Alcor
device farm is company test infrastructure.

## Idempotency

- Requests use `request_id`.
- Events use a stable `event_id`.
- Turns use `session_id + turn_id` and refresh when their ordered request set changes.
- Evaluations use entity, evaluator, version, model, and compressed evidence hash.

Users listed in `analysis.excluded_user_ids` remain in DWD but are excluded from
new DWS, evaluator, ADS, and Grafana data. Historical backfills should be rebuilt
after changing the list.

## Evaluator configuration

The evaluator runs as one long-lived Pi RPC Actor on each Ray worker. Actors
process turns serially and start a fresh Pi session for every turn. The head
does not run evaluator Actors.

Pi reads the new-api Responses endpoint, model, service tier, and API key from
the local Codex configuration and auth files. The evaluator reasoning level is
set in `config.toml`. Credentials are passed to the worker process at runtime
and are not written into the repository or Pi model configuration.

Each worker exposes `{"pi_agent": 3}` and runs up to three evaluator Actors.
The `pi` executable must be installed on every worker. The provider and model
remain runtime details; table and field names do not depend on either of them.

## Run

Dagster runs this pipeline every day at `00:23 Asia/Shanghai` for the previous
calendar day. Dagster owns the schedule and run status, and submits the driver
to Ray through the Ray Jobs API. The analysis code is mounted read-only at
`/opt/jobs/llm_turn_analysis` in the Ray head container.

Submit the complete half-open window through Ray Jobs. The submission client
runs on the host, while the driver runs inside the Ray head container:

```bash
bash run_pipeline.sh \
  '2026-08-24 00:00:00+08:00' \
  '2026-08-27 00:00:00+08:00'
```

The command uses Ray's record log format and streams the driver log. Worker
progress and evaluator failures are forwarded because the pipeline enables
`log_to_driver=True`. For a detached run, keep the submission id and inspect
the same driver log later:

```bash
/opt/ray/.venv/bin/ray job submit \
  --address http://127.0.0.1:8265 \
  --submission-id llm-turn-20260827 \
  --no-wait \
  --log-style record \
  --runtime-env-json '{"env_vars":{"RAY_DEDUP_LOGS":"0"}}' \
  --working-dir . \
  -- python pipeline.py --from '2026-08-27 00:00:00+08:00' \
    --to '2026-08-28 00:00:00+08:00' \
    --clickhouse-env-file /ray/home/llm-analysis/clickhouse.env \
    --skip-schema

/opt/ray/.venv/bin/ray job logs \
  --address http://127.0.0.1:8265 \
  --follow llm-turn-20260827
```

Each stage emits JSON events, and Ray adds the task or Actor context. Failed
normalization, evaluator calls, parse repairs, partition summaries, and the
final pipeline summary are logged to stdout. Ray log deduplication is disabled
for this job so individual turn failures remain visible through `ray job logs`
and the Ray Dashboard Jobs view. Credentials and request contents are never
included in these logs.

Preview source coverage and compressed evaluator input without external calls
or ClickHouse writes by submitting the same entrypoint with `--dry-run`:

```bash
/opt/ray/.venv/bin/ray job submit \
  --address http://127.0.0.1:8265 \
  --working-dir . \
  -- python pipeline.py \
    --from '2026-08-24 00:00:00+08:00' \
    --to '2026-08-27 00:00:00+08:00' \
    --clickhouse-env-file /ray/home/llm-analysis/clickhouse.env \
    --skip-schema \
    --dry-run
```

Use `--skip-request`, `--skip-turn`, `--skip-eval`, or `--skip-daily` only when
resuming a partially completed run. Completed unchanged data is skipped by
default, so normal reruns do not require special flags.

Use repeated `--turn-key` arguments to re-evaluate a small reviewed set without
scanning it through the evaluator again:

```bash
/opt/ray/.venv/bin/ray job submit \
  --address http://127.0.0.1:8265 \
  --working-dir . \
  -- python pipeline.py \
    --from '2026-08-26 00:00:00+08:00' \
    --to '2026-08-27 00:00:00+08:00' \
    --clickhouse-env-file /ray/home/llm-analysis/clickhouse.env \
    --skip-schema \
    --skip-request --skip-turn --skip-daily --force-eval \
    --turn-key '<turn_key>'
```

## Tests

```bash
cd /data/stacks/new-api/src/analytics/llm_turn_analysis
/opt/ray/.venv/bin/python -m unittest test_pipeline.py -v
```
