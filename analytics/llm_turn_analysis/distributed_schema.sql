CREATE TABLE IF NOT EXISTS ods.new_api_otel_logs_local ON CLUSTER warehouse
(
    event_date Date,
    event_time DateTime64(9, 'UTC'),
    synced_at DateTime64(3, 'UTC') DEFAULT now64(3),
    source_key String,
    request_id String,
    trace_id String,
    span_id String,
    trace_flags UInt8,
    severity_text LowCardinality(String),
    severity_number UInt8,
    service_name LowCardinality(String),
    body String CODEC(ZSTD(3)),
    resource_schema_url String,
    resource_attributes Map(String, String),
    scope_schema_url String,
    scope_name String,
    scope_version String,
    scope_attributes Map(String, String),
    log_attributes Map(String, String),
    event_name LowCardinality(String)
)
ENGINE = ReplacingMergeTree(synced_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY source_key;

CREATE TABLE IF NOT EXISTS ods.new_api_otel_logs
(
    event_date Date,
    event_time DateTime64(9, 'UTC'),
    synced_at DateTime64(3, 'UTC') DEFAULT now64(3),
    source_key String,
    request_id String,
    trace_id String,
    span_id String,
    trace_flags UInt8,
    severity_text LowCardinality(String),
    severity_number UInt8,
    service_name LowCardinality(String),
    body String CODEC(ZSTD(3)),
    resource_schema_url String,
    resource_attributes Map(String, String),
    scope_schema_url String,
    scope_name String,
    scope_version String,
    scope_attributes Map(String, String),
    log_attributes Map(String, String),
    event_name LowCardinality(String)
)
ENGINE = Distributed(
    'warehouse',
    'ods',
    'new_api_otel_logs_local',
    cityHash64(source_key)
);

CREATE TABLE IF NOT EXISTS dwd.llm_request_local ON CLUSTER warehouse
(
    event_date Date,
    event_time DateTime64(9, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
    request_id String,
    response_id String,
    session_id String,
    turn_id String,
    root_turn_id String,
    user_id UInt64,
    user String,
    api LowCardinality(String),
    protocol LowCardinality(String),
    provider LowCardinality(String),
    model LowCardinality(String),
    status_code UInt16,
    interaction_status LowCardinality(String),
    input_source LowCardinality(String),
    input_origin LowCardinality(String),
    user_text String CODEC(ZSTD(3)),
    response_text String CODEC(ZSTD(3)),
    reasoning_summary String CODEC(ZSTD(3)),
    input_tokens UInt64,
    cached_input_tokens UInt64,
    cache_write_tokens UInt64,
    output_tokens UInt64,
    reasoning_output_tokens UInt64,
    duration_ms UInt64,
    ttft_ms UInt64,
    request_tool_names Array(String),
    called_tool_names Array(String),
    request_tool_count UInt16,
    called_tool_count UInt16,
    event_payload String CODEC(ZSTD(3)),
    quality_flags Array(String)
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY request_id;

CREATE TABLE IF NOT EXISTS dwd.llm_request
ENGINE = Distributed('warehouse', 'dwd', 'llm_request_local', cityHash64(request_id))
AS SELECT * FROM cluster('warehouse', 'dwd', 'llm_request_local') LIMIT 0;

CREATE TABLE IF NOT EXISTS dwd.llm_turn_event_local ON CLUSTER warehouse
(
    event_date Date,
    event_time DateTime64(9, 'UTC'),
    ingested_at DateTime64(3, 'UTC') DEFAULT now64(3),
    event_id String,
    session_id String,
    turn_id String,
    request_id String,
    event_seq UInt32,
    event_type LowCardinality(String),
    input_source LowCardinality(String),
    input_origin LowCardinality(String),
    text String CODEC(ZSTD(3)),
    tool_name String,
    tool_status LowCardinality(String),
    truncated Bool,
    input_tokens UInt64,
    output_tokens UInt64,
    evidence_id String
)
ENGINE = ReplacingMergeTree(ingested_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY event_id;

CREATE TABLE IF NOT EXISTS dwd.llm_turn_event
ENGINE = Distributed('warehouse', 'dwd', 'llm_turn_event_local', cityHash64(session_id))
AS SELECT * FROM cluster('warehouse', 'dwd', 'llm_turn_event_local') LIMIT 0;

CREATE TABLE IF NOT EXISTS dws.llm_turn_local ON CLUSTER warehouse
(
    event_date Date,
    processed_at DateTime64(3, 'UTC') DEFAULT now64(3),
    turn_key String,
    input_hash String,
    session_id String,
    turn_id String,
    root_turn_id String,
    turn_seq UInt32,
    user_id UInt64,
    started_at DateTime64(9, 'UTC'),
    finished_at DateTime64(9, 'UTC'),
    base_model LowCardinality(String),
    models Array(String),
    providers Array(String),
    input_count UInt32,
    tool_event_count UInt32,
    response_count UInt32,
    interaction_count UInt32,
    declared_tool_count UInt32,
    called_tool_count UInt32,
    input_tokens UInt64,
    cache_read_input_tokens UInt64,
    cache_write_input_tokens UInt64,
    uncached_input_tokens UInt64,
    output_tokens UInt64,
    reasoning_output_tokens UInt64,
    visible_output_tokens UInt64,
    total_tokens UInt64,
    cache_hit_ratio Float64,
    duration_ms UInt64,
    high_input_tokens Bool,
    high_interaction_count Bool,
    long_turn_duration Bool,
    low_cache_hit_ratio Bool,
    tools_declared_not_called Bool,
    workload_flags Array(String),
    input_coverage Float64,
    evidence_truncated Bool,
    user_input_text String CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree(processed_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY turn_key;

CREATE TABLE IF NOT EXISTS dws.llm_turn
ENGINE = Distributed('warehouse', 'dws', 'llm_turn_local', cityHash64(session_id))
AS SELECT * FROM cluster('warehouse', 'dws', 'llm_turn_local') LIMIT 0;

CREATE TABLE IF NOT EXISTS dws.llm_eval_local ON CLUSTER warehouse
(
    event_date Date,
    eval_at DateTime64(3, 'UTC') DEFAULT now64(3),
    entity_type LowCardinality(String),
    entity_id String,
    session_id String,
    turn_id String,
    eval_name LowCardinality(String),
    eval_version LowCardinality(String),
    eval_status LowCardinality(String),
    entity_hash String,
    input_hash String,
    labels Map(String, String),
    scores Map(String, Float64),
    flags Map(String, Bool),
    tags Array(String),
    summary String CODEC(ZSTD(3)),
    reason String CODEC(ZSTD(3)),
    suggestion String CODEC(ZSTD(3)),
    evidence_ids Array(String),
    evidence_truncated Bool,
    evidence_coverage Float64,
    evaluator_model LowCardinality(String),
    evaluator_provider LowCardinality(String),
    evaluator_input_tokens UInt64,
    evaluator_output_tokens UInt64,
    evaluator_latency_ms UInt64,
    evaluator_error String CODEC(ZSTD(3))
)
ENGINE = ReplacingMergeTree(eval_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (entity_type, entity_id, eval_name, eval_version, input_hash);

CREATE TABLE IF NOT EXISTS dws.llm_eval
ENGINE = Distributed('warehouse', 'dws', 'llm_eval_local', cityHash64(session_id))
AS SELECT * FROM cluster('warehouse', 'dws', 'llm_eval_local') LIMIT 0;

CREATE OR REPLACE VIEW ads.llm_turn_analysis SQL SECURITY DEFINER AS
SELECT
    t.event_date, t.session_id, t.turn_id, t.turn_seq, t.user_id,
    t.started_at AS event_time, t.finished_at, t.user_input_text,
    t.input_count, t.base_model, t.total_tokens,
    t.cache_hit_ratio, t.duration_ms, t.high_input_tokens,
    t.high_interaction_count, t.long_turn_duration, t.low_cache_hit_ratio,
    t.tools_declared_not_called, t.workload_flags,
    e.labels['work_relevance'] AS work_relevance,
    e.labels['business_domain'] AS business_domain,
    e.labels['primary_topic'] AS primary_topic,
    arrayMap(x -> substring(x, 7), arrayFilter(x -> startsWith(x, 'topic:'), e.tags)) AS topic_tags,
    e.labels['prompt_quality'] AS prompt_quality,
    arrayMap(x -> substring(x, 14), arrayFilter(x -> startsWith(x, 'prompt_issue:'), e.tags)) AS prompt_issue_tags,
    e.labels['avoidable_waste'] AS avoidable_waste,
    e.labels['waste_cause'] AS waste_cause,
    e.labels['waste_severity'] AS waste_severity,
    e.flags['suspected_non_work'] AS suspected_non_work,
    e.labels['non_work_type'] AS non_work_type,
    e.labels['outcome'] AS outcome,
    e.labels['eval_confidence'] AS eval_confidence,
    e.flags['is_inefficient'] AS is_inefficient,
    e.flags['needs_prompt_improvement'] AS needs_prompt_improvement,
    e.reason, e.suggestion AS better_request
FROM
(
    SELECT * FROM dws.llm_turn FINAL
) AS t
INNER JOIN
(
    SELECT
        entity_id,
        entity_hash,
        argMax(eval_status, eval_at) AS eval_status,
        argMax(labels, eval_at) AS labels,
        argMax(flags, eval_at) AS flags,
        argMax(tags, eval_at) AS tags,
        argMax(reason, eval_at) AS reason,
        argMax(suggestion, eval_at) AS suggestion
    FROM dws.llm_eval FINAL
    WHERE entity_type = 'turn'
        AND eval_name = 'management_review'
    GROUP BY entity_id, entity_hash
    HAVING eval_status = 'completed'
) AS e ON e.entity_id = t.turn_key AND e.entity_hash = t.input_hash
WHERE NOT startsWith(t.user_input_text, 'The following is the Codex agent history')
AND NOT startsWith(
    lower(t.user_input_text),
    '54686520666f6c6c6f77696e672069732074686520436f646578206167656e7420686973746f7279'
)
AND NOT startsWith(t.user_input_text, 'You are a helpful assistant. You will be presented with a user prompt, and your job is to provide a short title')
AND NOT startsWith(t.user_input_text, 'You are a helpful assistant. You will be presented with the most recent messages')
AND NOT startsWith(t.user_input_text, '# Overview\n\nGenerate 0 to 3 hyperpersonalized suggestions')
AND NOT startsWith(t.user_input_text, 'You are an expert at upholding safety and compliance standards for Codex ambient')
AND NOT startsWith(t.user_input_text, 'You are the implementation Agent for one AppFactory Task Attempt.')
AND NOT startsWith(t.user_input_text, 'You are an independent AppFactory Structured Reviewer')
AND NOT startsWith(t.user_input_text, '<codex_internal_context')
AND NOT startsWith(t.user_input_text, 'HOST_UI_WORKER_')
AND NOT startsWith(t.user_input_text, 'You are in a fork of an existing Codex thread.\nFill the structured description field')
AND NOT match(
    trimBoth(replaceAll(lowerUTF8(t.user_input_text), concat('&#x20', char(59)), '')),
    '^(你好|hello|在吗|在不|你是[?？]?|[0-9]+|[?？]+)$'
)
AND NOT startsWith(t.user_input_text, 'Progress stalled — resume from the current factoryctl breakpoint.');

DROP VIEW IF EXISTS ads.llm_turn;

CREATE TABLE IF NOT EXISTS ads.llm_daily_local ON CLUSTER warehouse
(
    event_date Date,
    user_id UInt64,
    base_model LowCardinality(String),
    turn_count UInt64,
    total_tokens UInt64,
    inefficient_count UInt64,
    prompt_improvement_count UInt64,
    non_work_count UInt64,
    suspected_non_work_count UInt64,
    outside_work_count UInt64,
    avg_cache_hit_ratio Float64,
    avg_duration_ms Float64,
    updated_at DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(event_date)
ORDER BY (event_date, user_id, base_model);

CREATE TABLE IF NOT EXISTS ads.llm_daily
ENGINE = Distributed(
    'warehouse',
    'ads',
    'llm_daily_local',
    cityHash64(tuple(event_date, user_id, base_model))
)
AS SELECT * FROM cluster('warehouse', 'ads', 'llm_daily_local') LIMIT 0;
