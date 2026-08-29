CREATE OR REPLACE VIEW dwd.new_api_usage_log
SQL SECURITY DEFINER AS
SELECT
    id,
    user_id,
    toDateTime(created_at, 'Asia/Shanghai') AS created_at,
    username,
    model_name,
    ifNull(prompt_tokens, 0) AS prompt_tokens,
    ifNull(completion_tokens, 0) AS completion_tokens,
    prompt_tokens + completion_tokens AS total_tokens
FROM ods.new_api_logs;

CREATE OR REPLACE VIEW dws.new_api_usage_daily
SQL SECURITY DEFINER AS
SELECT
    toDate(created_at) AS event_date,
    user_id,
    username,
    model_name,
    count() AS request_count,
    sum(prompt_tokens) AS input_tokens,
    sum(completion_tokens) AS output_tokens,
    sum(prompt_tokens + completion_tokens) AS total_tokens
FROM dwd.new_api_usage_log
GROUP BY event_date, user_id, username, model_name;

CREATE OR REPLACE VIEW ads.new_api_usage
SQL SECURITY DEFINER AS
SELECT
    id,
    user_id,
    created_at,
    username,
    model_name,
    prompt_tokens,
    completion_tokens,
    prompt_tokens + completion_tokens AS total_tokens
FROM dwd.new_api_usage_log;
