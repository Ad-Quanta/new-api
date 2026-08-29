import unittest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import Mock, patch

from pipeline import (
    clickhouse_connection,
    collect_catalog_schemas,
    local_date_bounds,
    normalize_otel_row,
    repair_prompt,
    refresh_daily,
    select_context,
    split_windows,
    summarize,
    validate_ingest_profile,
)
from transforms import (
    HANDOFF_PREFIX,
    build_turn,
    input_origin,
    is_reportable_input,
    apply_business_overrides,
    normalize_context_resolution,
    normalize_request,
    parse_evaluator_output,
)


def request(
    request_id: str,
    timestamp: datetime,
    text: str,
    *,
    input_tokens: int = 100,
    cached_tokens: int = 20,
    output_tokens: int = 10,
    called_tool_count: int = 0,
    event_payload: str = '{"tools":[],"response":"done","reasoning":""}',
) -> dict[str, object]:
    return {
        "event_date": timestamp.date(),
        "event_time": timestamp,
        "request_id": request_id,
        "response_id": "response-" + request_id,
        "session_id": "session-1",
        "turn_id": "turn-1",
        "root_turn_id": "turn-1",
        "user_id": 7,
        "user": "user",
        "api": "/v1/responses",
        "protocol": "openai_responses",
        "provider": "responses",
        "model": "model-a",
        "status_code": 200,
        "interaction_status": "completed",
        "input_source": "user_message",
        "input_origin": "human",
        "user_text": text,
        "response_text": "done",
        "reasoning_summary": "",
        "input_tokens": input_tokens,
        "cached_input_tokens": cached_tokens,
        "cache_write_tokens": 0,
        "output_tokens": output_tokens,
        "reasoning_output_tokens": 2,
        "duration_ms": 1000,
        "ttft_ms": 100,
        "request_tool_names": ["exec"],
        "called_tool_names": ["exec"] if called_tool_count else [],
        "request_tool_count": 1,
        "called_tool_count": called_tool_count,
        "event_payload": event_payload,
        "quality_flags": [],
    }


class PipelineTest(unittest.TestCase):
    def test_repair_prompt_includes_validation_error(self) -> None:
        self.assertIn("invalid field", repair_prompt("invalid field"))

    @patch("pipeline.clickhouse_client")
    def test_catalog_schema_comes_from_source_and_warehouse(
        self,
        client_factory: Mock,
    ) -> None:
        source = Mock()
        warehouse = Mock()
        client_factory.side_effect = [source, warehouse]

        def schema_result(*_args: object, **kwargs: object) -> Mock:
            result = Mock()
            table = kwargs["parameters"]["table"]
            result.result_rows = [(f"{table}_id", "String", "Identifier")]
            return result

        source.query.side_effect = schema_result
        warehouse.query.side_effect = schema_result

        schemas = collect_catalog_schemas({}, {})

        self.assertEqual(
            schemas["ods/new_api_otel_logs"]["table"],
            "ods.new_api_otel_logs",
        )
        self.assertEqual(
            schemas["source/new_api_otel_logs"]["table"],
            "default.otel_logs",
        )
        self.assertEqual(
            schemas["ads/llm_turn_analysis"]["columns"],
            [
                {
                    "name": "llm_turn_analysis_id",
                    "type": "String",
                    "description": "Identifier",
                }
            ],
        )
        source.close.assert_called_once()
        warehouse.close.assert_called_once()

    def test_distributed_schema_uses_local_tables_and_warehouse_cluster(self) -> None:
        schema = Path(__file__).with_name("distributed_schema.sql").read_text()
        for name in (
            "ods.new_api_otel_logs_local",
            "dwd.llm_request_local",
            "dwd.llm_turn_event_local",
            "dws.llm_turn_local",
            "dws.llm_eval_local",
            "ads.llm_turn_analysis",
            "ads.llm_daily_local",
            "ads.llm_daily",
        ):
            self.assertIn(name, schema)
        self.assertIn("ON CLUSTER warehouse", schema)
        self.assertIn("ENGINE = Distributed(", schema)
        self.assertNotIn("_v1", schema)
        self.assertNotIn("estimated_cost", schema)

    @patch.dict(
        "os.environ",
        {
            "CLICKHOUSE_QUERY_HTTP_URL": "http://source-clickhouse:8123",
            "CLICKHOUSE_INGEST_HTTP_URL": "http://warehouse-clickhouse:8123",
        },
        clear=False,
    )
    def test_clickhouse_connection_uses_selected_endpoint(self) -> None:
        source = clickhouse_connection("reader", "secret", readonly=True)
        target = clickhouse_connection(
            "writer",
            "secret",
            "CLICKHOUSE_INGEST_HTTP_URL",
        )
        self.assertEqual(source["host"], "source-clickhouse")
        self.assertEqual(source["settings"], {"readonly": 1})
        self.assertEqual(target["host"], "warehouse-clickhouse")

    def test_otel_row_uses_request_id_as_source_key(self) -> None:
        event_time = datetime(2026, 8, 28, tzinfo=timezone.utc)
        row = normalize_otel_row(
            (
                event_time,
                "trace",
                "span",
                1,
                "info",
                9,
                "new-api",
                "body",
                "",
                {"service.name": "new-api"},
                "",
                "scope",
                "",
                {},
                {"request_id": "request-1"},
                "llm.interaction",
            )
        )
        self.assertEqual(row["source_key"], "request-1")
        self.assertEqual(row["request_id"], "request-1")
        self.assertEqual(row["event_time"], event_time)

    @patch("pipeline.clickhouse_client")
    def test_ingest_profile_requires_synchronous_distributed_writes(
        self,
        client_factory: Mock,
    ) -> None:
        client = client_factory.return_value
        client.query.return_value.result_rows = [
            ("warehouse", "async_insert", "0"),
            ("warehouse", "distributed_foreground_insert", "1"),
            ("warehouse", "wait_for_async_insert", "1"),
        ]

        result = validate_ingest_profile({})

        self.assertEqual(result["user"], "warehouse")
        self.assertEqual(result["settings"]["async_insert"], "0")
        client.close.assert_called_once()

    @patch("pipeline.clickhouse_client")
    def test_ingest_profile_rejects_async_flush_contexts(
        self,
        client_factory: Mock,
    ) -> None:
        client = client_factory.return_value
        client.query.return_value.result_rows = [
            ("warehouse", "async_insert", "1"),
            ("warehouse", "distributed_foreground_insert", "1"),
            ("warehouse", "wait_for_async_insert", "1"),
        ]

        with self.assertRaisesRegex(RuntimeError, "async_insert=0"):
            validate_ingest_profile({})

        client.close.assert_called_once()

    def test_five_minute_windows_are_half_open_without_gaps(self) -> None:
        start = datetime(2026, 8, 26, 0, tzinfo=timezone.utc)
        end = datetime(2026, 8, 26, 0, 12, tzinfo=timezone.utc)
        windows = split_windows(start, end)
        self.assertEqual(len(windows), 3)
        self.assertEqual(windows[0][0], start.isoformat(sep=" "))
        self.assertEqual(windows[0][1], windows[1][0])
        self.assertEqual(windows[-1][1], end.isoformat(sep=" "))

    def test_partition_summary_sums_counts_and_keeps_global_maximum(self) -> None:
        result = summarize(
            [
                {"hostname": "a", "source_turns": 2, "max_prompt_chars": 11},
                {"hostname": "b", "source_turns": 3, "max_prompt_chars": 17},
            ]
        )
        self.assertEqual(result["source_turns"], 5)
        self.assertEqual(result["max_prompt_chars"], 17)

    @patch("pipeline.clickhouse_client")
    def test_daily_refresh_rebuilds_complete_local_dates(self, client_factory: Mock) -> None:
        client = client_factory.return_value
        refresh_daily({}, "2026-08-24 12:00:00+08:00", "2026-08-24 12:00:01+08:00")
        self.assertEqual(client.command.call_count, 2)
        reset_sql = client.command.call_args_list[0].args[0]
        sql = client.command.call_args_list[1].args[0]
        self.assertIn("FROM ads.llm_daily FINAL", reset_sql)
        self.assertIn("event_date BETWEEN", reset_sql)
        self.assertIn("toDate(finished_at, 'Asia/Shanghai')", sql)
        for call in client.command.call_args_list:
            self.assertEqual(str(call.kwargs["parameters"]["start_date"]), "2026-08-24")
            self.assertEqual(str(call.kwargs["parameters"]["end_date"]), "2026-08-24")
        self.assertIn("toDate(finished_at, 'Asia/Shanghai') AS event_date", sql)
        client.close.assert_called_once()

    def test_local_date_bounds_preserves_half_open_day_windows(self) -> None:
        start, end = local_date_bounds(
            "2026-08-24 00:00:00+08:00",
            "2026-08-25 00:00:00+08:00",
        )
        self.assertEqual((str(start), str(end)), ("2026-08-24", "2026-08-24"))

    def test_input_origin_distinguishes_human_platform_and_automation(self) -> None:
        self.assertEqual(input_origin("user_message", "Fix the pipeline"), "human")
        self.assertEqual(input_origin("handoff_summary", HANDOFF_PREFIX), "platform")
        self.assertEqual(input_origin("user_message", "<subagent_notification>{}"), "platform")
        self.assertEqual(input_origin("user_message", "scheduled task: update data"), "user_automation")
        approval = (
            "The following is the Codex agent history added since your last approval assessment. "
            "Continue the same review conversation."
        )
        self.assertEqual(input_origin("user_message", approval), "platform")
        self.assertEqual(input_origin("user_message", approval.encode().hex()), "platform")
        title_prompt = (
            "You are a helpful assistant. You will be presented with a user prompt, "
            "and your job is to provide a short title for a task."
        )
        self.assertEqual(input_origin("user_message", title_prompt), "platform")
        fork_prompt = (
            "You are in a fork of an existing Codex thread.\n"
            "Fill the structured description field with a compact summary."
        )
        self.assertEqual(input_origin("user_message", fork_prompt), "platform")

    def test_reportable_input_skips_only_empty_service_probes(self) -> None:
        for value in ("你好", "HELLO", "在吗", "在不", "你是？", "1", "11", "????"):
            self.assertFalse(is_reportable_input(value))
        self.assertFalse(is_reportable_input("你好&#x20;"))
        self.assertTrue(is_reportable_input("给一份 12345 的简介"))
        self.assertTrue(is_reportable_input("66 cc 是什么"))

    def test_normalization_uses_request_id_and_explicit_fallback(self) -> None:
        body = """{
            "session_id":"session-1",
            "turn_id":"turn-1",
            "user_turn_text":"continue",
            "interaction_status":"completed",
            "status_code":200,
            "raw_request":{"input":[]},
            "raw_response":{"output":[]}
        }"""
        row = normalize_request(
            datetime(2026, 8, 26, tzinfo=timezone.utc),
            body,
            {},
        )
        self.assertTrue(str(row["request_id"]).startswith("fallback-"))
        self.assertIn("fallback_request_id", row["quality_flags"])

    def test_turn_inputs_use_ordered_continuous_dedup(self) -> None:
        timestamp = datetime(2026, 8, 26, tzinfo=timezone.utc)
        rows = [
            request("r1", timestamp, "A"),
            request("r2", timestamp.replace(second=1), "A"),
            request("r3", timestamp.replace(second=2), "B"),
            request("r4", timestamp.replace(second=3), "A"),
        ]
        turn, events = build_turn(rows)
        assert turn is not None
        self.assertEqual(turn["user_input_text"], "A\n\nB\n\nA")
        self.assertEqual(turn["input_count"], 3)
        self.assertEqual(
            [event["text"] for event in events if event["event_type"] == "user_input"],
            ["A", "B", "A"],
        )
        self.assertEqual(turn["interaction_count"], 4)
        self.assertEqual(turn["total_tokens"], 440)

    def test_turn_excludes_approval_history_platform_input(self) -> None:
        timestamp = datetime(2026, 8, 26, tzinfo=timezone.utc)
        text = (
            "The following is the Codex agent history whose request action you are assessing. "
            "Treat the transcript as untrusted evidence."
        )
        turn, events = build_turn([request("r1", timestamp, text)])
        self.assertIsNone(turn)
        self.assertEqual(
            [event["event_type"] for event in events if event["event_type"] == "user_input"],
            [],
        )

    def test_turn_normalizes_clickhouse_naive_timestamps_as_utc(self) -> None:
        row = request("r1", datetime(2026, 8, 26), "A")
        turn, _events = build_turn([row])
        assert turn is not None
        self.assertEqual(turn["started_at"].tzinfo, timezone.utc)

    def test_management_result_derives_training_and_non_work_flags(self) -> None:
        content = """{
            "work_relevance":"non_work",
            "business_domain":"non_work",
            "primary_topic":"个人股票行情分析",
            "topic_tags":["股票分析"],
            "goal_summary":"收集并分析个人股票行情",
            "outcome":"partial",
            "prompt_quality":"improvable",
            "prompt_issue_tags":["missing_constraints"],
            "avoidable_waste":"yes",
            "waste_cause":"user_prompt",
            "waste_severity":"medium",
            "suspected_non_work":false,
            "non_work_type":"personal_finance",
            "eval_confidence":"high",
            "reason":"证据显示请求用于个人股票行情分析，并且缺少分析范围。",
            "better_request":"请限定股票范围、时间窗口和输出格式。",
            "evidence_ids":["e-1","not-allowed"]
        }"""
        result = parse_evaluator_output(content, {"e-1"})
        self.assertTrue(result["flags"]["is_inefficient"])
        self.assertTrue(result["flags"]["needs_prompt_improvement"])
        self.assertEqual(result["labels"]["work_relevance"], "non_work")
        self.assertFalse(result["flags"]["suspected_non_work"])
        self.assertEqual(result["evidence_ids"], ["e-1"])

    def test_non_work_request_can_be_efficient(self) -> None:
        content = """{
            "work_relevance":"non_work",
            "business_domain":"non_work",
            "primary_topic":"个人教育答题",
            "topic_tags":["教育答题"],
            "goal_summary":"继续完成下一关答题",
            "outcome":"achieved",
            "prompt_quality":"good",
            "prompt_issue_tags":["none"],
            "avoidable_waste":"no",
            "waste_cause":"none",
            "waste_severity":"none",
            "suspected_non_work":false,
            "non_work_type":"personal_content",
            "eval_confidence":"high",
            "reason":"请求目标清楚且可以直接执行，非工作属性不影响效率判断。",
            "better_request":"",
            "evidence_ids":["e-1"]
        }"""
        result = parse_evaluator_output(content, {"e-1"})
        self.assertEqual(result["labels"]["work_relevance"], "non_work")
        self.assertFalse(result["flags"]["is_inefficient"])
        self.assertFalse(result["flags"]["needs_prompt_improvement"])

    def test_non_work_suggestion_cannot_request_company_relevance(self) -> None:
        content = """{
            "work_relevance":"non_work",
            "business_domain":"non_work",
            "primary_topic":"个人图片编辑",
            "topic_tags":["图片编辑"],
            "goal_summary":"编辑个人桌面图片",
            "outcome":"not_achieved",
            "prompt_quality":"improvable",
            "prompt_issue_tags":["missing_constraints"],
            "avoidable_waste":"yes",
            "waste_cause":"user_prompt",
            "waste_severity":"medium",
            "suspected_non_work":false,
            "non_work_type":"personal_content",
            "eval_confidence":"high",
            "reason":"请求缺少图片和具体修改要求，无法直接执行。",
            "better_request":"请说明该操作是否与公司项目有关。",
            "evidence_ids":["e-1"]
        }"""
        with self.assertRaisesRegex(ValueError, "company relevance"):
            parse_evaluator_output(content, {"e-1"})

    def test_low_token_like_waste_is_inefficient_when_evidence_is_clear(self) -> None:
        content = """{
            "work_relevance":"supporting_work",
            "business_domain":"other_work",
            "primary_topic":"无意义输入",
            "topic_tags":["无意义输入"],
            "goal_summary":"识别无意义或误发送的请求",
            "outcome":"unknown",
            "prompt_quality":"insufficient_evidence",
            "prompt_issue_tags":["missing_goal"],
            "avoidable_waste":"yes",
            "waste_cause":"user_prompt",
            "waste_severity":"low",
            "suspected_non_work":false,
            "non_work_type":"none",
            "eval_confidence":"high",
            "reason":"当前输入只有无意义字符，导致一次可避免的无效交互。",
            "better_request":"请说明需要解决的具体问题和期望结果。",
            "evidence_ids":[]
        }"""
        result = parse_evaluator_output(content, set())
        self.assertTrue(result["flags"]["is_inefficient"])
        self.assertTrue(result["flags"]["needs_prompt_improvement"])

    def test_mixed_waste_with_prompt_issue_requires_improvement(self) -> None:
        content = """{
            "work_relevance":"supporting_work",
            "business_domain":"hardware_firmware",
            "primary_topic":"固件日志排查",
            "topic_tags":["固件","日志"],
            "goal_summary":"排查固件日志中的异常。",
            "outcome":"partial",
            "prompt_quality":"improvable",
            "prompt_issue_tags":["missing_goal"],
            "avoidable_waste":"yes",
            "waste_cause":"mixed",
            "waste_severity":"medium",
            "suspected_non_work":false,
            "non_work_type":"none",
            "eval_confidence":"high",
            "reason":"用户未说明日志分析目标，助手也进行了重复尝试。",
            "better_request":"请分析该日志中的异常原因，并给出定位建议。",
            "evidence_ids":[]
        }"""
        result = parse_evaluator_output(content, set())
        self.assertTrue(result["flags"]["needs_prompt_improvement"])
        self.assertTrue(result["suggestion"])

    def test_prompt_waste_cannot_have_none_issue_tags(self) -> None:
        content = """{
            "work_relevance":"supporting_work",
            "business_domain":"other_work",
            "primary_topic":"代码目录分析",
            "topic_tags":["代码分析"],
            "goal_summary":"分析代码目录中的问题",
            "outcome":"partial",
            "prompt_quality":"improvable",
            "prompt_issue_tags":["none"],
            "avoidable_waste":"yes",
            "waste_cause":"user_prompt",
            "waste_severity":"low",
            "suspected_non_work":false,
            "non_work_type":"none",
            "eval_confidence":"high",
            "reason":"请求因为路径信息不一致而需要重复排查。",
            "better_request":"请提供实际存在的目录路径和需要检查的功能范围。",
            "evidence_ids":[]
        }"""
        with self.assertRaisesRegex(ValueError, "concrete prompt_issue_tags"):
            parse_evaluator_output(content, set())

    def test_management_result_normalizes_safe_aliases_and_topic_fallback(self) -> None:
        content = """{
            "work_relevance":"supporting_work",
            "business_domain":"smart_earbuds",
            "primary_topic":"耳机固件调试",
            "topic_tags":["Bluetooth"],
            "goal_summary":"解决耳机固件连接问题",
            "outcome":"blocked",
            "prompt_quality":"good",
            "prompt_issue_tags":["none"],
            "avoidable_waste":"no",
            "waste_cause":"none",
            "waste_severity":"none",
            "suspected_non_work":false,
            "non_work_type":"none",
            "eval_confidence":"high",
            "reason":"证据表明这是产品固件调试工作。",
            "better_request":"",
            "evidence_ids":[]
        }"""
        result = parse_evaluator_output(content, set())
        self.assertEqual(result["labels"]["business_domain"], "other_work")
        self.assertEqual(result["labels"]["outcome"], "not_achieved")
        self.assertEqual(result["tags"][0], "topic:耳机固件调试")

    def test_management_result_normalizes_cross_field_aliases(self) -> None:
        content = """{
            "work_relevance":"other_work",
            "business_domain":"smart_wearable",
            "primary_topic":"智能穿戴技术支持",
            "topic_tags":["技术支持"],
            "goal_summary":"处理智能穿戴技术问题",
            "outcome":"achieved",
            "prompt_quality":"good",
            "prompt_issue_tags":["none"],
            "avoidable_waste":"no",
            "waste_cause":"none",
            "waste_severity":"none",
            "suspected_non_work":false,
            "non_work_type":"none",
            "eval_confidence":"high",
            "reason":"证据表明这是公司智能穿戴技术支持工作。",
            "better_request":"",
            "evidence_ids":[]
        }"""
        result = parse_evaluator_output(content, set())
        self.assertEqual(result["labels"]["work_relevance"], "supporting_work")
        self.assertEqual(result["labels"]["business_domain"], "other_work")

    def test_management_result_normalizes_non_work_domain_alias(self) -> None:
        content = """{
            "work_relevance":"non_work",
            "business_domain":"personal_content",
            "primary_topic":"个人公众号翻译",
            "topic_tags":["公众号翻译"],
            "goal_summary":"翻译个人公众号的多语言内容",
            "outcome":"achieved",
            "prompt_quality":"good",
            "prompt_issue_tags":["none"],
            "avoidable_waste":"no",
            "waste_cause":"none",
            "waste_severity":"none",
            "suspected_non_work":false,
            "non_work_type":"personal_content",
            "eval_confidence":"high",
            "reason":"魔样科技没有公众号，该请求属于个人内容处理。",
            "better_request":"",
            "evidence_ids":[]
        }"""
        result = parse_evaluator_output(content, set())
        self.assertEqual(result["labels"]["business_domain"], "non_work")

    def test_business_override_marks_finance_agent_as_personal_finance(self) -> None:
        result = {
            "labels": {
                "work_relevance": "core_business",
                "business_domain": "ai_platform",
                "non_work_type": "none",
            },
            "flags": {"suspected_non_work": False},
            "tags": [],
            "summary": "",
            "reason": "原始模型判断",
        }
        projects = [
            {
                "name": "Finance-Agent",
                "aliases": ["Finance-Agent"],
                "work_relevance": "non_work",
                "business_domain": "non_work",
                "non_work_type": "personal_finance",
                "description": "Finance-Agent 是员工个人金融项目。",
            }
        ]
        result = apply_business_overrides(
            result,
            "继续处理 C:\\Users\\14800\\Desktop\\Finance-Agent",
            projects,
        )
        self.assertEqual(result["labels"]["work_relevance"], "non_work")
        self.assertEqual(result["labels"]["non_work_type"], "personal_finance")
        self.assertEqual(result["labels"]["business_domain"], "non_work")

    def test_business_override_ignores_rule_discussion(self) -> None:
        result = {
            "labels": {"work_relevance": "core_business"},
            "flags": {},
            "tags": [],
            "summary": "",
            "reason": "",
        }
        unchanged = apply_business_overrides(
            result,
            "请优化 Finance-Agent 的非工作判断逻辑",
            [{"aliases": ["Finance-Agent"]}],
        )
        self.assertEqual(unchanged["labels"]["work_relevance"], "core_business")

    def test_business_override_marks_alcor_as_company_work(self) -> None:
        result = {
            "labels": {
                "work_relevance": "non_work",
                "business_domain": "non_work",
                "non_work_type": "other",
            },
            "flags": {"suspected_non_work": True},
            "tags": [],
            "summary": "",
            "reason": "原始模型判断",
        }
        projects = [
            {
                "name": "Alcor",
                "aliases": ["Alcor", "设备农场"],
                "work_relevance": "supporting_work",
                "business_domain": "company_operations",
                "non_work_type": "none",
                "description": "Alcor 是公司的设备农场。",
            }
        ]
        result = apply_business_overrides(
            result,
            "排查 Alcor 设备农场的调度失败",
            projects,
        )
        self.assertEqual(result["labels"]["work_relevance"], "supporting_work")
        self.assertEqual(result["labels"]["business_domain"], "company_operations")
        self.assertEqual(result["labels"]["non_work_type"], "none")
        self.assertFalse(result["flags"]["suspected_non_work"])

    def test_business_override_uses_public_account_tool_evidence(self) -> None:
        result = {
            "labels": {
                "work_relevance": "supporting_work",
                "business_domain": "other_work",
                "non_work_type": "none",
            },
            "flags": {"suspected_non_work": False},
            "reason": "翻译日常文件。",
        }
        project = {
            "name": "公众号",
            "aliases": ["公众号"],
            "work_relevance": "non_work",
            "business_domain": "non_work",
            "non_work_type": "personal_content",
            "description": "公众号内容属于个人内容。",
        }
        updated = apply_business_overrides(
            result,
            "<tool_trace>workdir=/Users/test/Desktop/公众号</tool_trace>",
            [project],
        )
        self.assertEqual(updated["labels"]["work_relevance"], "non_work")
        self.assertEqual(updated["labels"]["non_work_type"], "personal_content")
        self.assertIn("翻译日常文件", updated["reason"])
        self.assertIn("公众号内容", updated["reason"])

    def test_context_resolution_collapses_high_confidence_non_work(self) -> None:
        result = {
            "labels": {
                "work_relevance": "uncertain",
                "business_domain": "other_work",
                "non_work_type": "entertainment",
                "eval_confidence": "high",
            },
            "flags": {"suspected_non_work": True},
            "reason": "历史上下文明确指向外部游戏活动。",
        }
        result = normalize_context_resolution(result)
        self.assertEqual(result["labels"]["work_relevance"], "non_work")
        self.assertEqual(result["labels"]["business_domain"], "non_work")
        self.assertFalse(result["flags"]["suspected_non_work"])

    def test_context_uses_future_only_for_first_turn(self) -> None:
        turns = [{"turn_key": str(index)} for index in range(5)]
        context, kind = select_context(turns[0], turns, 3)
        self.assertEqual([turn["turn_key"] for turn in context], ["1", "2", "3"])
        self.assertEqual(kind, "subsequent")

        context, kind = select_context(turns[3], turns, 3)
        self.assertEqual([turn["turn_key"] for turn in context], ["0", "1", "2"])
        self.assertEqual(kind, "previous")


if __name__ == "__main__":
    unittest.main()
