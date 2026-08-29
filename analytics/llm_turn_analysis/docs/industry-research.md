# LLM / Agent 数据分析 Pipeline 业内调研

日期：2026-08-26
状态：设计输入，不是实施文档

## 1. 调研目标

本次调研关注 Coding Agent 的真实运行链路，而不是只分析单次模型请求：

```text
Session
  Turn
    User input
    Assistant intermediate output / reasoning summary
    Tool call
    Tool result
    Assistant final output
```

目标是回答四类问题：

1. 如何稳定建模 session、turn、模型请求和工具步骤。
2. 如何核算 input、cache read、cache write、reasoning 和 output 的 token 与成本。
3. 如何区分工作量大、结果质量差和真正存在可避免浪费。
4. 如何把 ClickHouse 中的结果稳定提供给 Grafana。

## 2. 结论摘要

业内已经形成了几个比较一致的方向：

- 会话分析至少需要三种粒度：`session -> trace/turn -> observation/span`。只保留 request 或只保留 turn 宽表，都会丢失工具循环和上下文变化。
- LLM 调用、工具调用、检索、Agent、评估器是不同 observation 类型。工具执行不能只压成一个总次数。
- 当前用户输入应与历史上下文分开；conversation compaction / handoff summary 应作为上下文压缩事件，不应伪装成新的用户诉求。
- token 必须按互斥桶保存，成本由可生效的模型价格表计算。把不同 token 直接混成一个固定权重字段，不适合作为长期财务或效率口径。
- 规则指标和 LLM-as-a-judge 应结合使用。规则负责事实，Judge 负责语义归因；工具调用多、耗时长或 token 高都不能单独证明用户请求有问题。
- Judge 应返回结构化标签、解释和证据引用，并且 Judge 自身也要可观测、可重跑、可审计。
- Grafana 不应直接扫描原始日志或临时宽视图。ClickHouse 应提供稳定的 ADS 明细和预聚合表。

## 3. Session、Turn 与 Observation

### 3.1 Langfuse 的数据模型

Langfuse 将数据组织为：

- Session：一段多轮对话或工作流。
- Trace：一次从用户请求到最终响应的完整操作。
- Observation：Trace 内的 LLM 调用、工具调用、检索等步骤。

Langfuse 还会把常用 trace 维度复制到 observation 行，减少分析时的复杂 join。这一结构与本项目最自然的映射是：

| 业内概念 | 本项目概念 |
| --- | --- |
| Session | `session_id` |
| Trace | `session_id + turn_id` |
| Observation | 模型 request、assistant message、tool call、tool result、context compaction |

来源：[Langfuse Observability Data Model](https://langfuse.com/docs/observability/data-model)

### 3.2 OpenTelemetry GenAI 语义规范

OpenTelemetry GenAI 规范当前仍处于 Development 状态，但已经明确覆盖：

- model inference span；
- agent span；
- execute tool span；
- conversation ID；
- previous response ID；
- conversation compacted；
- input、cache read、cache write、reasoning output、output token；
- streaming 的 time to first chunk；
- error type 和 finish reason。

其中 `gen_ai.conversation.compacted` 对 Codex handoff summary 很重要：它表达的是上下文被压缩，而不是用户发起了一个新的业务请求。

来源：

- [OpenTelemetry GenAI Semantic Conventions](https://github.com/open-telemetry/semantic-conventions-genai)
- [OpenTelemetry GenAI Model Spans](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/gen-ai-spans.md)
- [OpenTelemetry GenAI Agent Spans](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/gen-ai-agent-spans.md)
- [OpenTelemetry MCP Semantic Conventions](https://github.com/open-telemetry/semantic-conventions-genai/blob/main/docs/gen-ai/mcp.md)

### 3.3 OpenInference 的 observation 类型

OpenInference 将 span 分为 `LLM`、`TOOL`、`AGENT`、`CHAIN`、`RETRIEVER`、`EVALUATOR`、`PROMPT` 等类型，并提供 session、token、cost、tool arguments/result 和 evaluation annotation 字段。

这说明两个设计方向是合理的：

1. 用统一的 turn event / observation 表保存有顺序的 Agent 行为。
2. 将具体模型的 Judge 视为 evaluator，而不是混入被分析业务本身。

来源：[OpenInference Semantic Conventions](https://arize-ai.github.io/openinference/spec/semantic_conventions.html)

## 4. Token 与成本

### 4.1 Token 必须保留原始互斥桶

Langfuse 将 usage 类型定义为互斥桶，避免 cached token 同时被算入普通 input。结合 OpenTelemetry 与 OpenInference，建议至少保留：

- `input_tokens`
- `uncached_input_tokens`
- `cache_read_input_tokens`
- `cache_write_input_tokens`
- `output_tokens`
- `reasoning_output_tokens`
- `visible_output_tokens`

其中 provider 的 `input_tokens`、`output_tokens` 往往是包含子项的总数，因此需要统一标准化：

```text
uncached_input_tokens = max(input_tokens - cache_read_input_tokens, 0)
visible_output_tokens = max(output_tokens - reasoning_output_tokens, 0)
```

`reasoning_output_tokens` 是 `output_tokens` 的子集，统计总 token 或成本时不能重复相加。

### 4.2 成本应使用价格维表

Langfuse 使用按模型、usage type 和生效条件维护的模型价格定义。价格还可能受上下文长度、service tier 和模型参数影响。因此长期口径应为：

```text
estimated_cost_usd =
  uncached_input_tokens * input_price
  + cache_read_input_tokens * cache_read_price
  + cache_write_input_tokens * cache_write_price
  + output_tokens * output_price
```

所有 price 均按同一单位换算，例如 USD / 1M tokens。若上游提供真实账单成本，应同时保存 `actual_cost_usd`，并优先使用真实值。

用户笔记中的假设：

```text
input = $1
cached input = $0.1
output = $5
```

可以保留为一个可解释的标准化成本口径：

```text
normalized_cost_units =
  uncached_input_tokens
  + cache_read_input_tokens * 0.1
  + output_tokens * 5
```

它表示“input-token equivalent cost units”，不能再命名为 `weighted_tokens`，也不能替代实际 USD 成本。

来源：[Langfuse Token & Cost Tracking](https://langfuse.com/docs/observability/features/token-and-cost-tracking)

## 5. 质量与效率评估

### 5.1 规则与 Judge 的职责必须分开

规则适合计算确定性事实：

- token 和成本；
- cache hit ratio；
- request / tool 数量；
- duration、TTFT；
- tool success、failure、retry、duplicate；
- 是否缺失输出；
- 相对同模型、同任务类别的 percentile。

LLM Judge 适合判断语义：

- 是否工作相关；
- category 和 topic；
- 用户目标、约束、背景；
- 目标是否达成；
- 当前请求是否依赖上下文，以及上下文是否已经解决歧义；
- 是否存在可避免浪费；
- 浪费由用户输入、assistant 策略还是环境工具造成。

Phoenix 同时支持 deterministic evaluator 和 LLM-as-a-judge，并建议 Judge 返回结构化 label、score 和 explanation；Evaluator 调用本身也会被 trace。

来源：[Phoenix LLM Evaluations](https://arize.com/docs/phoenix/evaluation/llm-evals)

### 5.2 高工作量不等于低效率

下面这些指标应该保留，但它们是筛选或诊断信号，不是最终归因：

- `high_input_tokens`
- `high_interaction_count`
- `long_turn_duration`
- `low_cache_hit_ratio`
- `tools_declared_not_called`

例如复杂代码迁移可能 token 很高但完全合理；一个很短的 turn 也可能因为错误策略发生无效调用。因此不应继续使用：

```text
avoidable cause AND weighted_tokens > model P75
```

作为唯一低效公式。更稳健的结果应拆成：

- `workload_anomaly`：确定性异常信号；
- `goal_status`：业务结果；
- `avoidable_waste`：语义判断；
- `waste_cause`：归因；
- `waste_severity`：严重度；
- `eval_confidence`：证据充分程度。

### 5.3 Judge 需要完整但受控的证据

Judge 输入建议按重要性分配预算：

1. 当前 turn 的所有用户输入，按发生顺序完整保留。
2. 当前 turn 的 final response。
3. 当前 turn 的工具事实摘要，保留失败、重试、重复、空输出以及首尾步骤。
4. 最近若干历史 turn，用于解析“继续”“这个”“再试一次”等指代。
5. 长 session 的稳定目标摘要。

不建议先用另一个 LLM 改写或总结再交给 Judge，因为这会增加成本并可能改变证据。优先采用确定性的抽取、去重、分组和头尾截断，并把覆盖率一并传给 Judge。

Judge 输出必须包含 evidence event IDs；证据不足时应返回 `insufficient_evidence`，而不是强行归因。

## 6. ClickHouse 与 Grafana

ClickHouse 官方建议使用增量物化视图把简单聚合从查询时移到写入时；复杂 join 或需要完整重算的结果可以使用 refreshable materialized view。但增量 MV 的 join 只由最左侧表的 insert 触发，右表更新不会自动刷新，因此不能直接用于频繁变化的 Judge join。

结合当前 ClickHouse 内存较小的现实，建议：

- Ray 负责 JSON 解析、事件重建、复杂聚合、Judge 和重 join；
- ClickHouse 负责分层存储、轻量聚合和 Grafana 查询；
- ADS 明细使用稳定视图组合最新 turn 事实与 evaluator 结果；
- 日级简单聚合可由 Ray 生成，或在确认 append-only 后使用增量 MV；
- 避免 Grafana 每次查询 `FINAL + 大表 JOIN + 全量 quantile`。

Grafana ClickHouse datasource 支持 time series、table、logs、traces、alerts 和 template variables，适合用 ADS 表直接构建概览、趋势与 session drill-down。

来源：

- [ClickHouse Incremental Materialized Views](https://clickhouse.com/docs/materialized-view/incremental-materialized-view)
- [ClickHouse Refreshable Materialized Views](https://clickhouse.com/docs/materialized-view/refreshable-materialized-view)
- [Grafana ClickHouse Data Source](https://grafana.com/docs/plugins/grafana-clickhouse-datasource/latest/)

## 7. 对本项目的直接启示

1. 使用 `session -> turn -> event/observation` 作为长期模型。
2. 一个 turn 的用户输入必须是有序集合，不能再用单个 `argMin(user_turn_text)` 代表。
3. handoff summary 应建模为 `context_compaction`，其请求 token 和工具行为仍必须计入 turn。
4. 规则字段与 Judge 字段分表，最终只在 ADS 组合。
5. 取消表名 `_v1`；版本放在内部技术字段，不暴露到 Grafana ADS。
6. 取消不可解释的 `workload_score` 和固定 `weighted_tokens`；保留原始指标、价格口径和 percentile。
7. `is_inefficient` 必须建立在可避免浪费、严重度和证据置信度上，不能由 P75 单独决定。
8. 一个 evaluator 一次输出语义标签与效率判断，避免为 topic、work-related、waste 分别调用模型。
9. Dagster 使用同一套参数化资产任务支持日常增量和历史 backfill，不再维护独立手工逻辑。
10. Grafana 只查 ADS，并提供 session 到 turn 再到 observation 的下钻路径。

## 8. 调研边界

- OpenTelemetry GenAI 规范仍是 Development 状态，字段命名应对齐但不能把它当成不可变标准。
- 业内工具提供的是通用可观测模型，不会直接给出“Codex token 是否浪费”的业务答案；浪费 taxonomy 和阈值仍需结合本项目数据校准。
- 当前日志没有真实的客户端工具执行起止时间。现阶段只能重建工具调用和结果，并估算两次模型请求之间的等待；要获得准确工具耗时，需要补充客户端或 Agent runtime telemetry。
