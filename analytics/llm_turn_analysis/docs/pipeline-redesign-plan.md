# LLM Turn 分析 Pipeline 设计

日期：2026-08-26
状态：已实现

## 1. 目标

这条 Pipeline 首先回答三个管理问题：

1. 哪些 turn 存在可避免的低效，哪些属于员工提问方式可以改进。
2. 哪些输入与魔样科技业务无关，哪些有明确证据表明可能是疑似非工作。
3. 每个 turn 的主题是什么，能否直接用于 Grafana 词云和下钻。

同时，它必须是一条可复用的 LLM/Agent 数据 Pipeline。未来增加回答质量、安全、合规、知识使用、模型对比或 session 分析时，不应重做 DWD，也不应把新业务字段不断塞进 turn 主表。

魔样科技的业务画像：智能手表、智能眼镜、智能戒指，以及配套 AI 平台、应用、设备服务和研发、测试、数据、产品、设计、用户研究、运营等支持工作。

### 1.1 重要边界

- 高 token、多工具、长耗时只是工作量信号，不等于员工提问有问题。
- “写公众号文章”在没有公司产品、活动或内部目标上下文时通常标记为 `non_work`；它本身不能证明是外部私活。
- 围绕走路、运动、健康 App 的问卷、用户访谈和功能设计属于公司产品工作；不能因未直接出现手表、眼镜或戒指名称而判为非工作。
- 炒股、股票行情收集和个人投资分析不属于公司日常工作，默认标记为 `non_work / personal_finance`；只有明确的公司项目证据才能覆盖该规则。
- `work_relevance=non_work` 表示证据足以判断为非工作；`suspected_non_work=true` 仅表示尚不能确定但明显偏向非工作、需要人工复核，两者不能互相替代。
- 只有出现外部客户、交付、报价、个人收款、商业委托等证据时，`non_work_type` 才允许标记为 `outside_work`。
- `needs_prompt_improvement` 只表示培训和人工复核信号，不能自动用于纪律或人事决定。
- ODS/DWD 保存事实，LLM evaluator 只做语义归因；不让模型修改 token、耗时和调用次数等确定性指标。

## 2. KISS 架构

KISS 的目标是减少长期概念和改动成本，不是机械追求最少表数。保留一个只读源、六个分层数据集和一个轻量 ADS 视图：

```text
default.otel_logs                 只读遥测源
        |
        +--> ods.new_api_otel_logs  warehouse 原始日志
                  |
                  +--> dwd.llm_request       每个 request 一行
                  |        |
                  |        +--> dwd.llm_turn_event    一个 turn 的有序事件证据
                  |
                  +--> dws.llm_turn       每个 turn 一行，确定性事实
                           |        |
        dwd.llm_turn_event +------> dws.llm_eval       通用语义评估结果
                           |        |
                           +--------+--> ads.llm_turn_analysis   管理主题明细视图
                                             |
                                             +--> ads.llm_daily  Grafana 日汇总
```

`dws.llm_eval` 是唯一值得保留的通用扩展点：事实和语义判断生命周期不同，不能混在一张 turn 表中。暂不创建 session、tool_daily、benchmark 或临时 candidate 表；真实需求出现时再从稳定的 event/turn 层派生。业务表不使用 `_v1`、`_v2` 命名，版本只作为内部字段且不在 ADS 展示。

### 2.1 分层职责

- ODS：完整保留源日志，不解释业务含义。
- DWD：标准化 request 和有序事件，兼容不同模型、协议和工具。
- DWS turn：只保存可确定计算的事实、指标和证据覆盖率。
- DWS eval：保存可插拔 evaluator 的标签、分数、解释和证据引用。
- ADS：针对具体看板提供稳定、易懂的字段；业务定制止于 ADS 和 evaluator 配置。

这一边界保证公司画像或 taxonomy 变化只需要重跑对应 evaluator，新增评估主题只需要新增 evaluator，不影响 request、event 和 turn 的公共模型。

### 2.2 `dwd.llm_request`

粒度：一个规范化后的 `request_id` 一行。

用途：去重、保存原始事实、作为 Ray 读取入口。

核心字段：

- 标识：`request_id`、`response_id`、`session_id`、`turn_id`、`root_turn_id`、`user_id`、`event_time`。
- 来源：`input_source`（`user_message`、`input_string`、`handoff_summary`）、`input_origin`（`human`、`user_automation`、`platform`、`unknown`）、`api`、`protocol`、`provider`、`model`、`status_code`。
- token 原始桶：`input_tokens`、`cached_input_tokens`、`cache_write_tokens`、`output_tokens`、`reasoning_output_tokens`。
- 响应事实：`interaction_status`、`response_text`、`reasoning_summary`、`ttft_ms`、`duration_ms`。
- 工具事实：请求工具名、调用工具名、调用次数，以及保存在 `event_payload` 中的受控证据。

`request_id` 正常时是唯一去重键。异常日志缺少 `request_id` 时才使用明确标记的 fallback key，并统计异常数量。

### 2.3 `dwd.llm_turn_event`

粒度：一个 turn 内的一条有序事件。

用途：保留 session journey，避免 `argMin(user_turn_text, timestamp)` 丢失当前 turn 的多个输入。

`event_type` 取值：

- `user_input`
- `assistant_intermediate`
- `tool_call`
- `tool_result`
- `assistant_final`
- `context_compaction`

核心字段：`session_id`、`turn_id`、`event_seq`、`event_time`、`request_id`、`event_type`、`input_origin`、`text`、`tool_name`、`tool_status`、`input_tokens`、`output_tokens`、`evidence_id`。

规则：

- 当前 turn 的所有用户输入按 `event_time + request_id` 稳定排序保存。
- 同一用户输入会随多个模型 request 重复上报，事件重建必须按顺序做连续去重；不能直接 `groupArray`，也不能用会破坏顺序的 `groupUniqArray`。如果真实顺序是 A、B、A，三个输入都必须保留。
- `handoff_summary` 和 `CONTEXT CHECKPOINT COMPACTION` 等系统压缩提示都是 `context_compaction`，不是新的用户诉求；其 token、响应和工具行为仍计入所属 turn。
- 标题生成、审批记录、compaction、自动推荐等平台内部请求标记为 `platform`，不能作为员工输入参与工作相关性和提问质量判断。
- 用户创建的 heartbeat、定时任务等标记为 `user_automation`，代表真实用户意图，必须参与工作相关性判断。
- `input_source` 表示文本从 message/string/handoff 哪种载体提取；`input_origin` 表示谁产生了文本，两者不能混为一个字段。
- 原文事实保留在 DWD；发送给 evaluator 的文本使用确定性压缩，不用另一个 LLM 先改写。

### 2.4 `dws.llm_turn`

粒度：一个 `session_id + turn_id` 一行。

用途：聚合跨 request 的确定性事实，是所有 turn evaluator 的共同输入。

#### 公共指标

- 时间：`started_at`、`finished_at`、`duration_ms`、`turn_seq`。表名已经限定 turn，不再重复 `turn_` 前缀。
- 模型和调用：`base_model`、`providers`、`interaction_count`、`declared_tool_count`、`called_tool_count`。
- token：`input_tokens`、`cache_read_input_tokens`、`cache_write_input_tokens`、`uncached_input_tokens`、`output_tokens`、`reasoning_output_tokens`、`visible_output_tokens`、`total_tokens`。
- 当前不计算成本。只有接入可审计的模型价格表或真实账单后，才增加成本口径。
- 缓存：`cache_hit_ratio`。
- 诊断信号：`high_input_tokens`、`high_interaction_count`、`long_turn_duration`、`low_cache_hit_ratio`、`tools_declared_not_called`，以及 `workload_flags` 数组。
- 证据覆盖：`input_count`、`tool_event_count`、`response_count`、`input_coverage`、`evidence_truncated`。

业务相关性、私活、prompt 质量等语义字段不进入这张表。

### 2.5 `dws.llm_eval`

粒度：一个实体的一次 evaluator 版本结果。当前只评估 `turn`，但模型允许未来评估 `session` 或 `request`。

用途：隔离会变化的语义策略，避免新增业务标签时修改 `dws.llm_turn`。

公共字段：

- 对象：`entity_type`、`entity_id`、`session_id`、`turn_id`。
- eval：`eval_name`、`eval_version`、`eval_at`、`eval_status`、`input_hash`。
- 通用结果：`labels Map(String, String)`、`scores Map(String, Float64)`、`tags Array(String)`、`summary`、`reason`、`suggestion`。多组标签使用稳定前缀（如 `topic:`、`prompt_issue:`），ADS 再按前缀投影为易读列。
- 证据：`evidence_ids`、`evidence_truncated`、`evidence_coverage`。
- 调用审计：evaluator 模型、provider、token、延迟和错误。这些字段不进入 ADS。

每个 evaluator 必须在代码或配置中声明并校验自己的输出 schema，不能把未校验的任意 JSON 直接写入表。新增 evaluator 复用同一张表，例如：

- `management_review`：当前的业务相关性、提问效率、主题和疑似非工作。
- `answer_quality`：未来的正确性、完整性和目标达成度。
- `security_review`：未来的敏感操作、凭据暴露和权限风险。
- `knowledge_usage`：未来的知识库命中和知识缺口。

当前只上线一个 `management_review` evaluator，一次模型调用返回全部管理标签：

```text
work_relevance:
  core_business | supporting_work | non_work | uncertain

business_domain:
  smart_watch | smart_band | smart_glasses | smart_ring | ai_platform |
  device_companion | hardware_firmware | algorithm_data |
  company_operations | other_work | non_work

primary_topic: 中文主题
topic_tags: 最多 3 个规范化中文标签，写入 tags
goal_summary: 中文目标摘要
outcome: achieved | partial | not_achieved | unknown

prompt_quality: good | improvable | insufficient_evidence
prompt_issue_tags:
  missing_goal | missing_context | missing_constraints |
  ambiguous_reference | conflicting_requirements |
  unclear_output | irrelevant_context | none

avoidable_waste: yes | no | unknown
waste_cause:
  none | user_prompt | assistant_strategy |
  environment_tooling | mixed | insufficient_evidence
waste_severity: none | low | medium | high

suspected_non_work: boolean
non_work_type:
  none | personal_content | personal_finance | outside_work |
  entertainment | personal_admin | other | unknown
eval_confidence: low | medium | high
reason: 中文、基于证据的简短解释
better_request: 仅当 user_prompt 时给出中文改写建议
evidence_ids: 引用的事件 ID
```

枚举值写入 `labels`，布尔结果写入 `flags`；主题、解释、目标和改写建议必须是简体中文。`suspected_non_work=true` 仅允许与 `work_relevance=uncertain` 同时出现。evaluator 看见的是当前 turn 的完整有序用户输入、必要历史上下文、压缩后的工具轨迹和响应证据，而不是单个所谓“问题输入”。

#### 派生结论

```text
is_inefficient =
  avoidable_waste = 'yes'
  AND waste_severity IN ('low', 'medium', 'high')
  AND eval_confidence IN ('medium', 'high')

needs_prompt_improvement =
  is_inefficient
  AND (waste_cause = 'user_prompt'
       OR (waste_cause = 'mixed' AND prompt_quality = 'improvable'))
```

`is_inefficient` 包含 assistant 或环境造成的浪费，便于系统优化；管理层培训优先看 `needs_prompt_improvement`，不要把系统问题归咎于员工。

#### 去重和重跑

- DWD request：按 `request_id` 幂等写入。
- DWS turn：业务键固定为 `session_id + turn_id`，新结果替换同一 turn 的旧结果。
- Eval：按 `entity + eval_name + eval_version + input_hash` 幂等写入。
- 只有新增或变化的事件指纹才重算 turn；evaluator 只在证据、模型或策略版本变化时重跑。
- eval 版本、hash 和错误信息留在 DWS 供审计，不暴露到 ADS。

### 2.6 `ads.llm_turn_analysis`（View）

这是当前管理主题的明细接口，组合 turn 事实和最新成功的 `management_review`，不复制 DWS 的技术列。建议只展示：

`event_time`、`session_id`、`turn_seq`、`user_id`、`user_input_text`、`input_count`、`base_model`、`total_tokens`、`cache_hit_ratio`、`duration_ms`、五个 workload flags、`work_relevance`、`business_domain`、`primary_topic`、`topic_tags`、`suspected_non_work`、`non_work_type`、`prompt_quality`、`prompt_issue_tags`、`outcome`、`is_inefficient`、`needs_prompt_improvement`、`waste_cause`、`waste_severity`、`reason`、`better_request`。

其中 `user_input_text` 是当前 turn 所有用户输入按顺序拼接后的代表文本，不是“有问题的输入”。是否有问题看 `needs_prompt_improvement`、`prompt_issue_tags` 和 `reason`。

未来新增看板优先新增独立 ADS view，或者把稳定且高频的字段提升到当前 ADS；不要反向修改 DWD。Grafana 不直接解析 `labels` Map。

### 2.7 `ads.llm_daily`

粒度：日期、用户和基础模型。

用途：Grafana 首页趋势，避免每次扫描明细。

最小字段：`event_date`、`user_id`、`base_model`、`turn_count`、`total_tokens`、`inefficient_count`、`prompt_improvement_count`、`non_work_count`、`suspected_non_work_count`、`outside_work_count`、`avg_cache_hit_ratio`、`avg_duration_ms`。整体数据通过对用户维度再次聚合得到；词云直接查询 ADS 明细，不在日表复制标签。

## 3. Evaluator 证据包

每个 eligible turn 一次调用，输入顺序固定：

1. 当前 turn 的全部 `user_input`，按顺序保留。
2. 当前 turn 的 final response。
3. 工具事实摘要：总调用、失败、重试、重复、空输出、未调用声明，以及首尾步骤和异常步骤。
4. 最近最多 3 个历史 turn，用于解析“继续”“这个”“再试一次”等指代。

文本达到预算时只做确定性头尾保留、按事件去重和工具输出摘要，并把 `evidence_truncated` 与覆盖率传给 evaluator。当前 turn 的原始输入仍完整留在 DWD，不能静默丢弃。

Evaluator 必须：

- 只依据证据判断；无法确认时返回 `uncertain` 或 `insufficient_evidence`。
- 在 `reason` 中引用事件 ID，说明是用户、助手还是环境造成浪费。
- 不因工具调用次数多、token 高或响应慢单独判定提问低效。
- 不把普通公众号文章直接标记为 `outside_work`；该分类必须有外部交付或个人变现证据。

## 4. 黑名单

不增加 ClickHouse 配置表，统一配置文件中保留：

```yaml
analysis:
  excluded_user_ids: []
```

处理顺序：

1. ODS 和 DWD 仍保存源事实，便于审计。
2. DWS 构建前按 `user_id` 过滤黑名单。
3. 命中的 turn 不发给 evaluator，不写入 DWS、ADS 或 Grafana。
4. 每次 DAG 只输出命中数量和 user id 数量。
5. 配置变更不会偷偷改历史结果；需要影响历史时显式执行 backfill。

公司画像和业务 taxonomy 也放在同一份配置，避免再增加配置表。配置由 Dagster 任务挂载给 Ray，worker 不读取个人目录中的临时配置。

## 5. 通用扩展机制

### 5.1 Evaluator 契约

Evaluator 可以由 LLM、规则或二者组合实现，但都遵循同一契约：

```text
evidence package + evaluator policy
    -> labels + scores + tags
    -> summary + reason + suggestion
    -> evidence references + execution metadata
```

模型 provider、模型名、endpoint 和鉴权只属于运行配置，不进入表名、业务字段或 prompt taxonomy。切换评估模型时，只替换 adapter 和配置，并通过 `eval_version` 触发需要的重评。

### 5.2 变化应该落在哪里

| 新需求 | 修改位置 | 不应修改 |
| --- | --- | --- |
| 更换评估模型或 provider | evaluator adapter/config | DWD、ADS 字段语义 |
| 调整魔样科技业务画像或标签 | `management_review` policy | request/event/turn 表 |
| 新增回答质量或安全评估 | 新 evaluator + 对应 ADS | 现有 evaluator 结果 |
| 新增模型协议字段 | DWD normalizer；低频字段先放 `attributes` | 已有公共字段含义 |
| 新增 session 分析 | 从 turn/event 派生；有实际需求再建 DWS | 原始事件模型 |
| 新增 Grafana 看板 | ADS view/aggregation | Grafana 直查 ODS/DWD |

`labels/scores/tags` 是低频扩展区。某个字段只有在语义稳定、查询高频且性能证明确有需要时，才提升为公共类型化字段或日汇总列，避免“大宽表无限长”和“所有内容塞 JSON”两个极端。

### 5.3 配置边界

统一配置只包含三类内容：

- pipeline：窗口、并行度、批量和 `excluded_user_ids`。
- evaluator runtime：provider、model、预算、超时和重试。
- evaluator policy：公司画像、taxonomy、输出 schema 和判定边界。

运行参数与业务 policy 分离。相同 Pipeline 可以加载不同 policy 服务不同分析主题，而不复制一套代码。

### 5.4 人工校准样本

工作相关性属于公司 policy，必须允许业务人员持续补充正反例。使用一份受版本控制的简洁样本文件，不新增 ClickHouse 表：

当前已确认的样本记录在 [management-review-calibration.yaml](./management-review-calibration.yaml)，包括 Figma 设计协作、走路健康 App 用户研究和个人炒股行情分析。

```yaml
- id: sample-001
  origin: human
  context: []
  input: "..."
  expected:
    work_relevance: non_work
    suspected_non_work: false
    non_work_type: personal_content
  reason: "..."
```

样本有两个用途：

1. 作为 eval 回归集，每次调整模型或 policy 时比较准确率和分类漂移。
2. 从边界样本中选择少量 few-shot 示例进入 prompt；不能把全部历史样本塞进每次调用。

每个样本必须包含预期标签和简短理由。只有输入没有标签不能作为准确率基准；依赖上下文的样本必须附带必要的前序 turn。

## 6. 调度和失败处理

Dagster 只维护一条参数化资产任务：

```text
窗口参数 -> ODS/DWD 增量 -> DWD turn event -> Ray DWS + evaluator -> ADS daily refresh
```

- 默认处理每日 partition，支持 `from/to` 做历史 backfill。
- 每个阶段可重试；request、turn、eval 都是幂等写入。
- evaluator 超时或限流标记 `eval_status=failed`，重跑不会覆盖已有成功判断。
- 任务结束输出：读取行数、去重行数、黑名单行数、turn 数、evaluator 成功/失败数、截断数、写入行数和耗时。
- 不通过 Grafana 查询时做大表 `FINAL + JOIN + quantile`；复杂解析和重 join 在 Ray 完成。

## 7. Grafana 使用约定

Grafana 只查 `ads.llm_turn_analysis` 和 `ads.llm_daily`。常用面板：

- 培训清单：`needs_prompt_improvement = 1`，展示用户输入、问题标签、原因和更好提问。
- 非工作趋势：按 `work_relevance`、`business_domain` 和用户聚合。
- 疑似非工作复核：先看 `suspected_non_work = true`，再按 `non_work_type` 区分个人内容、娱乐和疑似外部私活，并要求人工查看证据。
- 词云：

```sql
SELECT
    arrayJoin(topic_tags) AS topic,
    count() AS value
FROM ads.llm_turn_analysis
WHERE event_time >= $__fromTime
  AND event_time <= $__toTime
GROUP BY topic
ORDER BY value DESC
LIMIT 100;
```

- Session 下钻：按 `session_id, turn_seq` 查询 `ads.llm_turn_analysis`，再用 `turn_id` 定位 DWD 事件。

## 8. 落地顺序

1. 先创建六个分层数据集和 ADS view，统一命名并停止使用旧 `_v1` 业务表。
2. 重写 DWD turn event 构建，验证多用户输入和 handoff compaction 不丢失。
3. 将现有规则指标迁移到 DWS，保留五个 workload flags，移除不可解释的 `weighted_tokens/workload_score` 主口径。
4. 将一次 evaluator 调用改为中文结构化标签，加入证据事件 ID和覆盖率。
5. 加入 `excluded_user_ids`，先 dry-run 统计命中，再启用过滤。
6. 生成 ADS 明细和日汇总，最后再搭 Grafana。

## 9. 验收标准

- 同一 turn 有多个用户输入时，DWD 顺序完整，evaluator 能看到全部输入或明确的覆盖率。
- handoff/checkpoint compaction 不会被当作新的用户问题，但 token 和工具事实计入所属 turn。
- request 和 turn 重跑不会产生重复行。
- 黑名单用户不会进入 evaluator、DWS 或 ADS。
- 每个非黑名单 turn 都有 `topic_tags`；主题和解释为简体中文。
- 管理培训列表只包含 `needs_prompt_improvement`，并能看到证据和改写建议。
- 非工作与疑似非工作分开统计，`uncertain` 可人工复核。
- Grafana 查询只扫描 ADS，日汇总不依赖大表实时 JOIN。
