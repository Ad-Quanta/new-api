#!/usr/bin/env python3
"""new-api 渠道半小时汇总：按渠道统计 ClickHouse 日志并推送钉钉。

只读。不写 new-api 数据库，不碰容器，不发任何处置动作。
"""

import argparse
import base64
import hashlib
import hmac
import json
import os
import re
import time
import tomllib
import urllib.parse
import urllib.request

STATUS_CODE_RE = re.compile(r"^status_code=(\d+)")
URL_RE = re.compile(r"https?://\S+")
WHITESPACE_RE = re.compile(r"\s+")
MAX_ERROR_TEXT = 60
LOG_TYPE_CONSUME = 2
LOG_TYPE_ERROR = 5
MAX_ERROR_TYPES = 2
MAX_MODELS_PER_ERROR = 2
MAX_CHANNELS = 3
MAX_ZERO_CHANNELS = 3
DEFAULT_ZERO_TOKEN_MIN = 20
DEFAULT_ZERO_TOKEN_RATIO = 0.15
DEFAULT_CHANNEL_CACHE_SECONDS = 1800


def load_config(path):
    if not os.path.exists(path):
        raise RuntimeError("Configuration file does not exist: {}".format(path))
    try:
        with open(path, "rb") as handle:
            return tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise RuntimeError("Failed to read configuration: {}".format(exc)) from exc


def now_text():
    return time.strftime("%Y-%m-%d %H:%M:%S")


def clock_text(timestamp):
    return time.strftime("%H:%M", time.localtime(timestamp))


def clickhouse_query(cfg, sql):
    ch = cfg["clickhouse"]
    url = "http://{}:{}/?database={}".format(ch["host"], ch["port"], ch["database"])
    request = urllib.request.Request(url, data=sql.encode("utf-8"), method="POST")
    request.add_header("X-ClickHouse-User", ch["user"])
    request.add_header("X-ClickHouse-Key", ch["password"])
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.loads(response.read().decode("utf-8"))["data"]


def fetch_logs(cfg, since, max_rows):
    """取窗口内最新的一批日志，条数由 max_rows 封顶，避免突发流量把查询拖垮。"""
    sql = (
        "SELECT channel_id, type, if(type = {error_type}, content, ''), model_name, "
        "quota, prompt_tokens, completion_tokens "
        "FROM {table} "
        "WHERE created_at >= {since} AND type IN ({consume_type}, {error_type}) "
        "ORDER BY created_at DESC "
        "LIMIT {max_rows} "
        "FORMAT JSONCompact"
    ).format(
        table=cfg["clickhouse"]["table"],
        since=since,
        max_rows=max_rows,
        consume_type=LOG_TYPE_CONSUME,
        error_type=LOG_TYPE_ERROR,
    )
    return clickhouse_query(cfg, sql)


def summarize_logs(rows):
    """归总每渠道的 errs/oks/零 Token 数，以及错误和零 Token 的模型分布。"""
    stats, breakdown, zero_models = {}, {}, {}
    for channel_id, log_type, content, model_name, quota, prompt_tokens, completion_tokens in rows:
        item = stats.setdefault(channel_id, {"errs": 0, "oks": 0, "zts": 0})
        if log_type != LOG_TYPE_ERROR:
            item["oks"] += 1
            if quota == 0 and prompt_tokens == 0 and completion_tokens == 0:
                item["zts"] += 1
                models = zero_models.setdefault(channel_id, {})
                model = model_name or "(未知模型)"
                models[model] = models.get(model, 0) + 1
            continue
        item["errs"] += 1
        label = describe_error(content)
        models = breakdown.setdefault(channel_id, {}).setdefault(label, {})
        model = model_name or "(未知模型)"
        models[model] = models.get(model, 0) + 1
    return stats, breakdown, zero_models


def collect_zero_token(cfg, stats, zero_models):
    """Return channels that meet both zero-token thresholds."""
    report = cfg["report"]
    min_count = int(report.get("zero_token_min", DEFAULT_ZERO_TOKEN_MIN))
    min_ratio = float(report.get("zero_token_ratio", DEFAULT_ZERO_TOKEN_RATIO))
    entries = []
    for channel_id, item in stats.items():
        count = item["zts"]
        total = item["oks"]
        if count <= 0 or total <= 0:
            continue
        ratio = count / total
        if count < min_count or ratio < min_ratio:
            continue
        entries.append(
            {
                "channel_id": channel_id,
                "count": count,
                "total": total,
                "ratio": ratio,
                "models": zero_models.get(channel_id, {}),
            }
        )
    entries.sort(key=lambda entry: entry["count"], reverse=True)
    return entries


def describe_error(content):
    """拆成状态码和一行摘要，去掉 URL 和多余空白，避免撑乱版面。"""
    text = (content or "").strip()
    match = STATUS_CODE_RE.match(text)
    status = match.group(1) if match else "未知"
    detail = text[match.end():] if match else text
    detail = WHITESPACE_RE.sub(" ", URL_RE.sub("", detail)).strip(" ,:;-")
    if len(detail) > MAX_ERROR_TEXT:
        detail = detail[:MAX_ERROR_TEXT]
        if " " in detail:
            detail = detail.rsplit(" ", 1)[0]
        detail = detail.rstrip(" ,.;:-") + "…"
    return status, detail or "无详细信息"


def fetch_channel_names(cfg):
    new_api = cfg["new_api"]
    page = 1
    page_size = 100
    names = {}
    while True:
        query = urllib.parse.urlencode({"p": page, "page_size": page_size})
        url = "{}/api/channel/?{}".format(new_api["base_url"].rstrip("/"), query)
        request = urllib.request.Request(url, method="GET")
        request.add_header("Authorization", "Bearer {}".format(new_api["access_token"]))
        with urllib.request.urlopen(request, timeout=15) as response:
            payload = json.loads(response.read().decode("utf-8"))
        if not payload.get("success"):
            raise RuntimeError("new-api channel lookup failed: {}".format(payload.get("message", "unknown error")))
        data = payload.get("data") or {}
        items = data.get("items") or []
        for channel in items:
            name = str(channel.get("name") or "").strip()
            if name:
                names[str(channel["id"])] = name
        total = int(data.get("total") or 0)
        if not items or page * page_size >= total:
            return names
        page += 1


def get_channel_names(cfg, now, dry_run):
    names = {str(key): str(value) for key, value in cfg.get("channel_names", {}).items()}
    if "new_api" not in cfg:
        return names

    health = load_health(cfg["health_file"])
    cached = health.get("channel_names")
    cached = cached if isinstance(cached, dict) else {}
    cached = {str(key): str(value) for key, value in cached.items()}
    cache_seconds = int(cfg["new_api"].get("channel_cache_seconds", DEFAULT_CHANNEL_CACHE_SECONDS))
    if cached and now - health_int(health, "channel_names_updated_at") < cache_seconds:
        names.update(cached)
        return names

    try:
        fetched = fetch_channel_names(cfg)
        names.update(fetched)
        health["channel_names"] = fetched
        health["channel_names_updated_at"] = now
        if not dry_run:
            save_health(cfg["health_file"], health)
    except Exception as exc:
        print("Channel name lookup failed; using cached or manual names: {}".format(exc))
        names.update(cached)
    return names


def channel_label(channel_names, channel_id):
    name = channel_names.get(str(channel_id), "未知渠道")
    return "{}（#{}）".format(name, channel_id)


def build_card(channel_names, since, now, stats, breakdown, zero, errs, oks):
    total = errs + oks
    span = "{}–{}".format(clock_text(since), clock_text(now))
    zero_total = sum(item["zts"] for item in stats.values())
    if total == 0:
        title = "⚪ 中转站暂无数据 {}".format(span)
        heading = "### ⚪ 中转站暂无数据"
    elif errs:
        title = "🔴 中转站异常 {}".format(span)
        heading = "### 🔴 中转站异常"
    elif zero:
        title = "🟠 中转站零 Token 预警 {}".format(span)
        heading = "### 🟠 中转站零 Token 预警"
    else:
        title = "🟢 中转站运行正常 {}".format(span)
        heading = "### 🟢 中转站运行正常"

    blocks = [heading, "**{}**".format(span), "---"]
    if total == 0:
        blocks.extend(["**请求 0**", "> 最近半小时没有消费或错误日志"])
        return title, "\n\n".join(blocks)

    failure_text = "**请求 {:,}　失败 {:,}".format(total, errs)
    if errs:
        failure_text += "（{:.1f}%）".format(errs / total * 100)
    failure_text += "**"
    zero_text = "**零 Token 成功 {:,}".format(zero_total)
    if zero_total and oks:
        zero_text += "（占成功 {:.1f}%）".format(zero_total / oks * 100)
    zero_text += "**"
    blocks.extend([failure_text, zero_text])

    ranked = sorted(
        (entry for entry in stats.items() if entry[1]["errs"] > 0),
        key=lambda entry: entry[1]["errs"],
        reverse=True,
    )
    if ranked:
        blocks.append("**渠道报错 Top {}**".format(min(len(ranked), MAX_CHANNELS)))
    for index, (channel_id, item) in enumerate(ranked[:MAX_CHANNELS], 1):
        channel_total = item["errs"] + item["oks"]
        block = [
            "**{}. {}**".format(index, channel_label(channel_names, channel_id)),
            "失败 **{} / {}（{:.1f}%）**".format(
                item["errs"], channel_total, item["errs"] / channel_total * 100
            ),
        ]
        by_label = breakdown.get(channel_id, {})
        ordered = sorted(by_label.items(), key=lambda entry: sum(entry[1].values()), reverse=True)
        visible = ordered[:MAX_ERROR_TYPES]
        block.append(
            " · ".join(
                "`{} {} ×{}`".format(status, detail, sum(models.values()))
                for (status, detail), models in visible
            )
        )
        models = {}
        for _, error_models in visible:
            for model, count in error_models.items():
                models[model] = models.get(model, 0) + count
        if models:
            model_text = "、".join(sorted(models, key=models.get, reverse=True)[:MAX_MODELS_PER_ERROR])
            block.append("模型：{}".format(model_text))
        if len(ordered) > MAX_ERROR_TYPES:
            block.append("另有 {} 类错误未展开".format(len(ordered) - MAX_ERROR_TYPES))
        blocks.append("  \n".join(block))

    if len(ranked) > MAX_CHANNELS:
        blocks.append("> 另有 {} 个报错渠道未展开".format(len(ranked) - MAX_CHANNELS))

    if zero:
        blocks.append("**零 Token 异常渠道 Top {}**".format(min(len(zero), MAX_ZERO_CHANNELS)))
        for entry in zero[:MAX_ZERO_CHANNELS]:
            block = [
                "**{}**".format(channel_label(channel_names, entry["channel_id"])),
                "零 Token **{} / {}（{:.1f}%）**".format(
                    entry["count"], entry["total"], entry["ratio"] * 100
                ),
            ]
            models = entry["models"]
            if models:
                model_text = "、".join(
                    sorted(models, key=models.get, reverse=True)[:MAX_MODELS_PER_ERROR]
                )
                block.append("模型：{}".format(model_text))
            blocks.append("  \n".join(block))
        if len(zero) > MAX_ZERO_CHANNELS:
            blocks.append("> 另有 {} 个零 Token 渠道未展开".format(len(zero) - MAX_ZERO_CHANNELS))

    if not errs and not zero:
        blocks.append("> 最近半小时未发现异常")

    return title, "\n\n".join(blocks)


def dingtalk_send(cfg, title, text):
    dingtalk = cfg["dingtalk"]
    webhook = dingtalk["webhook"]
    url = webhook
    secret = dingtalk.get("secret", "")
    if secret:
        timestamp = str(round(time.time() * 1000))
        digest = hmac.new(
            secret.encode("utf-8"),
            "{}\n{}".format(timestamp, secret).encode("utf-8"),
            digestmod=hashlib.sha256,
        ).digest()
        sign = urllib.parse.quote_plus(base64.b64encode(digest))
        url = "{}&timestamp={}&sign={}".format(webhook, timestamp, sign)

    payload = {"msgtype": "markdown", "markdown": {"title": title, "text": text}}
    request = urllib.request.Request(
        url,
        data=json.dumps(payload).encode("utf-8"),
        method="POST",
    )
    request.add_header("Content-Type", "application/json; charset=utf-8")
    with urllib.request.urlopen(request, timeout=15) as response:
        body = json.loads(response.read().decode("utf-8"))
    if body.get("errcode") != 0:
        raise RuntimeError("DingTalk send failed: {}".format(body))
    return body


def emit(cfg, dry_run, title, text):
    keyword = cfg["dingtalk"].get("keyword", "")
    if keyword and keyword not in title and keyword not in text:
        raise RuntimeError("DingTalk keyword is missing from the message: {}".format(keyword))
    if dry_run:
        print("=" * 60)
        print("[DRY-RUN] {}".format(title))
        print(text)
        return
    dingtalk_send(cfg, title, text)
    print("Sent: {}".format(title))


def run(cfg, dry_run):
    report = cfg["report"]
    now = int(time.time())
    since = now - report["window_seconds"]

    stats, breakdown, zero_models = summarize_logs(fetch_logs(cfg, since, report["max_rows"]))
    errs = sum(item["errs"] for item in stats.values())
    oks = sum(item["oks"] for item in stats.values())
    zero = collect_zero_token(cfg, stats, zero_models)
    channel_names = get_channel_names(cfg, now, dry_run) if errs + oks else {}
    title, text = build_card(channel_names, since, now, stats, breakdown, zero, errs, oks)
    emit(cfg, dry_run, title, text)


def load_health(path):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            health = json.load(handle)
    except FileNotFoundError:
        return {"consecutive_failures": 0, "last_alert": 0}
    except (OSError, ValueError) as exc:
        print("Health file is unavailable; resetting it: {}".format(exc))
        return {"consecutive_failures": 0, "last_alert": 0}
    if not isinstance(health, dict):
        print("Health file has an invalid format; resetting it")
        return {"consecutive_failures": 0, "last_alert": 0}
    return health


def health_int(health, key):
    value = health.get(key, 0)
    return value if isinstance(value, int) else 0


def save_health(path, health):
    os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
    tmp_path = path + ".tmp"
    with open(tmp_path, "w", encoding="utf-8") as handle:
        json.dump(health, handle, ensure_ascii=False, indent=2)
    os.replace(tmp_path, path)


def report_failure(cfg, dry_run, exc):
    """脚本自身跑挂了也要能被发现，否则告警中断时无人知晓。"""
    health = load_health(cfg["health_file"])
    failures = health_int(health, "consecutive_failures") + 1
    health["consecutive_failures"] = failures

    now = int(time.time())
    report = cfg["report"]
    if (
        failures >= report["failure_threshold"]
        and now - health_int(health, "last_alert") >= report["failure_silence_seconds"]
    ):
        text = "\n".join(
            [
                "### ⚠️ 中转站监控自身异常",
                "",
                "脚本已连续 **{}** 次运行失败，报错汇总可能已经中断。".format(failures),
                "",
                "**最近错误**：{}".format(str(exc)[:MAX_ERROR_TEXT]),
                "",
                "> 检测时间：{}".format(now_text()),
            ]
        )
        try:
            emit(cfg, dry_run, "中转站监控自身异常", text)
            health["last_alert"] = now
        except Exception as alert_exc:
            print("Failed to send self-monitoring alert: {}".format(alert_exc))

    if not dry_run:
        try:
            save_health(cfg["health_file"], health)
        except OSError as save_exc:
            print("Failed to write health file: {}".format(save_exc))


def main():
    parser = argparse.ArgumentParser(description="new-api 渠道半小时钉钉汇总")
    parser.add_argument(
        "-c",
        "--config",
        default="/data/stacks/new-api/channel_alert.toml",
        help="配置文件路径",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="只打印不发送，用于验证",
    )
    args = parser.parse_args()
    cfg = None
    try:
        cfg = load_config(args.config)
        run(cfg, args.dry_run)
    except Exception as exc:
        if cfg is None:
            raise SystemExit(
                "Configuration loading failed; cannot read DingTalk webhook: {}".format(exc)
            )
        try:
            report_failure(cfg, args.dry_run, exc)
        except Exception as alert_exc:
            print("Failed to send self-monitoring alert: {}".format(alert_exc))
        raise SystemExit("Channel alert script failed: {}".format(exc))
    if not args.dry_run:
        health = load_health(cfg["health_file"])
        health["consecutive_failures"] = 0
        save_health(cfg["health_file"], health)


if __name__ == "__main__":
    main()
