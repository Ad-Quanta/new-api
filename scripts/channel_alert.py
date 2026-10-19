#!/usr/bin/env python3
"""new-api 渠道报错汇总：按渠道统计 ClickHouse 日志，有报错推钉钉。

两种模式：
  默认      统计最近一个窗口，没有报错就不发
  --hourly  统计最近一小时，无论有没有报错都发，兼作心跳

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
MAX_ERROR_TYPES = 5
MAX_MODELS_PER_ERROR = 3
MAX_CHANNELS = 5


def load_config(path):
    if not os.path.exists(path):
        raise RuntimeError("配置文件不存在：{}".format(path))
    try:
        with open(path, "rb") as handle:
            return tomllib.load(handle)
    except (OSError, tomllib.TOMLDecodeError) as exc:
        raise RuntimeError("配置文件读取失败：{}".format(exc)) from exc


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
        "SELECT channel_id, type, if(type = {error_type}, content, ''), model_name "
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
    """归总成每渠道的 errs/oks，以及「错误内容 -> 模型 -> 次数」的分布。"""
    stats, breakdown = {}, {}
    for channel_id, log_type, content, model_name in rows:
        item = stats.setdefault(channel_id, {"errs": 0, "oks": 0})
        if log_type != LOG_TYPE_ERROR:
            item["oks"] += 1
            continue
        item["errs"] += 1
        label = describe_error(content)
        models = breakdown.setdefault(channel_id, {}).setdefault(label, {})
        model = model_name or "(未知模型)"
        models[model] = models.get(model, 0) + 1
    return stats, breakdown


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


def channel_label(cfg, channel_id):
    name = cfg.get("channel_names", {}).get(str(channel_id))
    return name or "#{}".format(channel_id)


def build_card(cfg, since, now, stats, breakdown, errs, oks, hourly):
    total = errs + oks
    span = "{}–{}".format(clock_text(since), clock_text(now))
    if hourly:
        title = "中转站小时汇总 {}".format(span)
        heading = "📊 中转站小时汇总 · {}".format(span)
    else:
        title = "中转站报错 {}".format(span)
        heading = "🔴 中转站报错 · {}".format(span)

    if errs:
        summary = "请求 {} · 报错 {} · 报错率 {:.1f}%".format(total, errs, errs / total * 100)
    else:
        summary = "请求 {} · 无报错".format(total)

    ranked = sorted(
        (entry for entry in stats.items() if entry[1]["errs"] > 0),
        key=lambda entry: entry[1]["errs"],
        reverse=True,
    )
    blocks = [heading, summary]
    for channel_id, item in ranked[:MAX_CHANNELS]:
        channel_total = item["errs"] + item["oks"]
        block = [
            "**渠道 {}** — {} 请求 / {} 报错（{:.1f}%）".format(
                channel_label(cfg, channel_id),
                channel_total,
                item["errs"],
                item["errs"] / channel_total * 100,
            )
        ]
        by_label = breakdown.get(channel_id, {})
        ordered = sorted(by_label.items(), key=lambda entry: sum(entry[1].values()), reverse=True)
        for (status, detail), models in ordered[:MAX_ERROR_TYPES]:
            count = sum(models.values())
            model_text = "、".join(sorted(models, key=models.get, reverse=True)[:MAX_MODELS_PER_ERROR])
            block.append("　**错误码**：{} ×{}".format(status, count))
            block.append("　　**模型**：{}".format(model_text))
            block.append("　　**错误说明**：{}".format(detail))
        if len(ordered) > MAX_ERROR_TYPES:
            block.append("　　另有 {} 类报错已折叠".format(len(ordered) - MAX_ERROR_TYPES))
        blocks.append(block)

    if len(ranked) > MAX_CHANNELS:
        blocks.append("另有 {} 个渠道报错未列出".format(len(ranked) - MAX_CHANNELS))

    text = "\n\n".join(
        block if isinstance(block, str) else "  \n".join(block)
        for block in blocks
    )
    return title, text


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
        raise RuntimeError("钉钉发送失败: {}".format(body))
    return body


def emit(cfg, dry_run, title, text):
    keyword = cfg["dingtalk"].get("keyword", "")
    if keyword and keyword not in title and keyword not in text:
        raise RuntimeError("消息不含钉钉关键词「{}」，会被拒收".format(keyword))
    if dry_run:
        print("=" * 60)
        print("[DRY-RUN] {}".format(title))
        print(text)
        return
    dingtalk_send(cfg, title, text)
    print("已发送：{}".format(title))


def run(cfg, hourly, dry_run):
    report = cfg["report"]
    seconds = report["hourly_seconds"] if hourly else report["window_seconds"]
    now = int(time.time())
    since = now - seconds

    stats, breakdown = summarize_logs(fetch_logs(cfg, since, report["max_rows"]))
    errs = sum(item["errs"] for item in stats.values())
    oks = sum(item["oks"] for item in stats.values())

    if not hourly and errs == 0:
        print("窗口内 {} 次请求，无报错，不发送".format(oks))
        return

    title, text = build_card(cfg, since, now, stats, breakdown, errs, oks, hourly)
    emit(cfg, dry_run, title, text)


def load_health(path):
    try:
        with open(path, "r", encoding="utf-8") as handle:
            health = json.load(handle)
    except FileNotFoundError:
        return {"consecutive_failures": 0, "last_alert": 0}
    except (OSError, ValueError) as exc:
        print("health 文件不可用，已重置：{}".format(exc))
        return {"consecutive_failures": 0, "last_alert": 0}
    if not isinstance(health, dict):
        print("health 文件格式异常，已重置")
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
                "### ⚠️ 中转站报错脚本自身异常",
                "",
                "脚本已连续 **{}** 次运行失败，报错汇总可能已经中断。".format(failures),
                "",
                "**最近错误**：{}".format(str(exc)[:MAX_ERROR_TEXT]),
                "",
                "> 检测时间：{}".format(now_text()),
            ]
        )
        try:
            emit(cfg, dry_run, "中转站报错脚本自身异常", text)
            health["last_alert"] = now
        except Exception as alert_exc:
            print("自身异常告警发送失败：{}".format(alert_exc))

    if not dry_run:
        try:
            save_health(cfg["health_file"], health)
        except OSError as save_exc:
            print("health 文件写入失败：{}".format(save_exc))


def main():
    parser = argparse.ArgumentParser(description="new-api 渠道报错钉钉汇总")
    parser.add_argument(
        "-c",
        "--config",
        default="/data/stacks/new-api/channel_alert.toml",
        help="配置文件路径",
    )
    parser.add_argument(
        "--hourly",
        action="store_true",
        help="小时汇总模式，没有报错也发送",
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
        run(cfg, args.hourly, args.dry_run)
    except Exception as exc:
        if cfg is None:
            raise SystemExit(
                "配置加载失败，无法读取钉钉 webhook，告警未发送：{}".format(exc)
            )
        try:
            report_failure(cfg, args.dry_run, exc)
        except Exception as alert_exc:
            print("自身异常告警发送失败：{}".format(alert_exc))
        raise SystemExit("报错汇总脚本运行失败：{}".format(exc))
    if not args.dry_run:
        health = load_health(cfg["health_file"])
        health["consecutive_failures"] = 0
        save_health(cfg["health_file"], health)


if __name__ == "__main__":
    main()
