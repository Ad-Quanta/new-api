#!/usr/bin/env python3

import base64
import json
import os
import re
import urllib.request


API = os.getenv("GRAFANA_URL", "http://127.0.0.1:3002").rstrip("/") + "/api"
PROMETHEUS = {"type": "prometheus", "uid": "ray-prometheus"}
INFRA_FOLDER_UID = "ffwlugepjxl34d"
CLICKHOUSE_DASHBOARD_URL = (
    "https://grafana.com/api/dashboards/14192/revisions/4/download"
)
RAY_DASHBOARD_UIDS = (
    "rayDefaultDashboard",
    "rayDataDashboard",
    "rayDataLlmDashboard",
    "rayServeDashboard",
    "rayServeDeploymentDashboard",
    "rayServeLlmDashboard",
    "rayServeLlmSglangDashboard",
    "rayTrainDashboard",
)
WAREHOUSE = {
    "type": "grafana-clickhouse-datasource",
    "uid": "llm_analytics_clickhouse",
}
ALERT_FOLDER_UID = INFRA_FOLDER_UID
ALERT_GROUP = "Warehouse Infrastructure"
CONTACT_POINT_UID = "warehouse-ops-dingding"
CONTACT_POINT_NAME = "运营平台告警"
CONTACT_POINT_TITLE = (
    '{{ if eq .Status "firing" }}[FIRING]{{ else }}[RESOLVED]{{ end }} '
    "{{ .CommonLabels.alertname }}"
)
CONTACT_POINT_MESSAGE = """{{ range .Alerts }}
### {{ if eq .Status "firing" }}🚨 Alert firing{{ else }}✅ Alert resolved{{ end }}

- **Rule:** {{ .Labels.alertname }}
- **Severity:** {{ .Labels.severity }}
- **Instance:** {{ .Labels.instance }}
- **Summary:** {{ .Annotations.summary }}
- **Description:** {{ .Annotations.description }}
{{ end }}"""
ALERTS = (
    {
        "uid": "warehouse-instance-down",
        "title": "Instance down",
        "expr": 'up{job=~"node|ray"} == bool 0',
        "for": "2m",
        "severity": "critical",
        "summary": "{{ $labels.job }} target {{ $labels.instance }} is down",
        "description": "Prometheus has failed to scrape {{ $labels.job }} on {{ $labels.instance }} for 2 minutes.",
    },
    {
        "uid": "warehouse-high-cpu",
        "title": "High CPU",
        "expr": '100 * (1 - avg by (instance) (rate(node_cpu_seconds_total{job="node",mode="idle"}[5m]))) > bool 90',
        "for": "15m",
        "severity": "warning",
        "summary": "High CPU usage on {{ $labels.instance }}",
        "description": "CPU usage has remained above 90% for 15 minutes.",
    },
    {
        "uid": "warehouse-high-load",
        "title": "High load",
        "expr": 'node_load15{job="node"} / on(instance) count by (instance) (node_cpu_seconds_total{job="node",mode="idle"}) > bool 1.5',
        "for": "15m",
        "severity": "warning",
        "summary": "High system load on {{ $labels.instance }}",
        "description": "The 15-minute load average is above 1.5 per CPU.",
    },
    {
        "uid": "warehouse-low-memory",
        "title": "Low available memory",
        "expr": 'node_memory_MemAvailable_bytes{job="node"} / node_memory_MemTotal_bytes{job="node"} < bool 0.10',
        "for": "10m",
        "severity": "warning",
        "summary": "Low available memory on {{ $labels.instance }}",
        "description": "Available memory has remained below 10% for 10 minutes.",
    },
    {
        "uid": "warehouse-disk-space-low",
        "title": "Disk space low",
        "expr": 'node_filesystem_avail_bytes{job="node",fstype!~"tmpfs|overlay|squashfs",mountpoint!~"/run($|/)|/var/lib/docker/.+"} / node_filesystem_size_bytes{job="node",fstype!~"tmpfs|overlay|squashfs",mountpoint!~"/run($|/)|/var/lib/docker/.+"} < bool 0.10',
        "for": "10m",
        "severity": "critical",
        "summary": "Low disk space on {{ $labels.instance }}",
        "description": "Filesystem {{ $labels.mountpoint }} has less than 10% free space.",
    },
    {
        "uid": "warehouse-disk-fill-soon",
        "title": "Disk will fill soon",
        "expr": '(predict_linear(node_filesystem_avail_bytes{job="node",fstype!~"tmpfs|overlay|squashfs",mountpoint!~"/run($|/)|/var/lib/docker/.+"}[6h], 24 * 3600) < bool 0) * (node_filesystem_avail_bytes{job="node",fstype!~"tmpfs|overlay|squashfs",mountpoint!~"/run($|/)|/var/lib/docker/.+"} / node_filesystem_size_bytes{job="node",fstype!~"tmpfs|overlay|squashfs",mountpoint!~"/run($|/)|/var/lib/docker/.+"} < bool 0.20)',
        "for": "30m",
        "severity": "warning",
        "summary": "Disk may fill within 24 hours on {{ $labels.instance }}",
        "description": "Filesystem {{ $labels.mountpoint }} is projected to run out of space.",
    },
    {
        "uid": "warehouse-filesystem-readonly",
        "title": "Filesystem read-only",
        "expr": 'node_filesystem_readonly{job="node",fstype!~"tmpfs|overlay|squashfs"} == bool 1',
        "for": "5m",
        "severity": "critical",
        "summary": "Read-only filesystem on {{ $labels.instance }}",
        "description": "Filesystem {{ $labels.mountpoint }} has been read-only for 5 minutes.",
    },
    {
        "uid": "warehouse-high-disk-io",
        "title": "High disk I/O",
        "expr": 'rate(node_disk_io_time_seconds_total{job="node",device!~"loop.*|ram.*"}[5m]) > bool 0.90',
        "for": "15m",
        "severity": "warning",
        "summary": "High disk utilization on {{ $labels.instance }}",
        "description": "Disk {{ $labels.device }} has remained over 90% busy for 15 minutes.",
    },
    {
        "uid": "warehouse-high-swap",
        "title": "High swap usage",
        "expr": '(node_memory_SwapTotal_bytes{job="node"} > bool 0) * ((node_memory_SwapTotal_bytes{job="node"} - node_memory_SwapFree_bytes{job="node"}) / node_memory_SwapTotal_bytes{job="node"} > bool 0.50)',
        "for": "15m",
        "severity": "warning",
        "summary": "High swap usage on {{ $labels.instance }}",
        "description": "Swap usage has remained above 50% for 15 minutes.",
    },
    {
        "uid": "warehouse-clickhouse-down",
        "title": "ClickHouse instance down",
        "expr": 'up{job="clickhouse"} == bool 0',
        "for": "2m",
        "severity": "critical",
        "summary": "ClickHouse is down on {{ $labels.instance }}",
        "description": "Prometheus has failed to scrape ClickHouse on {{ $labels.instance }} for 2 minutes.",
    },
    {
        "uid": "warehouse-clickhouse-memory",
        "title": "ClickHouse high memory",
        "expr": 'ClickHouseMetrics_MemoryTracking{job="clickhouse"} / on(instance) ClickHouseAsyncMetrics_OSMemoryTotal{job="clickhouse"} > bool 0.85',
        "for": "15m",
        "severity": "warning",
        "summary": "ClickHouse memory is high on {{ $labels.instance }}",
        "description": "Tracked ClickHouse memory has remained above 85% of host memory for 15 minutes.",
    },
    {
        "uid": "warehouse-clickhouse-readonly",
        "title": "ClickHouse storage read-only",
        "expr": '(ClickHouseMetrics_ReadonlyDisks{job="clickhouse"} + ClickHouseMetrics_ReadonlyReplica{job="clickhouse"}) > bool 0',
        "for": "5m",
        "severity": "critical",
        "summary": "ClickHouse storage is read-only on {{ $labels.instance }}",
        "description": "ClickHouse has a read-only disk or replica for 5 minutes.",
    },
    {
        "uid": "warehouse-clickhouse-delayed-inserts",
        "title": "ClickHouse delayed inserts",
        "expr": 'ClickHouseMetrics_DelayedInserts{job="clickhouse"} > bool 0',
        "for": "5m",
        "severity": "warning",
        "summary": "ClickHouse inserts are delayed on {{ $labels.instance }}",
        "description": "ClickHouse has delayed inserts for 5 minutes.",
    },
    {
        "uid": "warehouse-clickhouse-parts",
        "title": "ClickHouse too many parts",
        "expr": 'ClickHouseAsyncMetrics_MaxPartCountForPartition{job="clickhouse"} > bool 500',
        "for": "15m",
        "severity": "warning",
        "summary": "ClickHouse has too many parts on {{ $labels.instance }}",
        "description": "A partition has had more than 500 active parts for 15 minutes.",
    },
    {
        "uid": "warehouse-clickhouse-distributed-queue",
        "title": "ClickHouse distributed queue backlog",
        "expr": 'ClickHouseMetrics_DistributedFilesToInsert{job="clickhouse"} > bool 1000',
        "for": "15m",
        "severity": "warning",
        "summary": "ClickHouse distributed queue is backlogged on {{ $labels.instance }}",
        "description": "The Distributed table queue has exceeded 1,000 files for 15 minutes.",
    },
)


def request(
    path: str,
    method: str = "GET",
    payload: object | None = None,
    headers: dict[str, str] | None = None,
):
    user = os.environ["GF_SECURITY_ADMIN_USER"]
    password = os.environ["GF_SECURITY_ADMIN_PASSWORD"]
    token = base64.b64encode(f"{user}:{password}".encode()).decode()
    data = None if payload is None else json.dumps(payload).encode()
    request_headers = {
        "Authorization": f"Basic {token}",
        "Content-Type": "application/json",
    }
    request_headers.update(headers or {})
    call = urllib.request.Request(
        API + path,
        data=data,
        method=method,
        headers=request_headers,
    )
    with urllib.request.urlopen(call, timeout=20) as response:
        body = response.read()
        return json.loads(body) if body else None


def panels(items: list[dict[str, object]]):
    for panel in items:
        yield panel
        yield from panels(panel.get("panels", []))


def load_dashboard(uid: str) -> dict[str, object]:
    return request(f"/dashboards/uid/{uid}")


def save_dashboard(result: dict[str, object], message: str) -> None:
    payload = {
        "dashboard": result["dashboard"],
        "overwrite": True,
        "message": message,
    }
    folder_uid = result.get("meta", {}).get("folderUid")
    if folder_uid:
        payload["folderUid"] = folder_uid
    request("/dashboards/db", "POST", payload)


def fix_ray_node_count() -> None:
    result = load_dashboard("rayDefaultDashboard")
    dashboard = result["dashboard"]
    changed = False
    for panel in panels(dashboard.get("panels", [])):
        if panel.get("title") != "Node Count":
            continue
        panel["targets"] = [
            {
                "datasource": {"type": "prometheus", "uid": "${datasource}"},
                "editorMode": "code",
                "expr": (
                    'count(ray_node_cpu_count{SessionName=~"$SessionName",'
                    'ray_io_cluster=~"$Cluster"})'
                ),
                "instant": False,
                "legendFormat": "Active nodes",
                "range": True,
                "refId": "A",
            }
        ]
        changed = True
    if not changed:
        raise RuntimeError("Ray Node Count panel was not found")
    save_dashboard(result, "Fix Node Count for static Ray clusters")
    print("Updated Ray Node Count")


def fix_ray_datasources() -> None:
    for uid in RAY_DASHBOARD_UIDS:
        result = load_dashboard(uid)
        dashboard = result["dashboard"]
        changed = False
        for variable in dashboard.get("templating", {}).get("list", []):
            if variable.get("name") != "datasource":
                continue
            current = {
                "selected": True,
                "text": "Prometheus",
                "value": PROMETHEUS["uid"],
            }
            if variable.get("regex"):
                variable["regex"] = ""
                changed = True
            if variable.get("current") != current:
                variable["current"] = current
                changed = True
        if changed:
            save_dashboard(result, "Use the shared Prometheus data source")
            print(f"Updated {dashboard['title']}")


def cluster_stat(
    panel_id: int,
    title: str,
    expression: str,
    x: int,
    unit: str = "short",
    width: int = 6,
) -> dict[str, object]:
    return {
        "id": panel_id,
        "title": title,
        "type": "stat",
        "datasource": PROMETHEUS,
        "gridPos": {"h": 4, "w": width, "x": x, "y": 0},
        "fieldConfig": {"defaults": {"unit": unit}, "overrides": []},
        "options": {
            "colorMode": "value",
            "graphMode": "area",
            "justifyMode": "auto",
            "reduceOptions": {"calcs": ["lastNotNull"], "values": False},
            "textMode": "auto",
        },
        "targets": [
            {
                "datasource": PROMETHEUS,
                "editorMode": "code",
                "expr": expression,
                "instant": True,
                "refId": "A",
            }
        ],
    }


def publish_cluster_dashboard() -> None:
    result = load_dashboard("warehouse-server-metrics")
    dashboard = result["dashboard"]
    dashboard["tags"] = sorted(set(dashboard.get("tags", []) + ["warehouse", "node_exporter"]))
    for variable in dashboard.get("templating", {}).get("list", []):
        if variable.get("name") == "ds_prometheus":
            variable["current"] = {
                "selected": True,
                "text": "Prometheus",
                "value": "ray-prometheus",
            }
        elif variable.get("name") == "job":
            variable["hide"] = 2
            variable["current"] = {"selected": True, "text": "node", "value": "node"}
        elif variable.get("name") in {"nodename", "node"}:
            variable["includeAll"] = False
            variable["multi"] = False
            variable.pop("allValue", None)
            variable["current"] = {
                "selected": True,
                "text": "master",
                "value": "master",
            }

    overview_titles = {"Online hosts", "Average CPU", "Average memory", "Firing alerts"}
    existing = [
        panel
        for panel in dashboard.get("panels", [])
        if panel.get("title") not in overview_titles | {"Host details"}
    ]
    positions = [
        panel["gridPos"]["y"]
        for panel in existing
        if isinstance(panel.get("gridPos"), dict)
        and isinstance(panel["gridPos"].get("y"), int)
    ]
    offset = max(0, 4 - min(positions or [4]))
    if offset:
        for panel in panels(existing):
            position = panel.get("gridPos")
            if isinstance(position, dict) and isinstance(position.get("y"), int):
                position["y"] += offset
    ids = [int(panel.get("id") or 0) for panel in panels(existing)]
    next_id = max(ids or [0]) + 1
    overview = [
        cluster_stat(next_id, "Online hosts", 'sum(up{job="node"})', 0),
        cluster_stat(
            next_id + 1,
            "Average CPU",
            '100 * (1 - avg(rate(node_cpu_seconds_total{job="node",mode="idle"}[5m])))',
            6,
            "percent",
        ),
        cluster_stat(
            next_id + 2,
            "Average memory",
            '100 * (1 - sum(node_memory_MemAvailable_bytes{job="node"}) / sum(node_memory_MemTotal_bytes{job="node"}))',
            12,
            "percent",
        ),
        cluster_stat(
            next_id + 3,
            "Firing alerts",
            'count(ALERTS{alertstate="firing"}) or vector(0)',
            18,
        ),
    ]
    dashboard["panels"] = overview + existing
    save_dashboard(result, "Fix warehouse host dashboard layout")
    print("Published Warehouse Cluster Server Metrics")


def set_prometheus_datasource(value: object) -> None:
    if isinstance(value, list):
        for item in value:
            set_prometheus_datasource(item)
        return
    if not isinstance(value, dict):
        return

    datasource = value.get("datasource")
    if isinstance(datasource, str) and "prometheus" in datasource.lower():
        value["datasource"] = PROMETHEUS.copy()
    elif isinstance(datasource, dict) and datasource.get("type") == "prometheus":
        value["datasource"] = PROMETHEUS.copy()
    for item in value.values():
        set_prometheus_datasource(item)


def migrate_clickhouse_panels(items: list[dict[str, object]]) -> None:
    replacements = {
        "ClickHouseMetrics_BackgroundPoolTask": (
            "ClickHouseMetrics_BackgroundMergesAndMutationsPoolTask"
        ),
        "ClickHouseMetrics_PartsInMemory": "ClickHouseMetrics_PartsActive",
    }
    obsolete = (
        "aliasColors",
        "bars",
        "dashes",
        "dashLength",
        "fill",
        "fillGradient",
        "hiddenSeries",
        "legend",
        "lines",
        "linewidth",
        "nullPointMode",
        "percentage",
        "pointradius",
        "points",
        "renderer",
        "seriesOverrides",
        "spaceLength",
        "stack",
        "steppedLine",
        "thresholds",
        "tooltip",
        "xaxis",
        "yaxes",
        "yaxis",
    )
    for panel in panels(items):
        for target in panel.get("targets", []):
            expression = target.get("expr", "")
            for old, new in replacements.items():
                expression = expression.replace(old, new)
            target["expr"] = expression

        if panel.get("title") == "Merge duration (avg)":
            panel["title"] = "Longest running merge"
            panel["targets"][0]["expr"] = (
                'ClickHouseAsyncMetrics_LongestRunningMerge{instance=~"$instance"}'
            )

        if panel.get("type") != "graph":
            continue
        axes = panel.get("yaxes", [{}])
        unit = axes[0].get("format", "short") if axes else "short"
        if panel.get("title") == "Longest running merge":
            unit = "s"
        legend = panel.get("legend", {})
        calculations = [
            calculation
            for enabled, calculation in (
                (legend.get("avg"), "mean"),
                (legend.get("current"), "lastNotNull"),
                (legend.get("max"), "max"),
                (legend.get("min"), "min"),
            )
            if enabled
        ]
        panel["type"] = "timeseries"
        panel["fieldConfig"] = {
            "defaults": {"unit": unit},
            "overrides": [],
        }
        panel["options"] = {
            "legend": {
                "calcs": calculations,
                "displayMode": "table" if calculations else "list",
                "placement": "bottom",
            },
            "tooltip": {"mode": "multi", "sort": "none"},
        }
        for key in obsolete:
            panel.pop(key, None)


def publish_clickhouse_dashboard() -> None:
    with urllib.request.urlopen(CLICKHOUSE_DASHBOARD_URL, timeout=30) as response:
        dashboard = json.load(response)

    dashboard.pop("__inputs", None)
    dashboard["id"] = None
    dashboard["uid"] = "warehouse-clickhouse"
    dashboard["title"] = "Warehouse ClickHouse Cluster"
    dashboard["version"] = 0
    dashboard["refresh"] = "30s"
    dashboard["tags"] = sorted(
        set(dashboard.get("tags", []) + ["warehouse", "infrastructure"])
    )
    set_prometheus_datasource(dashboard)
    migrate_clickhouse_panels(dashboard.get("panels", []))

    for variable in dashboard.get("templating", {}).get("list", []):
        if variable.get("name") == "datasource":
            variable["regex"] = ""
            variable["current"] = {
                "selected": True,
                "text": "Prometheus",
                "value": PROMETHEUS["uid"],
            }
        elif variable.get("name") == "instance":
            variable["allValue"] = ".*"
            variable["includeAll"] = True
            variable["multi"] = True
            variable["current"] = {
                "selected": True,
                "text": ["All"],
                "value": ["$__all"],
            }
            variable["query"] = {
                "query": 'label_values(ClickHouse_Info{job="clickhouse"}, instance)',
                "refId": "Prometheus-instance-Variable-Query",
            }

    existing = [panel for panel in dashboard.get("panels", []) if panel.get("id") != 14]
    for panel in existing:
        position = panel.get("gridPos")
        if isinstance(position, dict) and position.get("y", 0) >= 8:
            position["y"] -= 4

    stats = [
        cluster_stat(1001, "Online nodes", 'sum(up{job="clickhouse"})', 0, width=4),
        cluster_stat(
            1002,
            "Running queries",
            'sum(ClickHouseMetrics_Query{job="clickhouse"})',
            4,
            width=4,
        ),
        cluster_stat(
            1003,
            "Tracked memory",
            'sum(ClickHouseMetrics_MemoryTracking{job="clickhouse"})',
            8,
            "bytes",
            4,
        ),
        cluster_stat(
            1004,
            "Maximum parts",
            'max(ClickHouseAsyncMetrics_MaxPartCountForPartition{job="clickhouse"})',
            12,
            width=4,
        ),
        cluster_stat(
            1005,
            "Distributed queue",
            'sum(ClickHouseMetrics_DistributedFilesToInsert{job="clickhouse"})',
            16,
            width=4,
        ),
        cluster_stat(
            1006,
            "Minimum uptime",
            'min(ClickHouseAsyncMetrics_Uptime{job="clickhouse"})',
            20,
            "s",
            4,
        ),
    ]
    dashboard["panels"] = stats + existing
    save_dashboard(
        {"dashboard": dashboard, "meta": {"folderUid": INFRA_FOLDER_UID}},
        "Import and adapt Grafana Library ClickHouse dashboard 14192 revision 4",
    )
    print("Published Warehouse ClickHouse Cluster")


def publish_contact_point() -> None:
    webhook_url = os.getenv("GRAFANA_DINGTALK_URL")
    existing = {
        contact["uid"]: contact
        for contact in request("/v1/provisioning/contact-points") or []
        if contact.get("uid")
    }
    if not webhook_url:
        if CONTACT_POINT_UID not in existing:
            raise RuntimeError("GRAFANA_DINGTALK_URL is required")
        print(f"Kept existing contact point {CONTACT_POINT_NAME}")
        return

    contact_point = {
        "uid": CONTACT_POINT_UID,
        "name": CONTACT_POINT_NAME,
        "type": "dingding",
        "settings": {
            "url": webhook_url,
            "msgType": "actionCard",
            "title": CONTACT_POINT_TITLE,
            "message": CONTACT_POINT_MESSAGE,
        },
        "disableResolveMessage": False,
    }
    headers = {"X-Disable-Provenance": "true"}
    if CONTACT_POINT_UID in existing:
        request(
            f"/v1/provisioning/contact-points/{CONTACT_POINT_UID}",
            "PUT",
            contact_point,
            headers,
        )
    else:
        request(
            "/v1/provisioning/contact-points",
            "POST",
            contact_point,
            headers,
        )
    print(f"Published contact point {CONTACT_POINT_NAME}")


def alert_rule(spec: dict[str, str]) -> dict[str, object]:
    prometheus_query = {
        "refId": "A",
        "queryType": "",
        "relativeTimeRange": {"from": 21600, "to": 0},
        "datasourceUid": PROMETHEUS["uid"],
        "model": {
            "datasource": PROMETHEUS,
            "editorMode": "code",
            "expr": spec["expr"],
            "instant": True,
            "intervalMs": 1000,
            "legendFormat": "__auto",
            "maxDataPoints": 43200,
            "range": False,
            "refId": "A",
        },
    }
    reduce_query = {
        "refId": "B",
        "queryType": "",
        "relativeTimeRange": {"from": 0, "to": 0},
        "datasourceUid": "__expr__",
        "model": {
            "datasource": {"type": "__expr__", "uid": "__expr__"},
            "expression": "A",
            "intervalMs": 1000,
            "maxDataPoints": 43200,
            "reducer": "last",
            "refId": "B",
            "settings": {"mode": ""},
            "type": "reduce",
        },
    }
    threshold_query = {
        "refId": "C",
        "queryType": "",
        "relativeTimeRange": {"from": 0, "to": 0},
        "datasourceUid": "__expr__",
        "model": {
            "conditions": [
                {
                    "evaluator": {"params": [0], "type": "gt"},
                    "operator": {"type": "and"},
                    "query": {"params": ["C"]},
                    "reducer": {"params": [], "type": "last"},
                    "type": "query",
                }
            ],
            "datasource": {"type": "__expr__", "uid": "__expr__"},
            "expression": "B",
            "intervalMs": 1000,
            "maxDataPoints": 43200,
            "refId": "C",
            "type": "threshold",
        },
    }
    return {
        "uid": spec["uid"],
        "orgID": 1,
        "folderUID": ALERT_FOLDER_UID,
        "ruleGroup": ALERT_GROUP,
        "title": spec["title"],
        "condition": "C",
        "data": [prometheus_query, reduce_query, threshold_query],
        "noDataState": "OK",
        "execErrState": "Error",
        "for": spec["for"],
        "annotations": {
            "summary": spec["summary"],
            "description": spec["description"],
        },
        "labels": {"severity": spec["severity"]},
        "notification_settings": {
            "receiver": CONTACT_POINT_NAME,
            "group_by": ["grafana_folder", "alertname"],
            "group_wait": "30s",
            "group_interval": "5m",
            "repeat_interval": "4h",
        },
        "isPaused": False,
    }


def publish_alert_rules() -> None:
    existing = {
        rule["uid"] for rule in request("/v1/provisioning/alert-rules") or []
    }
    headers = {"X-Disable-Provenance": "true"}
    for spec in ALERTS:
        rule = alert_rule(spec)
        if spec["uid"] in existing:
            request(
                f"/v1/provisioning/alert-rules/{spec['uid']}",
                "PUT",
                rule,
                headers,
            )
        else:
            request("/v1/provisioning/alert-rules", "POST", rule, headers)
    print(f"Published {len(ALERTS)} Grafana-managed alert rules")


def update_sql_dashboard(
    uid: str,
    replacements: list[tuple[str, str]],
) -> None:
    result = load_dashboard(uid)
    dashboard = result["dashboard"]
    changed = rewrite_dashboard(dashboard, replacements)
    if changed:
        save_dashboard(result, "Move dashboard queries to warehouse ADS")
        print(f"Updated {dashboard['title']}")


def fix_target_datasources(uid: str) -> None:
    result = load_dashboard(uid)
    dashboard = result["dashboard"]
    changed = False
    for panel in panels(dashboard.get("panels", [])):
        datasource = panel.get("datasource")
        if not isinstance(datasource, dict):
            continue
        for target in panel.get("targets", []):
            if isinstance(target, dict) and not target.get("datasource"):
                target["datasource"] = datasource.copy()
                changed = True
    if changed:
        save_dashboard(result, "Add missing panel target data sources")
        print(f"Updated {dashboard['title']}")


def rewrite_dashboard(
    value: object,
    replacements: list[tuple[str, str]],
) -> bool:
    changed = False
    if isinstance(value, list):
        for item in value:
            if rewrite_dashboard(item, replacements):
                changed = True
        return changed
    if not isinstance(value, dict):
        return False

    datasource = value.get("datasource")
    if (
        isinstance(datasource, dict)
        and datasource.get("type") == WAREHOUSE["type"]
        and datasource != WAREHOUSE
    ):
        value["datasource"] = WAREHOUSE.copy()
        changed = True

    for key, item in list(value.items()):
        if isinstance(item, str):
            updated = item
            for old, new in replacements:
                updated = re.sub(old, new, updated, flags=re.IGNORECASE)
            if updated != item:
                value[key] = updated
                changed = True
        elif rewrite_dashboard(item, replacements):
            changed = True
    return changed


def main() -> None:
    fix_ray_datasources()
    fix_ray_node_count()
    publish_cluster_dashboard()
    publish_clickhouse_dashboard()
    publish_contact_point()
    publish_alert_rules()
    fix_target_datasources("dafit-analytics-dashboard")
    update_sql_dashboard(
        "se295v4",
        [
            (r"\b(?:new_api\.|ods\.)?logs\b", "ads.new_api_usage"),
        ],
    )
    ga4_tables = [
        (r'"analytics"\."ga4_events_grafana"', "ads.ga4_ads_click"),
        (r"\banalytics\.ga4_events_grafana\b", "ads.ga4_ads_click"),
        (r"\banalytics\.ga4_events\b", "ads.ga4_ads_click"),
        (r"\bods\.ga4_events_grafana\b", "ads.ga4_ads_click"),
        (r"\bods\.ga4_events\b", "ads.ga4_ads_click"),
    ]
    for uid in (
        "adscw4c",
        "111ae2fd-f63b-4f32-8d34-fb5e10dc8a6e",
        "e8c1c633-a75b-438d-a8f7-97ca972f77b8",
        "eacca2dd-b3f6-40ef-81ad-ef8b40a27f37",
    ):
        update_sql_dashboard(uid, ga4_tables)


if __name__ == "__main__":
    main()
