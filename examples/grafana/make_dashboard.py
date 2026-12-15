"""Generate the Grafana dashboard for the demo.

    python examples/grafana/make_dashboard.py examples/grafana/dashboards/redpanda-timelag.json

Edit this file, not the JSON: the JSON is generated output.
"""

from __future__ import annotations

import json
import sys
from typing import Any

DS = {"type": "prometheus", "uid": "prometheus"}
G = 'group=~"$group"'  # the dashboard's "Consumer group" variable

Json = dict[str, Any]
_next_id = 0


def target(expr: str, legend: str, ref: str = "A", instant: bool = False) -> Json:
    t: Json = {"datasource": DS, "expr": expr, "legendFormat": legend, "refId": ref}
    if instant:
        t["instant"] = True
        t["range"] = False
    return t


def thresholds(*steps: tuple[str, float | None]) -> Json:
    return {"mode": "absolute", "steps": [{"color": c, "value": v} for c, v in steps]}


def panel(
    kind: str, title: str, pos: tuple[int, int, int, int], targets: list[Json], desc: str
) -> Json:
    global _next_id
    _next_id += 1
    x, y, w, h = pos
    return {
        "id": _next_id,
        "type": kind,
        "title": title,
        "description": desc,
        "datasource": DS,
        "gridPos": {"x": x, "y": y, "w": w, "h": h},
        "targets": targets,
    }


def stat(
    title: str,
    pos: tuple[int, int],
    expr: str,
    unit: str,
    steps: Json,
    desc: str,
    mappings: list[Json] | None = None,
) -> Json:
    p = panel("stat", title, (*pos, 6, 4), [target(expr, "", instant=True)], desc)
    p["fieldConfig"] = {
        "defaults": {
            "unit": unit,
            "decimals": 1 if unit == "s" else 0,
            "thresholds": steps,
            "mappings": mappings or [],
            "color": {"mode": "thresholds"},
        },
        "overrides": [],
    }
    p["options"] = {
        "reduceOptions": {"calcs": ["lastNotNull"], "fields": "", "values": False},
        "colorMode": "background",
        "graphMode": "area",
        "textMode": "value",
        "justifyMode": "center",
    }
    return p


def series(
    title: str,
    pos: tuple[int, int, int, int],
    targets: list[Json],
    unit: str,
    desc: str,
    overrides: list[Json] | None = None,
    custom: Json | None = None,
    legend_calcs: list[str] | None = None,
    threshold_line: float | None = None,
    counts: bool = False,
) -> Json:
    p = panel("timeseries", title, pos, targets, desc)
    c: Json = {"lineWidth": 2, "fillOpacity": 10, "showPoints": "never", "spanNulls": False}
    c.update(custom or {})
    defaults: Json = {"unit": unit, "min": 0, "custom": c, "color": {"mode": "palette-classic"}}
    if counts:
        # Small whole numbers (flags, alert counts): an axis from 0 to at least 1, no decimals.
        # Otherwise Grafana draws 0-100 when every value is 0.
        c["axisSoftMax"] = 1
        defaults["decimals"] = 0
    if threshold_line is not None:
        # A dashed red line at the threshold (e.g. the SLO).
        c["thresholdsStyle"] = {"mode": "dashed"}
        defaults["thresholds"] = thresholds(("transparent", None), ("red", threshold_line))
    p["fieldConfig"] = {"defaults": defaults, "overrides": overrides or []}
    p["options"] = {
        "legend": {
            "displayMode": "table" if legend_calcs else "list",
            "placement": "bottom",
            "calcs": legend_calcs or [],
        },
        "tooltip": {"mode": "multi", "sort": "desc"},
    }
    return p


def dashed(name_regex: str) -> Json:
    return {
        "matcher": {"id": "byRegexp", "options": name_regex},
        "properties": [{"id": "custom.lineStyle", "value": {"fill": "dash", "dash": [8, 6]}}],
    }


PANELS = [
    # Row 1: at a glance
    stat(
        "Worst time lag",
        (0, 0),
        f"max(redpanda_consumer_group_lag_seconds_max{{{G}}})",
        "s",
        thresholds(("green", None), ("orange", 30), ("red", 60)),
        "Age of the oldest unconsumed message, across the selected groups. "
        "The SLO alert fires above 60 s.",
    ),
    stat(
        "Messages behind",
        (6, 0),
        f"sum(redpanda_consumer_group_offset_lag{{{G}}})",
        "short",
        thresholds(("text", None)),
        "Message-count lag (high watermark minus committed offset), summed over partitions.",
    ),
    stat(
        "Stuck partitions",
        (12, 0),
        f"sum(redpanda_consumer_group_committed_ahead_of_log{{{G}}}) or vector(0)",
        "short",
        thresholds(("green", None), ("red", 1)),
        "Partitions whose committed offset is past the end of the log for 2 cycles "
        "(e.g. topic recreated).",
    ),
    stat(
        "Exporter",
        (18, 0),
        'max(up{job="timelag-exporter"}) or vector(0)',
        "none",
        thresholds(("red", None), ("green", 1)),
        "Whether Prometheus can scrape the exporter.",
        mappings=[{"type": "value", "options": {"0": {"text": "DOWN"}, "1": {"text": "UP"}}}],
    ),
    # Row 2: time lag
    series(
        "Time lag by group (SLO 60 s)",
        (0, 4, 12, 9),
        [target(f"redpanda_consumer_group_lag_seconds_max{{{G}}}", "{{group}}")],
        "s",
        "redpanda_consumer_group_lag_seconds_max: the metric to alert on. "
        "The dashed line is the demo's 60 s SLO.",
        legend_calcs=["lastNotNull", "max"],
        threshold_line=60,
    ),
    series(
        "Time lag by partition",
        (12, 4, 12, 9),
        [
            target(
                f"redpanda_consumer_group_lag_seconds{{{G}}}", "{{group}} {{topic}}/{{partition}}"
            )
        ],
        "s",
        "redpanda_consumer_group_lag_seconds, interpolated from the exporter's offset history.",
        legend_calcs=["lastNotNull", "max"],
    ),
    # Row 3: interpolated vs exact, messages vs seconds
    series(
        "Interpolated vs exact time lag",
        (0, 13, 12, 8),
        [
            target(
                f"max by (group) (redpanda_consumer_group_lag_seconds{{{G}}})",
                "{{group}} interpolated",
                "A",
            ),
            target(
                f"max by (group) (redpanda_consumer_group_lag_seconds_exact{{{G}}})",
                "{{group}} exact",
                "B",
            ),
        ],
        "s",
        "Exact mode reads the record at the committed offset. The two should agree within "
        "about one sample interval. Exact uses producer timestamps, so producer clock skew "
        "shows here.",
        overrides=[dashed(".* exact")],
    ),
    series(
        "Messages behind: exporter vs Redpanda built-in",
        (12, 13, 12, 8),
        [
            target(
                f"max by (group) (redpanda_consumer_group_offset_lag{{{G}}})",
                "{{group}} exporter",
                "A",
            ),
            target(
                "max by (redpanda_group) "
                '(redpanda_kafka_consumer_group_lag_max{redpanda_group=~"$group"})',
                "{{redpanda_group}} Redpanda lag_max",
                "B",
            ),
        ],
        "short",
        "Both lines are the largest message lag of any partition in the group. Redpanda "
        "recalculates its built-in redpanda_kafka_consumer_group_lag_max only every "
        "consumer_group_lag_collection_interval_sec (60 s by default), so it moves in steps and "
        "can be up to a minute stale; the exporter recomputes every sample. Either way it is a "
        "message count: the same number can mean seconds or hours of delay, so alert on the "
        "time-lag panels above.",
        overrides=[dashed(".* Redpanda lag_max")],
    ),
    # Row 4: alerts, flags, freshness, health
    series(
        "Firing alerts",
        (0, 21, 8, 7),
        [
            target(
                'sum by (alertname) (ALERTS{alertstate="firing"}) '
                'or label_replace(vector(0), "alertname", "none firing", "", "")',
                "{{alertname}}",
            )
        ],
        "short",
        "Prometheus alert rules from examples/prometheus/alerts.yml.",
        custom={"drawStyle": "bars", "fillOpacity": 60},
        counts=True,
    ),
    series(
        "Lower-bound and stuck flags",
        (8, 21, 8, 7),
        [
            target(
                f"sum by (group) (redpanda_consumer_group_lag_truncated{{{G}}})",
                "{{group}} truncated (lower bound)",
                "A",
            ),
            target(
                f"sum by (group) (redpanda_consumer_group_committed_ahead_of_log{{{G}}})",
                "{{group}} ahead of log",
                "B",
            ),
        ],
        "short",
        "truncated: lag is older than the history window, so the value is a lower bound. "
        "ahead of log: committed offset past the end of the log (stuck consumer).",
        counts=True,
    ),
    series(
        "Seconds since commit moved",
        (16, 21, 8, 7),
        [
            target(
                f"max by (group) (redpanda_consumer_group_seconds_since_commit_change{{{G}}})",
                "{{group}}",
            )
        ],
        "s",
        "How long the committed offset has not moved, counted from when the exporter first saw it.",
    ),
    series(
        "Exporter health",
        (0, 28, 24, 6),
        [
            target(
                "sum by (source) (rate(timelag_scrape_errors_total[1m]))",
                "{{source}} errors/s",
                "A",
            ),
            target(
                "histogram_quantile(0.95, sum by (le, source) "
                "(rate(timelag_scrape_duration_seconds_bucket[1m])))",
                "{{source}} p95 scrape duration",
                "B",
            ),
        ],
        "short",
        "Scrape errors and duration per source (metrics, kafka, exact).",
        custom={"axisSoftMax": 1},
        overrides=[
            {
                "matcher": {"id": "byRegexp", "options": ".*duration"},
                "properties": [
                    {"id": "unit", "value": "s"},
                    {"id": "custom.axisPlacement", "value": "right"},
                ],
            }
        ],
    ),
]

GROUP_VARIABLE = {
    "name": "group",
    "label": "Consumer group",
    "type": "query",
    "datasource": DS,
    "query": {
        "query": "label_values(redpanda_consumer_group_lag_seconds_max, group)",
        "refId": "group",
    },
    "definition": "label_values(redpanda_consumer_group_lag_seconds_max, group)",
    "refresh": 2,
    "includeAll": True,
    "multi": True,
    "allValue": ".*",
    "current": {"selected": True, "text": ["All"], "value": ["$__all"]},
    "sort": 1,
}

DASHBOARD = {
    "uid": "redpanda-timelag",
    "title": "Redpanda consumer group time lag",
    "description": "Time-based consumer group lag from the timelag exporter.",
    "tags": ["redpanda", "consumer-lag"],
    "timezone": "browser",
    "schemaVersion": 39,
    "version": 1,
    "editable": True,
    "graphTooltip": 1,
    "refresh": "5s",
    "time": {"from": "now-15m", "to": "now"},
    "templating": {"list": [GROUP_VARIABLE]},
    "annotations": {"list": []},
    "panels": PANELS,
}

if __name__ == "__main__":
    with open(sys.argv[1], "w") as f:
        json.dump(DASHBOARD, f, indent=2)
        f.write("\n")
    print(f"wrote {len(PANELS)} panels to {sys.argv[1]}")
