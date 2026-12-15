"""Offset source that scrapes Redpanda's ``/public_metrics`` endpoint(s)."""

from __future__ import annotations

import logging
import ssl
from collections.abc import Iterable
from dataclasses import dataclass, field
from typing import TypeVar

import httpx
from prometheus_client.parser import text_string_to_metric_families

from timelag.sources.base import GroupTopicPartition, SourceError, TopicPartition

logger = logging.getLogger(__name__)

MAX_OFFSET = "redpanda_kafka_max_offset"
COMMITTED_OFFSET = "redpanda_kafka_consumer_group_committed_offset"
CONSUMERS = "redpanda_kafka_consumer_group_consumers"

_K = TypeVar("_K")

# Consecutive refreshes without committed_offset before it's logged as an error.
MISSING_COMMITTED_ERROR_AFTER = 20

ENABLE_METRICS_HINT = (
    "rpk cluster config set enable_consumer_group_metrics "
    '\'["group", "partition", "consumer_lag"]\''
)


@dataclass(slots=True)
class ParsedMetrics:
    """Offsets extracted from one or more ``/public_metrics`` payloads."""

    latest_offsets: dict[TopicPartition, int] = field(default_factory=dict)
    committed_offsets: dict[GroupTopicPartition, int] = field(default_factory=dict)
    active_consumers: dict[str, int] = field(default_factory=dict)
    has_committed_family: bool = False
    """``committed_offset`` was exported at all (needs the ``partition`` option)."""
    has_consumers_family: bool = False
    """``consumers`` was exported at all (needs the ``group`` option)."""


def _put_max(target: dict[_K, int], key: _K, value: int) -> None:
    # The same series can come from several brokers/shards: keep the max,
    # mirroring `max by (...)` in Redpanda's documented PromQL.
    current = target.get(key)
    if current is None or value > current:
        target[key] = value


def parse_public_metrics(payloads: Iterable[str]) -> ParsedMetrics:
    """Parse and merge Prometheus text payloads. Pure; no I/O."""
    out = ParsedMetrics()
    for text in payloads:
        for family in text_string_to_metric_families(text):
            if family.name == MAX_OFFSET:
                for s in family.samples:
                    if s.labels.get("redpanda_namespace") != "kafka":
                        continue  # skip kafka_internal, redpanda (controller), ...
                    try:
                        key = (s.labels["redpanda_topic"], int(s.labels["redpanda_partition"]))
                    except (KeyError, ValueError):
                        continue
                    _put_max(out.latest_offsets, key, int(s.value))
            elif family.name == COMMITTED_OFFSET:
                out.has_committed_family = True
                for s in family.samples:
                    try:
                        gkey = (
                            s.labels["redpanda_group"],
                            s.labels["redpanda_topic"],
                            int(s.labels["redpanda_partition"]),
                        )
                    except (KeyError, ValueError):
                        continue
                    _put_max(out.committed_offsets, gkey, int(s.value))
            elif family.name == CONSUMERS:
                out.has_consumers_family = True
                for s in family.samples:
                    group = s.labels.get("redpanda_group")
                    if group is not None:
                        _put_max(out.active_consumers, group, int(s.value))
    return out


def redact_url(url: str) -> str:
    """Scheme, host, port and path only: drops userinfo, query and fragment."""
    try:
        u = httpx.URL(url)
    except Exception:
        return "<invalid url>"
    port = f":{u.port}" if u.port is not None else ""
    return f"{u.scheme}://{u.host}{port}{u.path}"


def _ssl_context(ca_file: str | None, insecure_skip_verify: bool) -> ssl.SSLContext:
    ctx = ssl.create_default_context(cafile=ca_file)
    if insecure_skip_verify:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    return ctx


class PublicMetricsSource:
    """Scrapes every configured broker each cycle and merges the results.

    A refresh fails as a whole if any URL fails, so a partial view (missing the
    partitions led by an unreachable broker) never reaches the history.
    """

    name = "metrics"

    def __init__(
        self,
        urls: list[str],
        *,
        timeout_seconds: float = 10.0,
        bearer_token: str | None = None,
        basic_auth: tuple[str, str] | None = None,
        ca_file: str | None = None,
        insecure_skip_verify: bool = False,
        transport: httpx.BaseTransport | None = None,
    ) -> None:
        if not urls:
            raise ValueError("at least one metrics URL is required")
        if bearer_token is not None and basic_auth is not None:
            raise ValueError("use either bearer or basic auth, not both")
        # httpx logs every request URL at INFO, including userinfo and query
        # string, which can hold credentials. Keep it (and httpcore) quiet.
        for name in ("httpx", "httpcore"):
            logging.getLogger(name).setLevel(logging.WARNING)
        self._urls = list(urls)
        headers = {"Authorization": f"Bearer {bearer_token}"} if bearer_token else None
        auth = httpx.BasicAuth(*basic_auth) if basic_auth else None
        self._client = httpx.Client(
            timeout=timeout_seconds,
            headers=headers,
            auth=auth,
            verify=_ssl_context(ca_file, insecure_skip_verify),
            transport=transport,
            follow_redirects=False,
        )
        self._snapshot = ParsedMetrics()
        self._missing_committed = 0
        self._warned_consumers = False

    def refresh(self) -> None:
        payloads = [self._fetch(url) for url in self._urls]
        parsed = parse_public_metrics(payloads)
        self._check_families(parsed)
        self._snapshot = parsed

    def _fetch(self, url: str) -> str:
        safe = redact_url(url)
        try:
            resp = self._client.get(url)
        except httpx.HTTPError as exc:
            # Don't chain or str() the httpx error: its message can embed the full URL.
            raise SourceError(f"scrape of {safe} failed: {type(exc).__name__}") from None
        if resp.status_code != 200:
            raise SourceError(f"scrape of {safe} returned HTTP {resp.status_code}")
        return resp.text

    def _check_families(self, parsed: ParsedMetrics) -> None:
        # Redpanda omits the committed_offset family entirely both when the metric is
        # disabled and when no group has committed yet (e.g. a new cluster), so its
        # absence alone is ambiguous: warn first, and only call it an error once it
        # has stayed missing for a while.
        if not parsed.has_committed_family:
            self._missing_committed += 1
            if self._missing_committed == 1:
                logger.warning(
                    "%s is not exported yet: either no consumer group has committed "
                    "offsets yet, or per-partition consumer group metrics are disabled. "
                    "If groups exist, enable them with: %s",
                    COMMITTED_OFFSET,
                    ENABLE_METRICS_HINT,
                )
            elif self._missing_committed == MISSING_COMMITTED_ERROR_AFTER:
                logger.error(
                    "%s has been missing for %d refreshes, so no lag can be computed. "
                    "Enable per-partition consumer group metrics with: %s  (not "
                    "available on Redpanda Serverless; use source: kafka there)",
                    COMMITTED_OFFSET,
                    self._missing_committed,
                    ENABLE_METRICS_HINT,
                )
        else:
            if self._missing_committed:
                logger.info("%s is now exported", COMMITTED_OFFSET)
            self._missing_committed = 0

        if not parsed.has_consumers_family:
            if not self._warned_consumers:
                logger.warning(
                    "%s is not exported; active consumer counts are unknown, so "
                    "skip_inactive_groups has no effect. Enable it with: %s",
                    CONSUMERS,
                    ENABLE_METRICS_HINT,
                )
                self._warned_consumers = True
        else:
            self._warned_consumers = False

    def latest_offsets(self) -> dict[TopicPartition, int]:
        return dict(self._snapshot.latest_offsets)

    def committed_offsets(self) -> dict[GroupTopicPartition, int]:
        return dict(self._snapshot.committed_offsets)

    def active_consumers(self) -> dict[str, int]:
        return dict(self._snapshot.active_consumers)

    def close(self) -> None:
        self._client.close()
