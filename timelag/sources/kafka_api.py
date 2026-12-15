"""Offset source that queries the Kafka API with confluent-kafka's AdminClient.

Read-only: lists groups, fetches committed offsets and high watermarks. It never
commits and never joins a group. Requires the ``kafka`` extra.
"""

from __future__ import annotations

import concurrent.futures
import logging
from collections.abc import Callable
from typing import Any

from timelag.sources.base import GroupTopicPartition, SourceError, TopicPartition

logger = logging.getLogger(__name__)
librdkafka_logger = logging.getLogger("timelag.librdkafka")

INSTALL_HINT = "source: kafka requires the kafka extra: pip install 'timelag[kafka]'"
MIN_VERSION_HINT = "confluent-kafka >= 2.4 is required"

_REQUIRED_ADMIN_METHODS = (
    "list_consumer_groups",
    "list_consumer_group_offsets",
    "describe_consumer_groups",
    "list_topics",
    "list_offsets",
)

NameFilter = Callable[[str], bool]


def _accept_all(_name: str) -> bool:
    return True


def build_client_config(
    bootstrap_servers: str,
    *,
    security_protocol: str = "PLAINTEXT",
    sasl_mechanism: str | None = None,
    username: str | None = None,
    password: str | None = None,
    ca_file: str | None = None,
    insecure_skip_verify: bool = False,
    timeout_seconds: float = 10.0,
) -> dict[str, Any]:
    """librdkafka config for the admin client. Contains secrets: never log it."""
    conf: dict[str, Any] = {
        "bootstrap.servers": bootstrap_servers,
        "security.protocol": security_protocol,
        "client.id": "timelag-exporter",
        "socket.timeout.ms": int(timeout_seconds * 1000),
        # Send librdkafka's own log lines through Python logging, not raw stderr.
        "logger": librdkafka_logger,
    }
    if sasl_mechanism is not None:
        if username is None or password is None:
            raise ValueError("SASL requires a username and password")
        conf["sasl.mechanism"] = sasl_mechanism
        conf["sasl.username"] = username
        conf["sasl.password"] = password
    if security_protocol in ("SSL", "SASL_SSL"):
        if ca_file is not None:
            conf["ssl.ca.location"] = ca_file
        if insecure_skip_verify:
            conf["enable.ssl.certificate.verification"] = False
            conf["ssl.endpoint.identification.algorithm"] = "none"
    return conf


def _make_admin(conf: dict[str, Any]) -> Any:
    try:
        from confluent_kafka.admin import AdminClient
    except ImportError:
        raise SourceError(INSTALL_HINT) from None
    missing = [m for m in _REQUIRED_ADMIN_METHODS if not hasattr(AdminClient, m)]
    if missing:
        raise SourceError(f"{MIN_VERSION_HINT}; missing: {', '.join(missing)}")
    return AdminClient(conf)


def _error_code(exc: BaseException) -> int | None:
    """The KafkaError code inside a KafkaException, if any."""
    args = getattr(exc, "args", ())
    if args and hasattr(args[0], "code"):
        code = args[0].code()
        return int(code) if code is not None else None
    return None


def _describe(err: object) -> str:
    """Readable text for a KafkaException, or a bare KafkaError (as list results carry)."""
    args = getattr(err, "args", ())
    if args and hasattr(args[0], "name") and hasattr(args[0], "str"):
        err = args[0]
    name, text = getattr(err, "name", None), getattr(err, "str", None)
    if callable(name) and callable(text):
        return f"{name()}: {text()}"
    return type(err).__name__


class KafkaApiSource:
    """Offsets from the Kafka API. One consistent snapshot per :meth:`refresh`.

    Committed offsets are fetched *before* latest offsets. High watermarks only
    grow, so every committed offset is then <= the latest offset fetched after
    it, and a fast, caught-up consumer can't appear "ahead of the log" just
    because the two were read at slightly different times.
    """

    name = "kafka"

    def __init__(
        self,
        client_config: dict[str, Any],
        *,
        timeout_seconds: float = 10.0,
        group_filter: NameFilter = _accept_all,
        topic_filter: NameFilter = _accept_all,
        admin: Any | None = None,
    ) -> None:
        self._admin = admin if admin is not None else _make_admin(client_config)
        self._timeout = timeout_seconds
        self._group_ok = group_filter
        self._topic_ok = topic_filter
        self._latest: dict[TopicPartition, int] = {}
        self._committed: dict[GroupTopicPartition, int] = {}
        self._consumers: dict[str, int] = {}
        # Imported lazily so the module loads without the kafka extra.
        try:
            from confluent_kafka import ConsumerGroupTopicPartitions, KafkaError, TopicPartition

            # Documented import path; the package doesn't mark it re-exported.
            from confluent_kafka.admin import OffsetSpec  # type: ignore[attr-defined]
        except ImportError:
            raise SourceError(INSTALL_HINT) from None
        self._CGTP = ConsumerGroupTopicPartitions
        self._TP = TopicPartition
        self._OffsetSpec = OffsetSpec
        self._GROUP_ID_NOT_FOUND = int(KafkaError.GROUP_ID_NOT_FOUND)
        self._UNKNOWN_TOPIC = int(KafkaError.UNKNOWN_TOPIC_OR_PART)

    # --- public API ---------------------------------------------------------------

    def refresh(self) -> None:
        try:
            groups = self._list_groups()
            offset_futures = self._request_committed(groups)
            describe_futures = self._request_descriptions(groups)
            committed = self._collect_committed(offset_futures)
            consumers = self._collect_consumers(describe_futures)
            latest = self._fetch_latest()  # after committed: see class docstring
        except SourceError:
            raise
        except concurrent.futures.TimeoutError:
            raise SourceError(f"kafka request timed out after {self._timeout}s") from None
        except Exception as exc:
            raise SourceError(f"kafka request failed: {_describe(exc)}") from None
        finally:
            # librdkafka queues its log lines until the client is polled; without
            # this they'd never reach Python logging.
            self._admin.poll(0)
        self._committed, self._consumers, self._latest = committed, consumers, latest

    def latest_offsets(self) -> dict[TopicPartition, int]:
        return dict(self._latest)

    def committed_offsets(self) -> dict[GroupTopicPartition, int]:
        return dict(self._committed)

    def active_consumers(self) -> dict[str, int]:
        return dict(self._consumers)

    def close(self) -> None:
        pass  # AdminClient has no close(); it is released when garbage-collected.

    # --- steps --------------------------------------------------------------------

    @property
    def _wait(self) -> float:
        # Client-side cap on a future, a bit above the broker-side request timeout
        # (10 s -> 15 s), so the broker's own timeout error normally arrives first.
        return self._timeout + min(5.0, self._timeout)

    def _list_groups(self) -> list[str]:
        result = self._admin.list_consumer_groups(request_timeout=self._timeout).result(
            timeout=self._wait
        )
        if result.errors:
            # Some broker couldn't list its groups: the view would be partial.
            raise SourceError(
                f"listing consumer groups failed on {len(result.errors)} broker(s): "
                f"{_describe(result.errors[0])}"
            )
        return sorted(g.group_id for g in result.valid if self._group_ok(g.group_id))

    def _request_committed(self, groups: list[str]) -> dict[str, Any]:
        # The API accepts one group per request; fire them all, then wait.
        futures: dict[str, Any] = {}
        for group in groups:
            futures.update(
                self._admin.list_consumer_group_offsets(
                    [self._CGTP(group)], request_timeout=self._timeout
                )
            )
        return futures

    def _request_descriptions(self, groups: list[str]) -> dict[str, Any]:
        if not groups:
            return {}
        futures: dict[str, Any] = self._admin.describe_consumer_groups(
            groups, request_timeout=self._timeout
        )
        return futures

    def _collect_committed(self, futures: dict[str, Any]) -> dict[GroupTopicPartition, int]:
        committed: dict[GroupTopicPartition, int] = {}
        for group, future in futures.items():
            try:
                result = future.result(timeout=self._wait)
            except concurrent.futures.TimeoutError:
                raise
            except Exception as exc:
                if _error_code(exc) == self._GROUP_ID_NOT_FOUND:
                    logger.debug("group %s disappeared during refresh", group)
                    continue
                raise
            for tp in result.topic_partitions or []:
                if tp.error is not None or tp.offset < 0 or not self._topic_ok(tp.topic):
                    continue  # never committed (OFFSET_INVALID) or per-partition error
                committed[(group, tp.topic, tp.partition)] = tp.offset
        return committed

    def _collect_consumers(self, futures: dict[str, Any]) -> dict[str, int]:
        # Optional data: a failed describe leaves the group's count unknown.
        consumers: dict[str, int] = {}
        for group, future in futures.items():
            try:
                consumers[group] = len(future.result(timeout=self._wait).members)
            except Exception as exc:
                logger.debug("describe of group %s failed: %s", group, _describe(exc))
        return consumers

    def _fetch_latest(self) -> dict[TopicPartition, int]:
        metadata = self._admin.list_topics(timeout=self._wait)
        request = {
            self._TP(topic, partition): self._OffsetSpec.latest()  # type: ignore[no-untyped-call]
            for topic, tmeta in metadata.topics.items()
            if tmeta.error is None and self._topic_ok(topic)
            for partition in tmeta.partitions
        }
        if not request:
            return {}
        futures = self._admin.list_offsets(request, request_timeout=self._timeout)
        latest: dict[TopicPartition, int] = {}
        for tp, future in futures.items():
            try:
                result = future.result(timeout=self._wait)
            except concurrent.futures.TimeoutError:
                raise
            except Exception as exc:
                if _error_code(exc) == self._UNKNOWN_TOPIC:
                    continue  # topic deleted between metadata and list_offsets
                raise
            latest[(tp.topic, tp.partition)] = int(result.offset)
        return latest
