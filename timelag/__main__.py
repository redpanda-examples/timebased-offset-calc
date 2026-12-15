"""CLI entry point: ``python -m timelag --config config.yaml``."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import sys
import threading
from collections.abc import Sequence
from datetime import UTC, datetime
from types import FrameType
from typing import Any

from prometheus_client import disable_created_metrics

from timelag.collector import Collector, NameFilters
from timelag.config import Config, ConfigError, LoadedConfig, load_config
from timelag.exact import ExactLag, KafkaRecordFetcher, build_consumer_config, exporter_group_id
from timelag.metrics import ExporterMetrics, MetricsServer
from timelag.sources.base import OffsetSource, SourceError
from timelag.sources.kafka_api import KafkaApiSource, build_client_config
from timelag.sources.public_metrics import PublicMetricsSource, redact_url

logger = logging.getLogger("timelag")


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        entry = {
            "ts": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "msg": record.getMessage(),
        }
        if record.exc_info:
            entry["exc"] = self.formatException(record.exc_info)
        return json.dumps(entry)


def setup_logging(level: str, fmt: str) -> None:
    handler = logging.StreamHandler(sys.stderr)
    if fmt == "json":
        handler.setFormatter(JsonFormatter())
    else:
        handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s: %(message)s"))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level)


def kafka_client_config(loaded: LoadedConfig) -> dict[str, Any]:
    """librdkafka config shared by the kafka source and exact mode. Contains secrets."""
    ks, secrets = loaded.config.kafka_source, loaded.secrets
    return build_client_config(
        ks.bootstrap_servers,
        security_protocol=ks.security_protocol,
        sasl_mechanism=ks.sasl_mechanism,
        username=secrets.kafka_username.get_secret_value() if secrets.kafka_username else None,
        password=secrets.kafka_password.get_secret_value() if secrets.kafka_password else None,
        ca_file=ks.tls.ca_file,
        insecure_skip_verify=ks.tls.insecure_skip_verify,
        timeout_seconds=ks.timeout_seconds,
    )


def build_exact(loaded: LoadedConfig, metrics: ExporterMetrics) -> ExactLag:
    cfg = loaded.config
    group_id = exporter_group_id()
    fetcher = KafkaRecordFetcher(build_consumer_config(kafka_client_config(loaded), group_id))
    logger.info(
        "exact mode on: up to %d record fetches per cycle (timeout %ss), group.id %s "
        "(assign only, never commits)",
        cfg.exact_max_fetches_per_cycle,
        cfg.exact_timeout_seconds,
        group_id,
    )
    return ExactLag(
        fetcher,
        metrics.lag_seconds_exact,
        max_fetches_per_cycle=cfg.exact_max_fetches_per_cycle,
        timeout_seconds=cfg.exact_timeout_seconds,
    )


def build_source(loaded: LoadedConfig) -> OffsetSource:
    cfg, secrets = loaded.config, loaded.secrets
    if cfg.source == "metrics":
        ms = cfg.metrics_source
        bearer = basic = None
        if ms.auth.type == "bearer" and secrets.metrics_bearer_token is not None:
            bearer = secrets.metrics_bearer_token.get_secret_value()
        if (
            ms.auth.type == "basic"
            and secrets.metrics_username is not None
            and secrets.metrics_password is not None
        ):
            basic = (
                secrets.metrics_username.get_secret_value(),
                secrets.metrics_password.get_secret_value(),
            )
        return PublicMetricsSource(
            ms.urls,
            timeout_seconds=ms.timeout_seconds,
            bearer_token=bearer,
            basic_auth=basic,
            ca_file=ms.tls.ca_file,
            insecure_skip_verify=ms.tls.insecure_skip_verify,
        )
    filters = NameFilters.from_settings(cfg.collector_settings())
    return KafkaApiSource(
        kafka_client_config(loaded),
        timeout_seconds=cfg.kafka_source.timeout_seconds,
        group_filter=filters.group_ok,
        topic_filter=filters.topic_ok,
    )


def _log_startup(cfg: Config) -> None:
    if cfg.source == "metrics":
        target = ", ".join(redact_url(u) for u in cfg.metrics_source.urls)
    else:
        target = cfg.kafka_source.bootstrap_servers
    logger.info(
        "starting: source=%s (%s), interval=%ss, window=%ss, listening on :%d",
        cfg.source,
        target,
        cfg.sample_interval_seconds,
        cfg.history_window_seconds,
        cfg.listen_port,
    )
    if cfg.source == "metrics" and cfg.metrics_source.tls.insecure_skip_verify:
        logger.warning("TLS certificate verification is disabled for the metrics source")
    if cfg.source == "kafka" and cfg.kafka_source.tls.insecure_skip_verify:
        logger.warning("TLS certificate verification is disabled for the kafka source")


def parse_args(argv: Sequence[str] | None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="timelag",
        description="Time-based consumer group lag exporter for Redpanda.",
    )
    parser.add_argument(
        "--config",
        help="path to the YAML config file (optional; defaults and TIMELAG_* env vars apply)",
    )
    parser.add_argument(
        "--check-config",
        action="store_true",
        help="validate the configuration and exit",
    )
    return parser.parse_args(argv)


def main(argv: Sequence[str] | None = None) -> int:
    args = parse_args(argv)
    # Minimal logging until the config tells us the real level/format, so
    # warnings raised while loading the config (e.g. unknown env vars) are shown.
    setup_logging("WARNING", "text")
    try:
        loaded = load_config(args.config, os.environ)
    except ConfigError as exc:
        print(f"timelag: {exc}", file=sys.stderr)
        return 2

    cfg = loaded.config
    if args.check_config:
        print("configuration OK")
        return 0

    setup_logging(cfg.log_level, cfg.log_format)
    _log_startup(cfg)
    # Drop the *_created series prometheus_client adds to counters/histograms;
    # they'd be ingested as extra metrics by the Datadog `timelag_.*` pattern.
    disable_created_metrics()  # type: ignore[no-untyped-call]  # untyped upstream

    try:
        source = build_source(loaded)
    except (ConfigError, SourceError, ValueError) as exc:
        logger.error("cannot create source: %s", exc)
        return 2

    metrics = ExporterMetrics()
    exact: ExactLag | None = None
    if cfg.exact_mode:
        try:
            exact = build_exact(loaded, metrics)
        except Exception as exc:
            logger.error("cannot start exact mode: %s", exc)
            source.close()
            return 2

    collector = Collector(source, cfg.collector_settings(), metrics, exact=exact)
    try:
        server = MetricsServer(metrics.registry, collector.healthy, port=cfg.listen_port)
    except OSError as exc:
        logger.error("cannot listen on port %d: %s", cfg.listen_port, exc.strerror)
        source.close()
        if exact is not None:
            exact.close()
        return 1

    stop = threading.Event()

    def on_signal(signum: int, _frame: FrameType | None) -> None:
        logger.info("received %s, shutting down", signal.Signals(signum).name)
        stop.set()

    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGINT, on_signal)

    server.start()
    try:
        collector.run(stop)
    finally:
        server.stop()
        source.close()
        if exact is not None:
            exact.close()
    logger.info("stopped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
