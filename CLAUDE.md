# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

**Project: Redpanda Time-Based Consumer Lag Exporter (Python)**

## Commands

```bash
uv venv .venv && uv pip install -e '.[dev,kafka]'
.venv/bin/pytest                                  # all tests
.venv/bin/pytest tests/test_lag.py::test_worked_example_is_exactly_75_seconds   # one test
.venv/bin/ruff check . && .venv/bin/ruff format --check .
.venv/bin/mypy                                    # strict; targets come from pyproject.toml
# Opt-in integration test (creates and deletes its own topic and group):
REDPANDA_TEST_BOOTSTRAP=127.0.0.1:9092 REDPANDA_TEST_METRICS_URL=http://localhost:9644/public_metrics \
  .venv/bin/pytest tests/test_kafka_integration.py
```

mypy has `sqlite_cache = false` in `pyproject.toml` because some pyenv-built Pythons lack `_sqlite3`. Keep it.

Run the exporter (also installed as the `timelag` console script):

```bash
.venv/bin/python -m timelag --config config.example.yaml --check-config   # validate only
TIMELAG_METRICS_SOURCE__URLS='["http://localhost:9644/public_metrics"]' \
  TIMELAG_LISTEN_PORT=19308 .venv/bin/python -m timelag --config config.example.yaml
```

Exit codes: 0 for a clean stop (SIGTERM/SIGINT), 2 for a config error, 1 if the listen port is unavailable. `tests/test_main.py` runs the CLI as a subprocess against a tiny HTTP server that serves the fixture, so it doesn't need Redpanda.

## License policy

`LICENSE` is the organization's required license text. An org ruleset's "Require License" check compares it with the organization's canonical text on every pull request (whitespace-insensitive), so never edit or reformat it, and never rename it to `LICENSE.md`/`.txt`. To update it, replace it with the organization's current text verbatim. `pyproject.toml` ships it via `license-files`, which is why the Dockerfile's build stage copies `LICENSE`.

## Testing against a broker

Integration tests and manual runs expect a single-node Redpanda broker: Kafka API `127.0.0.1:9092`, Admin/metrics `http://127.0.0.1:9644/public_metrics`, with `enable_consumer_group_metrics` including `group` and `partition` (`examples/run-redpanda.sh` starts one). Such a broker may hold other people's topics, so always create throwaway topics and groups for tests and delete them afterwards.

## Verified offset semantics

Verified against a single-node v26.1.8 broker on 2026-12-15 by producing 5 records (offsets 0–4) and consuming all of them with a group:
- `redpanda_kafka_max_offset` = 5. This is the **high watermark** (next offset to be written), equal to the Kafka API `LOG-END-OFFSET` / `OffsetSpec.latest()`.
- `redpanda_kafka_consumer_group_committed_offset` = 5 (next offset to read).

So a caught-up group has `committed == latest_offset`. Both sources feed `compute_lag` the same values without any `+1` adjustment, and rules 3 and 4 in section 3 are correct as written. An empty group reports `redpanda_kafka_consumer_group_consumers` = 0, which is what `skip_inactive_groups` relies on. The broker's own HELP text confirms it: "Latest readable offset of the partition (i.e. high watermark)". A group that never committed on a partition simply has no `committed_offset` series for it; there is no `-1` value.

## Implementation notes (decisions not obvious from the spec)

- **Data flow per cycle (`collector.Collector.run_once`):** `source.refresh()` → one wall timestamp (after the scrape completes) → `HistoryStore.update()` → `compute_lag()` per committed `(group, topic, partition)` → gauges. If the refresh fails, the cycle returns early: history and gauges keep their last values, the error counter increments, and `/healthz` turns 503 once no cycle has succeeded for more than 3 intervals.
- **Stale series:** every per-cycle gauge is a `metrics.TrackedGauge` (`begin()` / `set()` / `end()`). Anything not set during a cycle is `.remove()`d at `end()`. Don't call `Gauge.labels().set()` directly for per-cycle metrics.
- **Lag is only computed for partitions the source reported this cycle.** A committed offset on a deleted topic is not extrapolated from leftover history.
- **`committed_ahead_of_log` needs two consecutive successful cycles** (`Collector._ahead_last_cycle`). With the metrics source, a committed offset and a high watermark scraped moments apart (different brokers or shards) can put a fast, healthy consumer "ahead" for one cycle. A stuck consumer stays ahead, so it's reported one cycle later. A failed cycle doesn't break the streak, but a cycle where the series isn't computed does. Recovery clears the flag immediately. Lag is 0 for ahead series either way.
- **Inactive groups** (`consumers == 0`) get only `committed_ahead_of_log`. A group with an unknown count is treated as active.
- **Regex filters use `re.fullmatch`** (Prometheus-style anchoring). The topic filter also keeps excluded topics out of the history.
- `seconds_since_commit_change` starts at 0 when the exporter first sees a series; it doesn't know about commits made before the exporter started.
- The `httpx`/`httpcore` loggers are forced to WARNING because httpx logs full request URLs, credentials included, at INFO. Keep it that way.
- **Config (`config.py`):**
  - `TIMELAG_<KEY>` overrides a top-level key and `__` separates nesting levels (`TIMELAG_METRICS_SOURCE__AUTH__TYPE`). Values starting with `[` or `{` are parsed as YAML (for lists); all other values are left for pydantic to coerce.
  - Unknown `TIMELAG_*` variables are ignored with a warning that names the variable but never its value, because Kubernetes injects `TIMELAG_EXPORTER_SERVICE_HOST` and similar for a Service with that name.
  - Secrets come only from `TIMELAG_METRICS_BEARER_TOKEN`, `TIMELAG_METRICS_USERNAME`/`_PASSWORD` and `TIMELAG_KAFKA_USERNAME`/`_PASSWORD`, are held as `SecretStr`, and any secret-like key in the YAML is rejected.
  - Every model uses `extra="forbid"`, so a typo in a key is an error.
  - `log_level` and `log_format` (text/json) were added beyond the section 7 keys.
- **Kafka source (`sources/kafka_api.py`, confluent-kafka >= 2.4, verified on 2.16.2):**
  - Committed offsets are fetched **before** latest offsets. High watermarks only grow, so committed <= latest always holds and a caught-up consumer can't look `ahead_of_log` because of read timing. Keep this order.
  - `list_consumer_group_offsets` still accepts **one group per request**: all requests are sent, then waited on together.
  - The group and topic filters are passed in (`collector.NameFilters`), so excluded groups and topics are never queried.
  - Only races are tolerated: a group deleted mid-refresh (`GROUP_ID_NOT_FOUND`) or a topic deleted mid-refresh (`UNKNOWN_TOPIC_OR_PART`) is skipped. Any other error fails the whole refresh, as in the metrics source. A failed describe only leaves that group's consumer count unknown.
  - Group-listing errors arrive as bare `KafkaError` objects, not `KafkaException`; `_describe()` handles both.
  - librdkafka logs go to the `timelag.librdkafka` logger through the `logger` client setting, but are only delivered when the client is polled, so `refresh()` always calls `admin.poll(0)`.
  - The kafka config gained `kafka_source.tls` and `kafka_source.timeout_seconds` beyond section 7.
  - Verified on a v26.1.8 broker: the kafka and metrics sources return identical latest offsets (160), committed offsets (50) and consumer counts (18).
- **Exact mode (`exact.py`):**
  - `ExactLag` holds the pure logic and is tested with a fake fetcher; `KafkaRecordFetcher` does the reads.
  - Record timestamps are cached by `(topic, partition, offset)`: while `C` doesn't move, the exact value is `now - cached ts` with no refetch. Groups at the same `C` share one fetch.
  - The `exact_max_fetches_per_cycle` budget goes to the highest interpolated lag first. A failed key backs off for `RETRY_AFTER_CYCLES` (10). Unfetched series get no exact value (never a stale one), and caught-up or ahead series get 0.
  - The fetcher uses the first record at or after `C` (handles compaction gaps and transaction markers), `assign()` in rounds with one offset per partition per round, and `pause()` once a partition's record arrives.
  - **librdkafka keeps partitions paused across `unassign()`/`assign()`**, so paused partitions are `resume()`d before unassigning, or the next round on that partition never gets a record.
  - **`fetch.queue.backoff.ms=10` is required:** with `queued.min.messages=1`, the default of 1000 ms adds about 1 s per extra offset on a partition (measured 1.0 s down to 0.01 s). This setting is why `confluent-kafka >= 2.4` is pinned.
  - Exact mode runs after the cycle's gauges are set. Its failures count as `timelag_scrape_errors_total{source="exact"}` and never fail the cycle or `/healthz`.
  - `exact_timeout_seconds` (default 5) was added beyond section 7, and must be less than `sample_interval_seconds`.
  - It uses the `kafka_source` connection settings even when `source: metrics`.
- **Redpanda on ext4 with Linux 7.3.x needs `--linux-aio-nowait=0`.** There, Seastar's O_DIRECT AIO reads with `RWF_NOWAIT` complete with `EOPNOTSUPP` instead of `EAGAIN`, so Redpanda reports healthy but produce and consumer groups hang, logging `system_error 95` from `state_machine_manager`. `examples/docker-compose.yml` and `examples/run-redpanda.sh` pass the flag (the script via `REDPANDA_FLAGS`). Drop it once a fixed kernel is available.
- **Acceptance criterion 2 was verified with the Compose demo** (2026-12-15): while the consumer paused, `lag_seconds_max` rose by 1 s per second to 90.5 s; it was back to 0.2 s one sample after the consumer resumed. Exact mode agreed to within about 0.3 s. The README shows the sampled output.
- **Grafana + Prometheus demo** (`--profile demo` or `--profile monitoring` in `examples/docker-compose.yml`): Prometheus v3.17.0 (`examples/prometheus/`, 5 s scrape, alert rules with a 60 s SLO so the demo's 90 s pause fires it) and Grafana 13.4.0 (`examples/grafana/`, provisioned datasource uid `prometheus`, dashboard uid `redpanda-timelag`). **The dashboard JSON is generated: edit `examples/grafana/make_dashboard.py` and regenerate, never hand-edit the JSON.** Verified 2026-12-15: every panel query returns data, and the SLO alert goes pending, then firing, then clears after catch-up. Redpanda's built-in `redpanda_kafka_consumer_group_lag_max` only refreshes every `consumer_group_lag_collection_interval_sec` (60 s), so it lags the exporter's message count; compare it with the exporter's max per partition, not the sum.
- **Use `127.0.0.1`, not `localhost`, for a local broker in tests.** `localhost` resolves to `::1` first; with a broker listening only on IPv4, librdkafka then sometimes waits about 1 s before connecting.
- `__main__` calls `prometheus_client.disable_created_metrics()` so that `*_created` series don't get ingested by the Datadog `timelag_.*` pattern.
- Testing: `tests/test_collector.py` drives the collector with a `FakeSource`, injected clocks, and a `FakeStopEvent` whose `wait()` advances the fake clock, so loop scheduling is tested without sleeping.

## 1. Purpose

Build a small Python service that calculates **time-based consumer group lag** (in seconds) for Redpanda and exposes it as Prometheus/OpenMetrics metrics, so it can be scraped by Prometheus or the Datadog Agent.

Redpanda's built-in lag gauges (`redpanda_kafka_consumer_group_lag_max`, `redpanda_kafka_consumer_group_lag_sum`) count **messages** and are labeled only by `redpanda_group`. Message-count lag does not map to a data-freshness SLI, because the same count can mean seconds or hours depending on traffic. This exporter fills that gap.

Reference docs:
- Consumer group metrics: https://docs.redpanda.com/streaming/current/reference/public-metrics-reference/#consumer-group-metrics
- Offset-based lag calculation: https://docs.redpanda.com/streaming/current/manage/monitoring/#offset-based-calculation

## 2. Core idea (read this before writing code)

For each partition, keep a rolling history of `(timestamp, latest_offset)` samples. For each consumer group on that partition, take the current committed offset `C`.

- `C` is the **next offset the group will read**, so the message at offset `C` is the oldest unconsumed message.
- That message was written at the moment the partition's latest offset first moved **above** `C`.
- Find that moment in the history by interpolating between the two samples that bracket `C`.
- `lag_seconds = now - that_moment`.

### Worked example (must be a unit test)

| Sample time | latest_offset |
|---|---|
| 12:00:00 | 10,000 |
| 12:00:30 | 10,600 |
| 12:01:00 | 11,200 |
| 12:01:30 (now) | 11,800 |

Committed offset `C = 10,300` → bracketed by 12:00:00 (10,000) and 12:00:30 (10,600).
Interpolated time = 12:00:00 + (10,300 − 10,000) / (10,600 − 10,000) × 30 s = **12:00:15**.
`lag_seconds = 12:01:30 − 12:00:15 = 75`. Offset lag = 1,500.

## 3. Algorithm specification

Implement as a **pure function** with no I/O, in `timelag/lag.py`:

```
compute_lag(history: Sequence[Sample], committed: int, now: float) -> LagResult
```

`Sample` = `(ts: float, latest_offset: int)`, sorted ascending by `ts`.
`LagResult` fields: `lag_seconds: float | None`, `offset_lag: int`, `truncated: bool`, `ahead_of_log: bool`.

Rules, applied in order:

1. **No history** → `LagResult(lag_seconds=None, offset_lag=0, truncated=False, ahead_of_log=False)` (emit nothing for this series).
2. **No committed offset** (`committed < 0`, i.e. group has never committed on this partition) → same as rule 1: `LagResult(lag_seconds=None, offset_lag=0, truncated=False, ahead_of_log=False)`; the collector emits nothing for this series. Rules 1 and 2 return the same value, so their order does not matter.
3. **Committed ahead of the log** (`committed > newest.latest_offset`) → `lag_seconds=0`, `ahead_of_log=True`. This is a stuck-consumer signal (e.g. topic was recreated); it must be surfaced separately, never hidden.
4. **Caught up** (`committed >= newest.latest_offset`) → `lag_seconds=0`.
5. **Older than the history window** (`committed < oldest.latest_offset`) → `lag_seconds = now - oldest.ts`, `truncated=True` (this is a lower bound).
6. **Otherwise** find the *latest* sample `a` with `a.latest_offset <= committed` (when a partition sits idle, several samples share an offset; picking the latest one avoids overstating lag) and the sample right after it, `b`, which is the first with `b.latest_offset > committed`. With `i = bisect_right(offsets, committed)`, `a = history[i-1]` and `b = history[i]`. Then:
   ```
   t_star = a.ts + (committed - a.latest_offset) / (b.latest_offset - a.latest_offset) * (b.ts - a.ts)
   lag_seconds = max(0, now - t_star)
   ```
   Use binary search (`bisect`) on offsets; latest_offset is non-decreasing within a valid history.

`offset_lag = max(0, newest.latest_offset - committed)` in all cases except rules 1–2 (where it is 0).

### History maintenance (`timelag/history.py`)

- One `collections.deque(maxlen=N)` per `(topic, partition)`, where `N = math.ceil(history_window_seconds / sample_interval_seconds)` (an int; `deque` requires one).
- Append only when the sample is new (offset changed **or** at least one interval passed) so idle partitions still carry a recent timestamp.
- **Offset went backwards** (topic deleted/recreated, truncation): clear that partition's history, log a warning, increment `timelag_history_resets_total`.
- Drop history for partitions not seen for `2 × history_window_seconds`.

## 4. Data sources (implement both behind one interface)

Define `class OffsetSource(Protocol)` in `timelag/sources/base.py`:

```
def latest_offsets(self) -> dict[tuple[str, int], int]
def committed_offsets(self) -> dict[tuple[str, str, int], int]   # (group, topic, partition) -> offset
def active_consumers(self) -> dict[str, int]                     # group -> consumer count (optional, may return {})
```

As implemented, the Protocol also has `name: str` (the `source` label for health metrics), `refresh()`, and `close()`. The collector calls `refresh()` once per cycle, then reads the three accessors, so all three come from one consistent snapshot. `refresh()` raises `SourceError` (with a message safe to log) on failure and keeps the previous snapshot. A group missing from `active_consumers()` means *unknown*, not 0. In the `metrics` source, if any broker URL fails, the whole refresh fails, so a partial view never reaches the history.

`tests/fixtures/public_metrics_sample.txt` is real v26.1.8 output, captured with throwaway topics/groups and trimmed to them plus a few unrelated families. The scenario it encodes is described in the docstring of `tests/test_public_metrics.py`. If you regenerate it, keep every other topic and group name on the broker out of it.

### 4a. `metrics` source (default) — `timelag/sources/public_metrics.py`

- Scrape each broker's `/public_metrics` endpoint (Self-Managed default: `http://<broker>:9644/public_metrics`). Redpanda Cloud exposes a metrics endpoint with authentication; support configurable URL, bearer token or basic auth, and TLS options.
- Parse with `prometheus_client.parser.text_string_to_metric_families`.
- Metrics used:
  - `redpanda_kafka_max_offset{redpanda_namespace="kafka", redpanda_topic, redpanda_partition}` → latest offset (high watermark; see "Verified offset semantics" at the top).
  - `redpanda_kafka_consumer_group_committed_offset{redpanda_group, redpanda_topic, redpanda_partition, shard}` → committed offset. Requires `enable_consumer_group_metrics` to include `partition`.
  - `redpanda_kafka_consumer_group_consumers{redpanda_group, shard}` → active consumers (requires `group` option).
- **Deduplicate**: the same series can appear from several brokers/shards. Take the **max** value per key (mirrors the `max by(...)` in the official PromQL).
- Filter `redpanda_namespace="kafka"` only (exclude internal namespaces).
- If `committed_offset` is missing entirely, log a clear error telling the user to run:
  `rpk cluster config set enable_consumer_group_metrics '["group", "partition", "consumer_lag"]'`
- Note: `committed_offset` is not available on Redpanda Serverless; there, use the `kafka` source.

### 4b. `kafka` source — `timelag/sources/kafka_api.py`

- Use `confluent-kafka` `AdminClient`:
  - list consumer groups → `list_consumer_group_offsets` for committed offsets.
  - `list_offsets` with `OffsetSpec.latest()` for latest offsets.
  - Verify these APIs exist in the pinned `confluent-kafka` version; fail with a clear message if not.
- Support SASL (SCRAM-SHA-256/512) and TLS via config. Never log credentials.

## 5. Optional exact mode — `timelag/exact.py`

Config flag `exact_mode: true`. For each `(group, topic, partition)` with `offset_lag > 0`, fetch **one** record at offset `C` and report `now - record.timestamp / 1000`.

Hard requirements:
- Use a dedicated consumer with a unique `group.id` like `timelag-exporter-<uuid>`, `enable.auto.commit=false`, and **never commit**. Use `assign()` not `subscribe()`; never join the customer's groups.
- Bound the work: max N fetches per cycle (config), short timeout, skip on error.
- Expose as a separate metric (`..._lag_seconds_exact`) so it can be compared with the interpolated value.
- Document that `CreateTime` timestamps are subject to producer clock skew.

## 6. Exposed metrics (`prometheus_client`)

| Metric | Type | Labels | Meaning |
|---|---|---|---|
| `redpanda_consumer_group_lag_seconds` | gauge | group, topic, partition | Interpolated time lag |
| `redpanda_consumer_group_lag_seconds_max` | gauge | group | Max over the group's partitions (use this for SLO alerts) |
| `redpanda_consumer_group_offset_lag` | gauge | group, topic, partition | Message lag |
| `redpanda_consumer_group_lag_truncated` | gauge (0/1) | group, topic, partition | Lag older than history window; value is a lower bound |
| `redpanda_consumer_group_committed_ahead_of_log` | gauge (0/1) | group, topic, partition | Committed offset > latest offset (stuck consumer), confirmed over 2 consecutive cycles |
| `redpanda_consumer_group_seconds_since_commit_change` | gauge | group, topic, partition | Freshness helper: time since committed offset last moved |
| `redpanda_consumer_group_lag_seconds_exact` | gauge | group, topic, partition | Exact mode only |
| `timelag_scrape_duration_seconds` | histogram | source | Exporter health |
| `timelag_scrape_errors_total` | counter | source | Exporter health |
| `timelag_history_resets_total` | counter | topic, partition | Offset went backwards |

Rules:
- Remove a series (`.remove(...)`) when the group/partition disappears, to avoid stale values.
- Skip groups whose active consumer count is 0 when `skip_inactive_groups: true` (default true), but still emit `committed_ahead_of_log`.
- Serve on `0.0.0.0:<port>/metrics` (default port 9308). Add `/healthz` returning 200 if the last cycle succeeded within `3 × sample_interval_seconds`.

## 7. Configuration

YAML file (`--config path`), every key overridable by env var `TIMELAG_<UPPER_SNAKE>`.

```yaml
source: metrics                 # metrics | kafka
sample_interval_seconds: 15     # match the Prometheus/Datadog scrape interval
history_window_seconds: 21600   # 6h; must exceed worst expected lag
listen_port: 9308
skip_inactive_groups: true
group_include_regex: ".*"
group_exclude_regex: "^(timelag-exporter-.*)$"
topic_include_regex: ".*"

metrics_source:
  urls: ["http://redpanda-0:9644/public_metrics"]
  auth: { type: none }          # none | bearer | basic ; secrets from env only
  tls: { ca_file: null, insecure_skip_verify: false }
  timeout_seconds: 10

kafka_source:
  bootstrap_servers: "redpanda-0:9092"
  security_protocol: PLAINTEXT  # PLAINTEXT | SSL | SASL_SSL
  sasl_mechanism: null          # SCRAM-SHA-256 | SCRAM-SHA-512
  # username/password from env: TIMELAG_KAFKA_USERNAME / TIMELAG_KAFKA_PASSWORD

exact_mode: false
exact_max_fetches_per_cycle: 200
```

Validate with `pydantic` and fail fast with readable errors.

## 8. Project layout

```
timelag/
  __init__.py
  __main__.py          # CLI entry: python -m timelag --config config.yaml
  config.py            # pydantic models + env overrides
  lag.py               # pure compute_lag()  (no I/O)
  history.py           # per-partition deques, reset logic
  collector.py         # main loop: sample -> update history -> compute -> set gauges
  metrics.py           # prometheus_client registry and gauge definitions
  exact.py             # optional exact mode
  sources/
    base.py
    public_metrics.py
    kafka_api.py
tests/
  test_lag.py          # all rules in section 3, incl. the worked example
  test_history.py      # reset on offset decrease, eviction, maxlen
  test_public_metrics.py  # parsing + dedupe using a fixture metrics text file
  fixtures/public_metrics_sample.txt
config.example.yaml
Dockerfile
datadog/conf.yaml.example
README.md
pyproject.toml
```

## 9. Tech constraints

- Python 3.11+. Dependencies: `prometheus_client`, `httpx`, `pydantic`, `pyyaml`; optional extra `[kafka]` → `confluent-kafka`.
- Single process, a single collection loop on a fixed schedule (drift-corrected, using `time.monotonic()` for scheduling and `time.time()` for sample timestamps).
- Sample timestamp = the time the scrape **completed** for that cycle (one timestamp per cycle, for all partitions).
- Memory: ~ partitions × (window / interval) samples; log the estimate at startup.
- Structured logging (`logging`, JSON optional). Never log secrets or full URLs with credentials.
- Graceful shutdown on SIGTERM.
- Type hints everywhere; `ruff` + `mypy --strict` clean.

## 10. Datadog integration (deliverable: `datadog/conf.yaml.example`)

Provide an OpenMetrics check example for the Datadog Agent:

```yaml
init_config:
instances:
  - openmetrics_endpoint: http://timelag-exporter:9308/metrics
    namespace: redpanda_timelag
    metrics:
      - redpanda_consumer_group_.*
      - timelag_.*
```

README must show a suggested monitor: alert when `redpanda_consumer_group_lag_seconds_max` > SLO threshold for 3 consecutive intervals, plus a separate monitor on `committed_ahead_of_log == 1`.

Because of `namespace: redpanda_timelag`, Datadog shows these metrics with the namespace as a prefix. Monitor queries in the README must use those names, e.g. `redpanda_timelag.redpanda_consumer_group_lag_seconds_max` and `redpanda_timelag.redpanda_consumer_group_committed_ahead_of_log`, not the raw Prometheus names.

## 11. Acceptance criteria

1. `pytest` passes; `test_lag.py` covers every rule in section 3 and the worked example returns exactly 75.0 s.
2. Running against a local Redpanda (`rpk container start` or docker compose in README) with a producer and a deliberately slow consumer shows `lag_seconds` rising while the consumer is paused and dropping to ~0 after it catches up.
3. Recreating a topic resets that partition's history and does not produce negative or huge lag values.
4. A group with committed offset > latest offset shows `committed_ahead_of_log=1`.
5. Exporter survives broker scrape failures (keeps last history, increments error counter, `/healthz` degrades after 3 missed cycles).
6. Docker image runs as non-root.

## 12. Non-goals

- No writing to Redpanda, no committing offsets, no joining customer consumer groups.
- No persistence of history across restarts (history rebuilds within one window; document this).
- No UI.

## 13. Working instructions for Claude Code

- Build in this order: `lag.py` + tests → `history.py` + tests → `public_metrics` source + fixture test → `collector.py` + `metrics.py` → CLI/config → `kafka` source → exact mode → Docker/Datadog/README.
- Keep `compute_lag` pure and fully tested before touching I/O.
- Ask before adding dependencies not listed in section 9.
- Do not invent Redpanda metric names; use only the ones listed in section 4a.
