# Redpanda time-based consumer lag exporter

Exposes **consumer group lag in seconds** for Redpanda as Prometheus/OpenMetrics
metrics, for Prometheus or the Datadog Agent to scrape.

Redpanda's built-in `redpanda_kafka_consumer_group_lag_max` / `_lag_sum` count
**messages**. The same message count can mean seconds or hours depending on
traffic, so it doesn't make a good data-freshness SLI. This exporter answers
"how old is the oldest message this group hasn't processed yet?"

## How it works

Every `sample_interval_seconds` the exporter records each partition's latest
offset (high watermark) with a timestamp, keeping a rolling history. For each
consumer group it takes the committed offset `C`: the next offset the group will
read, so the message at `C` is the oldest unconsumed one. That message was
written when the partition's latest offset first moved above `C`. The exporter
finds that moment by interpolating between the two history samples around `C`.

```
lag_seconds = now − (time the latest offset passed C)
```

Example: samples `12:00:00 → 10,000` and `12:00:30 → 10,600`, committed `C = 10,300`,
now 12:01:30. The latest offset passed 10,300 at about 12:00:15, so `lag_seconds = 75`.

Things to know:

- **No history survives a restart.** After a restart, lag older than the time
  since start is reported as a lower bound (`lag_truncated = 1`) until the history
  window fills again. The same applies to any lag older than
  `history_window_seconds`, so set the window above the worst lag you expect.
- **Resolution is about one sample interval.** For a per-record exact value, enable
  [exact mode](#exact-mode).
- The exporter only reads. It never commits offsets, never joins your consumer
  groups and never writes to Redpanda.

## Quick start (Docker Compose)

`examples/docker-compose.yml` runs a single-node Redpanda (with per-partition
group metrics enabled) and the exporter. The `demo` profile adds:

- a steady producer (20 msg/s) and a consumer that repeatedly consumes for 40 s and
  then pauses for 90 s while staying in its group;
- **Prometheus**, scraping the exporter and Redpanda, with the alert rules from
  [Suggested monitors](#suggested-monitors) (SLO set to 60 s for the demo);
- **Grafana**, with Prometheus connected and the time-lag dashboard loaded.

```bash
docker compose -f examples/docker-compose.yml --profile demo up -d --build
```

| What | URL |
|---|---|
| Grafana dashboard (no login needed; `admin`/`admin` to edit) | <http://localhost:3000> |
| Prometheus alerts | <http://localhost:9090/alerts> |
| Exporter metrics | <http://localhost:9308/metrics> |

Stop and remove everything with
`docker compose -f examples/docker-compose.yml --profile demo down -v`. Use
`--profile monitoring` instead of `demo` for Prometheus and Grafana without the
demo workload, and `GRAFANA_PORT`, `PROMETHEUS_PORT` or `EXPORTER_PORT` if a port is taken.

![Grafana dashboard during the demo, last 15 minutes: four consumer pauses, each driving time lag past the dashed 60 s SLO line and firing the SLO alert, then dropping to 0 when the consumer catches up](docs/grafana-dashboard.png)

*The demo dashboard over 15 minutes: each 90 s consumer pause pushes time lag past the 60 s SLO (red "Worst time lag", bars under "Firing alerts"); interpolated and exact lag overlap; Redpanda's built-in message lag (dashed) moves in 60 s steps behind the exporter's.*

The dashboard shows, from the top:

- **At a glance:** worst time lag, messages behind, stuck partitions, exporter status.
- **Time lag** by group (with the SLO line) and by partition.
- **Interpolated vs exact** time lag, which should overlap.
- **Messages behind, exporter vs Redpanda's built-in `lag_max`.** Redpanda recalculates its
  built-in lag only every `consumer_group_lag_collection_interval_sec` (60 s by default), so it
  moves in steps; either way a message count says nothing about how old the data is.
- **Firing alerts**, the lower-bound and stuck-consumer flags, time since the last commit,
  and exporter health.

In the demo, `ConsumerGroupLagSLO` goes `pending` when lag passes 60 s, `firing` 15 s later,
and clears within one scrape after the consumer catches up.

The dashboard JSON is generated: edit `examples/grafana/make_dashboard.py`, then run
`python examples/grafana/make_dashboard.py examples/grafana/dashboards/redpanda-timelag.json`.

To watch the raw numbers instead:

```bash
watch -n5 "curl -s localhost:9308/metrics | grep 'lag_seconds.*orders-service'"
```

While the consumer is paused, `redpanda_consumer_group_lag_seconds_max` rises by
about one second per second. When it resumes, the value drops back to about 0:

```
time      lag_seconds_max  exact_max  offset_lag   consumer
19:34:01        0.8           0.2          4       consuming
19:34:21       10.5          10.2        204       paused at 19:34:09
19:34:41       30.5          30.2        603
19:35:11       60.5          60.2       1203
19:35:41       90.5          90.2       1804       resumed at 19:35:39
19:35:51        0.2           0.2          3       caught up
19:36:11        0.2           0.1          2
```

(Sampled every 10 s from `/metrics`, `orders-service` group, 20 msg/s across 3 partitions.
`offset_lag` is summed over partitions; `exact_max` is exact mode's value, which the demo enables.)

Only the exporter's port is published (`EXPORTER_PORT`, default 9308), so the demo
can run next to an existing local Redpanda. Use
`docker compose -f examples/docker-compose.yml exec redpanda rpk ...` for `rpk`.

The demo starts Redpanda with `--linux-aio-nowait=0`. On ext4 with Linux 7.3.x, Redpanda's
direct-I/O reads with `RWF_NOWAIT` fail with "Operation not supported" and Redpanda hangs
(produce and consumer groups never work); the flag avoids that at a small latency cost and
can be removed on unaffected kernels. `examples/run-redpanda.sh` starts a single test broker
the same way (set `REDPANDA_FLAGS=` to run without it).

## Running it

### Container

The image runs as non-root (uid 10001) and serves `/metrics` and `/healthz` on port 9308.

```bash
docker build -t timelag-exporter .
docker run -p 9308:9308 \
  -e TIMELAG_METRICS_SOURCE__URLS='["http://redpanda-0:9644/public_metrics","http://redpanda-1:9644/public_metrics"]' \
  timelag-exporter

# or with a config file:
docker run -p 9308:9308 -v $PWD/config.yaml:/etc/timelag/config.yaml:ro \
  timelag-exporter --config /etc/timelag/config.yaml
```

### From source

```bash
pip install '.[kafka]'            # the kafka extra is needed for source: kafka and exact mode
timelag --config config.example.yaml --check-config   # validate only
timelag --config config.example.yaml
```

Exit codes: 0 after SIGTERM/SIGINT, 2 for a configuration error, 1 if the port is in use.

`/healthz` returns 200 if a collection cycle succeeded within the last
3 × `sample_interval_seconds`, and 503 otherwise, including before the first cycle.
Use it for readiness and liveness probes. A failed broker scrape keeps the
existing history and last values and increments `timelag_scrape_errors_total`.

## Data sources

| `source` | Reads | Requirements |
|---|---|---|
| `metrics` (default) | Each broker's `/public_metrics` | `enable_consumer_group_metrics` must include `group` and `partition` |
| `kafka` | The Kafka API (AdminClient) | The `kafka` extra; a user that can describe groups and topics |

For the `metrics` source, enable per-partition group metrics once per cluster:

```bash
rpk cluster config set enable_consumer_group_metrics '["group", "partition", "consumer_lag"]'
```

List **every broker** in `metrics_source.urls`: each broker reports only the
partitions it leads and the groups it coordinates, and the exporter merges them.
If any URL fails, that cycle is skipped as a whole rather than using a partial view.

`committed_offset` isn't available on Redpanda Serverless; use `source: kafka` there.

## Configuration

See [`config.example.yaml`](config.example.yaml) for every key and its default.
Any key can be overridden by an environment variable:

| Variable | Sets |
|---|---|
| `TIMELAG_SAMPLE_INTERVAL_SECONDS=30` | top-level key |
| `TIMELAG_METRICS_SOURCE__TIMEOUT_SECONDS=5` | nested key (`__` between levels) |
| `TIMELAG_METRICS_SOURCE__AUTH__TYPE=bearer` | deeper nesting |
| `TIMELAG_METRICS_SOURCE__URLS='["http://a:9644/public_metrics"]'` | lists, as JSON/YAML |

Unknown `TIMELAG_*` variables are ignored with a warning, so variables Kubernetes
injects for a Service named `timelag…` don't break startup.

**Secrets come only from the environment.** Password- or token-like keys in the
config file are rejected:

| Variable | Used when |
|---|---|
| `TIMELAG_METRICS_BEARER_TOKEN` | `metrics_source.auth.type: bearer` (e.g. Redpanda Cloud) |
| `TIMELAG_METRICS_USERNAME`, `TIMELAG_METRICS_PASSWORD` | `metrics_source.auth.type: basic` |
| `TIMELAG_KAFKA_USERNAME`, `TIMELAG_KAFKA_PASSWORD` | `kafka_source.sasl_mechanism` set (SCRAM-SHA-256/512 over SASL_SSL) |

Other things to know:

- `group_include_regex`, `group_exclude_regex` and `topic_include_regex` must match
  the **whole** name, as in Prometheus. `orders` matches only `orders`; use `orders.*`
  for a prefix. The exporter's own `timelag-exporter-*` groups are excluded by default.
- `skip_inactive_groups: true` (the default) hides lag for groups with no members,
  since a stopped consumer's growing lag is usually expected. The stuck-consumer
  signal is still reported for them.
- Memory is about partitions × (window ÷ interval) samples, roughly 120 bytes each.
  The estimate is logged after the first cycle: about 26 MiB for 160 partitions
  at the 15 s / 6 h defaults.

## Metrics

| Metric | Labels | Meaning |
|---|---|---|
| `redpanda_consumer_group_lag_seconds` | group, topic, partition | Interpolated time lag |
| `redpanda_consumer_group_lag_seconds_max` | group | Max over the group's partitions. **Use this for SLO alerts.** |
| `redpanda_consumer_group_offset_lag` | group, topic, partition | Message lag |
| `redpanda_consumer_group_lag_truncated` | group, topic, partition | 1 if the lag is older than the history (value is a lower bound) |
| `redpanda_consumer_group_committed_ahead_of_log` | group, topic, partition | 1 if the committed offset is past the latest offset for 2 consecutive cycles: a stuck consumer, e.g. after a topic was recreated |
| `redpanda_consumer_group_seconds_since_commit_change` | group, topic, partition | Time since the committed offset last moved (counted from when the exporter first saw it) |
| `redpanda_consumer_group_lag_seconds_exact` | group, topic, partition | Exact mode only |
| `timelag_scrape_duration_seconds` | source | Exporter health (`source="exact"` for exact mode) |
| `timelag_scrape_errors_total` | source | Exporter health |
| `timelag_history_resets_total` | topic, partition | A partition's offset went backwards (topic recreated or truncated); its history was cleared |

Series for groups and partitions that disappear are removed, not left stale.

## Datadog

Use the Agent's OpenMetrics check with
[`datadog/conf.yaml.example`](datadog/conf.yaml.example). Copy it to
`conf.d/openmetrics.d/conf.yaml` and set `openmetrics_endpoint`:

```yaml
init_config:
instances:
  - openmetrics_endpoint: http://timelag-exporter:9308/metrics
    namespace: redpanda_timelag
    metrics:
      - redpanda_consumer_group_.*
      - timelag_.*
    min_collection_interval: 15
```

Because of `namespace`, metric names in Datadog carry the `redpanda_timelag.`
prefix. Use those names in monitors and dashboards.

### Suggested monitors

**1. Freshness SLO: lag above the threshold for 3 consecutive intervals.**
Use `min` over a window of about 3 collection intervals: the alert fires only if
every sample in the window is above the threshold, so a single spike doesn't page.
For example, at a 15 s interval with a 5-minute (300 s) SLO:

```
min(last_1m):max:redpanda_timelag.redpanda_consumer_group_lag_seconds_max{*} by {group} > 300
```

Set the window to match your interval: at least 3 intervals, so 1 minute covers 15 s
collection.

**2. Stuck consumer: committed offset past the end of the log.**

```
max(last_5m):max:redpanda_timelag.redpanda_consumer_group_committed_ahead_of_log{*} by {group,topic} >= 1
```

This usually means a topic was deleted and recreated while the group kept its old
offsets. The consumer won't read anything until its offsets are reset. The exporter
already requires 2 consecutive cycles before reporting it, so a single noisy sample
doesn't page.

Consider a third monitor on exporter health, for example
`redpanda_timelag.timelag_scrape_errors.count` rising, or `/healthz` failing.

### Prometheus equivalent

```yaml
- alert: ConsumerGroupLagSLO
  expr: redpanda_consumer_group_lag_seconds_max > 300
  for: 45s            # 3 × 15 s
- alert: ConsumerGroupCommittedAheadOfLog
  expr: max by (group, topic) (redpanda_consumer_group_committed_ahead_of_log) == 1
```

## Exact mode

`exact_mode: true` also reads the actual record at each lagging group's committed
offset and reports `now − record timestamp` as
`redpanda_consumer_group_lag_seconds_exact`, next to the interpolated value.

- It uses a dedicated consumer with a unique `group.id` (`timelag-exporter-<uuid>`),
  reads by `assign()`, has auto-commit off and never commits, so it never joins or
  changes your groups. It connects with the `kafka_source` settings, even when
  `source: metrics`.
- Work is bounded. A timestamp is fetched only when a group's committed offset moves,
  at most `exact_max_fetches_per_cycle` per cycle (largest lag first), within
  `exact_timeout_seconds`. Failures are skipped and retried later. They never fail the
  cycle and are counted under `timelag_scrape_errors_total{source="exact"}`.
- **Record timestamps are usually `CreateTime`, set by the producer, so producer clock
  skew shows up directly in the exact value.** Negative values (a producer clock running
  ahead) are clamped to 0. Topics with `message.timestamp.type=LogAppendTime` use the
  broker clock instead.

## Development

```bash
uv venv .venv && uv pip install -e '.[dev,kafka]'
.venv/bin/pytest                          # unit tests
.venv/bin/ruff check . && .venv/bin/ruff format --check . && .venv/bin/mypy
# Opt-in integration tests against a real broker (create and delete their own topics):
REDPANDA_TEST_BOOTSTRAP=127.0.0.1:9092 REDPANDA_TEST_METRICS_URL=http://127.0.0.1:9644/public_metrics \
  .venv/bin/pytest tests/test_kafka_integration.py
```

## License

This project is subject to the terms in [`LICENSE`](LICENSE).
