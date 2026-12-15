"""Tests for timelag.config: YAML loading, env overrides, validation, secrets."""

from __future__ import annotations

import logging
from pathlib import Path

import pytest

from timelag.collector import CollectorSettings
from timelag.config import Config, ConfigError, load_config

ROOT = Path(__file__).resolve().parent.parent


def write(tmp_path: Path, text: str) -> Path:
    path = tmp_path / "config.yaml"
    path.write_text(text)
    return path


# --- defaults & example file --------------------------------------------------------


def test_defaults_without_file() -> None:
    cfg = load_config(None, {}).config
    assert cfg == Config()
    assert cfg.source == "metrics"
    assert cfg.listen_port == 9308
    assert cfg.metrics_source.urls == ["http://redpanda-0:9644/public_metrics"]


def test_example_file_matches_defaults() -> None:
    assert load_config(ROOT / "config.example.yaml", {}).config == Config()


def test_empty_file_is_defaults(tmp_path: Path) -> None:
    assert load_config(write(tmp_path, ""), {}).config == Config()


def test_yaml_values_applied(tmp_path: Path) -> None:
    path = write(
        tmp_path,
        "sample_interval_seconds: 30\n"
        "metrics_source:\n"
        "  urls: [http://a:9644/public_metrics, http://b:9644/public_metrics]\n"
        "  timeout_seconds: 3\n",
    )
    cfg = load_config(path, {}).config
    assert cfg.sample_interval_seconds == 30
    assert cfg.metrics_source.urls == [
        "http://a:9644/public_metrics",
        "http://b:9644/public_metrics",
    ]
    assert cfg.metrics_source.timeout_seconds == 3


def test_collector_settings_mapping() -> None:
    cfg = load_config(None, {"TIMELAG_SKIP_INACTIVE_GROUPS": "false"}).config
    assert cfg.collector_settings() == CollectorSettings(
        sample_interval_seconds=15,
        history_window_seconds=21_600,
        skip_inactive_groups=False,
    )


# --- env overrides ------------------------------------------------------------------


def test_env_overrides_top_level_with_coercion(tmp_path: Path) -> None:
    path = write(tmp_path, "sample_interval_seconds: 30\nskip_inactive_groups: true\n")
    cfg = load_config(
        path,
        {
            "TIMELAG_SAMPLE_INTERVAL_SECONDS": "60",
            "TIMELAG_SKIP_INACTIVE_GROUPS": "false",
            "TIMELAG_LISTEN_PORT": "9999",
            "TIMELAG_LOG_LEVEL": "debug",
        },
    ).config
    assert cfg.sample_interval_seconds == 60  # env wins over file
    assert cfg.skip_inactive_groups is False
    assert cfg.listen_port == 9999
    assert cfg.log_level == "DEBUG"


def test_env_overrides_nested_and_deeper() -> None:
    cfg = load_config(
        None,
        {
            "TIMELAG_METRICS_SOURCE__TIMEOUT_SECONDS": "5",
            "TIMELAG_METRICS_SOURCE__AUTH__TYPE": "bearer",
            "TIMELAG_METRICS_SOURCE__TLS__INSECURE_SKIP_VERIFY": "true",
            "TIMELAG_METRICS_BEARER_TOKEN": "tok",
        },
    ).config
    assert cfg.metrics_source.timeout_seconds == 5
    assert cfg.metrics_source.auth.type == "bearer"
    assert cfg.metrics_source.tls.insecure_skip_verify is True


def test_env_override_list() -> None:
    cfg = load_config(
        None,
        {"TIMELAG_METRICS_SOURCE__URLS": '["http://a:9644/public_metrics", "https://b/x"]'},
    ).config
    assert cfg.metrics_source.urls == ["http://a:9644/public_metrics", "https://b/x"]


def test_env_override_keeps_other_nested_file_values(tmp_path: Path) -> None:
    path = write(tmp_path, "metrics_source:\n  timeout_seconds: 3\n")
    cfg = load_config(path, {"TIMELAG_METRICS_SOURCE__AUTH__TYPE": "none"}).config
    assert cfg.metrics_source.timeout_seconds == 3


def test_regex_value_from_env_is_kept_verbatim() -> None:
    cfg = load_config(None, {"TIMELAG_GROUP_EXCLUDE_REGEX": "^(test-.*|tmp)$"}).config
    assert cfg.group_exclude_regex == "^(test-.*|tmp)$"


def test_unknown_env_vars_ignored_with_warning_naming_only(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Kubernetes injects variables like these for a Service named "timelag-exporter".
    env = {
        "TIMELAG_EXPORTER_SERVICE_HOST": "10.0.0.1",
        "TIMELAG_EXPORTER_PORT": "tcp://10.0.0.1:9308",
        "TIMELAG_METRICS_SOURCE": "whole-section-not-allowed",
        "OTHER_VAR": "x",
    }
    with caplog.at_level(logging.WARNING, logger="timelag.config"):
        cfg = load_config(None, env).config
    assert cfg == Config()
    assert "TIMELAG_EXPORTER_SERVICE_HOST" in caplog.text
    assert "TIMELAG_METRICS_SOURCE" in caplog.text
    assert "10.0.0.1" not in caplog.text  # values are never logged
    assert "OTHER_VAR" not in caplog.text


def test_secret_env_vars_are_not_treated_as_overrides(caplog: pytest.LogCaptureFixture) -> None:
    with caplog.at_level(logging.WARNING, logger="timelag.config"):
        load_config(None, {"TIMELAG_KAFKA_PASSWORD": "pw", "TIMELAG_KAFKA_USERNAME": "u"})
    assert caplog.text == ""


# --- validation errors --------------------------------------------------------------


@pytest.mark.parametrize(
    ("yaml_text", "expected"),
    [
        ("source: zookeeper\n", "source:"),
        ("sample_interval_seconds: 0\n", "sample_interval_seconds: Input should be greater than 0"),
        ("listen_port: 70000\n", "listen_port:"),
        (
            "sample_interval_seconds: 60\nhistory_window_seconds: 30\n",
            "history_window_seconds must be >=",
        ),
        (
            'group_include_regex: "("\n',
            "group_include_regex: Value error, invalid regular expression",
        ),
        ("metrics_source:\n  urls: []\n", "metrics_source.urls:"),
        ("metrics_source:\n  urls: [redpanda-0:9644]\n", "urls[0] must start with http"),
        ("metrics_source:\n  auth: {type: oauth}\n", "metrics_source.auth.type:"),
        ("bogus_key: 1\n", "bogus_key: unknown key"),
        ("metrics_source:\n  timeout: 1\n", "metrics_source.timeout: unknown key"),
        ("kafka_source:\n  security_protocol: SASL_SSL\n", "SASL_SSL requires sasl_mechanism"),
        ("kafka_source:\n  sasl_mechanism: SCRAM-SHA-256\n", "security_protocol is not SASL_SSL"),
        ("log_format: xml\n", "log_format:"),
    ],
)
def test_invalid_values_give_readable_errors(tmp_path: Path, yaml_text: str, expected: str) -> None:
    with pytest.raises(ConfigError) as info:
        load_config(write(tmp_path, yaml_text), {})
    msg = str(info.value)
    assert msg.startswith("invalid configuration:")
    assert expected in msg


def test_all_errors_reported_at_once(tmp_path: Path) -> None:
    path = write(tmp_path, "listen_port: 0\nsource: nope\nbogus: 1\n")
    with pytest.raises(ConfigError) as info:
        load_config(path, {})
    msg = str(info.value)
    assert "listen_port" in msg
    assert "source" in msg
    assert "bogus" in msg


def test_error_names_env_var_it_came_from() -> None:
    with pytest.raises(ConfigError) as info:
        load_config(None, {"TIMELAG_METRICS_SOURCE__TIMEOUT_SECONDS": "-1"})
    assert "(from TIMELAG_METRICS_SOURCE__TIMEOUT_SECONDS)" in str(info.value)


def test_invalid_url_error_does_not_echo_url(tmp_path: Path) -> None:
    path = write(tmp_path, "metrics_source:\n  urls: ['ftp://admin:hunter2@rp/x']\n")
    with pytest.raises(ConfigError) as info:
        load_config(path, {})
    assert "hunter2" not in str(info.value)


def test_missing_file(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="cannot read config file"):
        load_config(tmp_path / "missing.yaml", {})


def test_invalid_yaml(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="not valid YAML"):
        load_config(write(tmp_path, "source: [unclosed\n"), {})


def test_non_mapping_yaml(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="mapping at the top level"):
        load_config(write(tmp_path, "- a\n- b\n"), {})


# --- secrets ------------------------------------------------------------------------


@pytest.mark.parametrize(
    "yaml_text",
    [
        "metrics_source:\n  auth: {type: basic, username: u, password: hunter2}\n",
        "metrics_source:\n  auth: {type: bearer, token: hunter2}\n",
        "kafka_source:\n  password: hunter2\n",
    ],
)
def test_secrets_in_file_rejected(tmp_path: Path, yaml_text: str) -> None:
    with pytest.raises(ConfigError) as info:
        load_config(write(tmp_path, yaml_text), {})
    msg = str(info.value)
    assert "must not be in the config file" in msg
    assert "TIMELAG_" in msg
    assert "hunter2" not in msg


def test_bearer_requires_token_env() -> None:
    env = {"TIMELAG_METRICS_SOURCE__AUTH__TYPE": "bearer"}
    with pytest.raises(ConfigError, match="TIMELAG_METRICS_BEARER_TOKEN is not set"):
        load_config(None, env)
    loaded = load_config(None, {**env, "TIMELAG_METRICS_BEARER_TOKEN": "tok"})
    assert loaded.secrets.metrics_bearer_token is not None
    assert loaded.secrets.metrics_bearer_token.get_secret_value() == "tok"


def test_basic_requires_both_env_vars() -> None:
    env = {"TIMELAG_METRICS_SOURCE__AUTH__TYPE": "basic", "TIMELAG_METRICS_USERNAME": "u"}
    with pytest.raises(ConfigError, match="TIMELAG_METRICS_PASSWORD are not both set"):
        load_config(None, env)
    load_config(None, {**env, "TIMELAG_METRICS_PASSWORD": "p"})


def test_kafka_sasl_requires_credentials_when_kafka_used() -> None:
    env = {
        "TIMELAG_SOURCE": "kafka",
        "TIMELAG_KAFKA_SOURCE__SECURITY_PROTOCOL": "SASL_SSL",
        "TIMELAG_KAFKA_SOURCE__SASL_MECHANISM": "SCRAM-SHA-512",
    }
    with pytest.raises(ConfigError, match="TIMELAG_KAFKA_PASSWORD are not both set"):
        load_config(None, env)
    load_config(None, {**env, "TIMELAG_KAFKA_USERNAME": "u", "TIMELAG_KAFKA_PASSWORD": "p"})


def test_kafka_credentials_not_required_for_metrics_source() -> None:
    load_config(
        None,
        {
            "TIMELAG_KAFKA_SOURCE__SECURITY_PROTOCOL": "SASL_SSL",
            "TIMELAG_KAFKA_SOURCE__SASL_MECHANISM": "SCRAM-SHA-512",
        },
    )


def test_secret_values_never_in_repr() -> None:
    loaded = load_config(
        None,
        {
            "TIMELAG_METRICS_SOURCE__AUTH__TYPE": "basic",
            "TIMELAG_METRICS_USERNAME": "alice",
            "TIMELAG_METRICS_PASSWORD": "hunter2",
        },
    )
    assert "hunter2" not in repr(loaded)
    assert "alice" not in repr(loaded)
