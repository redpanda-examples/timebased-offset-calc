"""Configuration: YAML file + ``TIMELAG_*`` environment overrides, validated by pydantic.

Override rules:

- ``TIMELAG_<KEY>`` sets a top-level key, e.g. ``TIMELAG_SAMPLE_INTERVAL_SECONDS=30``.
- ``__`` separates nesting levels, e.g. ``TIMELAG_METRICS_SOURCE__TIMEOUT_SECONDS=5``
  or ``TIMELAG_METRICS_SOURCE__AUTH__TYPE=bearer``.
- Values starting with ``[`` or ``{`` are parsed as YAML/JSON (for lists), e.g.
  ``TIMELAG_METRICS_SOURCE__URLS='["http://rp-0:9644/public_metrics"]'``. Anything
  else is passed as a string and coerced by pydantic (``"30"`` -> 30, ``"true"`` -> True).
- Unknown ``TIMELAG_*`` variables are ignored with a warning (by name only), so
  variables Kubernetes injects for a Service named ``timelag...`` can't break startup.

Secrets come only from the environment (see :data:`SECRET_ENV_VARS`) and are
rejected if they appear in the YAML file.
"""

from __future__ import annotations

import logging
import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Literal

import yaml
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)

from timelag.collector import CollectorSettings

logger = logging.getLogger(__name__)

ENV_PREFIX = "TIMELAG_"

SECRET_ENV_VARS = {
    "metrics_bearer_token": "TIMELAG_METRICS_BEARER_TOKEN",
    "metrics_username": "TIMELAG_METRICS_USERNAME",
    "metrics_password": "TIMELAG_METRICS_PASSWORD",
    "kafka_username": "TIMELAG_KAFKA_USERNAME",
    "kafka_password": "TIMELAG_KAFKA_PASSWORD",
}

_SECRET_LIKE_KEYS = re.compile(r"(password|passwd|secret|token|username|credentials?)$", re.I)


class ConfigError(Exception):
    """Invalid configuration. The message is readable and contains no secret values."""


class _Model(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


class AuthConfig(_Model):
    type: Literal["none", "bearer", "basic"] = "none"


class TLSConfig(_Model):
    ca_file: str | None = None
    insecure_skip_verify: bool = False


class MetricsSourceConfig(_Model):
    urls: list[str] = Field(
        default_factory=lambda: ["http://redpanda-0:9644/public_metrics"], min_length=1
    )
    auth: AuthConfig = AuthConfig()
    tls: TLSConfig = TLSConfig()
    timeout_seconds: float = Field(default=10.0, gt=0)

    @field_validator("urls")
    @classmethod
    def _http_urls(cls, urls: list[str]) -> list[str]:
        for i, url in enumerate(urls):
            if not url.startswith(("http://", "https://")):
                # Index only: the URL itself might carry credentials.
                raise ValueError(f"urls[{i}] must start with http:// or https://")
        return urls


class KafkaSourceConfig(_Model):
    bootstrap_servers: str = "redpanda-0:9092"
    security_protocol: Literal["PLAINTEXT", "SSL", "SASL_SSL"] = "PLAINTEXT"
    sasl_mechanism: Literal["SCRAM-SHA-256", "SCRAM-SHA-512"] | None = None
    tls: TLSConfig = TLSConfig()  # used with SSL / SASL_SSL
    timeout_seconds: float = Field(default=10.0, gt=0)

    @model_validator(mode="after")
    def _sasl_consistent(self) -> KafkaSourceConfig:
        if self.security_protocol == "SASL_SSL" and self.sasl_mechanism is None:
            raise ValueError("security_protocol SASL_SSL requires sasl_mechanism")
        if self.sasl_mechanism is not None and self.security_protocol != "SASL_SSL":
            raise ValueError("sasl_mechanism is set but security_protocol is not SASL_SSL")
        return self


class Config(_Model):
    source: Literal["metrics", "kafka"] = "metrics"
    sample_interval_seconds: float = Field(default=15.0, gt=0)
    history_window_seconds: float = Field(default=21_600.0, gt=0)
    listen_port: int = Field(default=9308, ge=1, le=65535)
    skip_inactive_groups: bool = True
    group_include_regex: str = ".*"
    group_exclude_regex: str = "^(timelag-exporter-.*)$"
    topic_include_regex: str = ".*"
    metrics_source: MetricsSourceConfig = MetricsSourceConfig()
    kafka_source: KafkaSourceConfig = KafkaSourceConfig()
    exact_mode: bool = False
    exact_max_fetches_per_cycle: int = Field(default=200, ge=1)
    exact_timeout_seconds: float = Field(default=5.0, gt=0)
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    log_format: Literal["text", "json"] = "text"

    @field_validator("log_level", mode="before")
    @classmethod
    def _upper_level(cls, v: object) -> object:
        return v.upper() if isinstance(v, str) else v

    @field_validator("group_include_regex", "group_exclude_regex", "topic_include_regex")
    @classmethod
    def _valid_regex(cls, v: str) -> str:
        try:
            re.compile(v)
        except re.error as exc:
            raise ValueError(f"invalid regular expression: {exc}") from None
        return v

    @model_validator(mode="after")
    def _window_vs_interval(self) -> Config:
        if self.history_window_seconds < self.sample_interval_seconds:
            raise ValueError("history_window_seconds must be >= sample_interval_seconds")
        if self.exact_mode and self.exact_timeout_seconds >= self.sample_interval_seconds:
            raise ValueError(
                "exact_timeout_seconds must be < sample_interval_seconds, or exact mode "
                "would overrun every cycle"
            )
        return self

    def collector_settings(self) -> CollectorSettings:
        return CollectorSettings(
            sample_interval_seconds=self.sample_interval_seconds,
            history_window_seconds=self.history_window_seconds,
            skip_inactive_groups=self.skip_inactive_groups,
            group_include_regex=self.group_include_regex,
            group_exclude_regex=self.group_exclude_regex,
            topic_include_regex=self.topic_include_regex,
        )


@dataclass(frozen=True)
class Secrets:
    """Credentials read from the environment. ``SecretStr`` keeps them out of reprs."""

    metrics_bearer_token: SecretStr | None = None
    metrics_username: SecretStr | None = None
    metrics_password: SecretStr | None = None
    kafka_username: SecretStr | None = None
    kafka_password: SecretStr | None = None


@dataclass(frozen=True)
class LoadedConfig:
    config: Config
    secrets: Secrets


# --- loading ------------------------------------------------------------------------


def _read_yaml(path: Path) -> dict[str, Any]:
    try:
        text = path.read_text()
    except OSError as exc:
        raise ConfigError(f"cannot read config file {path}: {exc.strerror}") from None
    try:
        data = yaml.safe_load(text)
    except yaml.YAMLError as exc:
        raise ConfigError(f"config file {path} is not valid YAML: {exc}") from None
    if data is None:
        return {}
    if not isinstance(data, dict):
        raise ConfigError(f"config file {path} must contain a mapping at the top level")
    return data


def _reject_secrets_in_file(data: Mapping[str, Any], path: str = "") -> None:
    for key, value in data.items():
        dotted = f"{path}.{key}" if path else str(key)
        if _SECRET_LIKE_KEYS.search(str(key)):
            names = ", ".join(sorted(SECRET_ENV_VARS.values()))
            raise ConfigError(
                f"{dotted}: secrets must not be in the config file; set them via "
                f"environment variables instead ({names})"
            )
        if isinstance(value, Mapping):
            _reject_secrets_in_file(value, dotted)


def _field_model(model: type[BaseModel], name: str) -> type[BaseModel] | None:
    """The nested model type of ``model.name``, or None if it's a plain field."""
    annotation = model.model_fields[name].annotation
    if isinstance(annotation, type) and issubclass(annotation, BaseModel):
        return annotation
    return None


def _env_path(var: str) -> list[str] | None:
    """Map TIMELAG_A__B__C to ["a", "b", "c"] if that names a real config field."""
    parts = [p.lower() for p in var[len(ENV_PREFIX) :].split("__")]
    model: type[BaseModel] | None = Config
    for i, part in enumerate(parts):
        if model is None or part not in model.model_fields:
            return None
        if i < len(parts) - 1:
            model = _field_model(model, part)
    # A nested model can't be set as a whole from one env var.
    if model is not None and _field_model(model, parts[-1]) is not None:
        return None
    return parts


def _parse_env_value(raw: str) -> Any:
    stripped = raw.strip()
    if stripped.startswith(("[", "{")):
        try:
            return yaml.safe_load(stripped)
        except yaml.YAMLError:
            return raw  # let pydantic report the type error
    return raw


def _apply_env_overrides(data: dict[str, Any], environ: Mapping[str, str]) -> set[str]:
    """Apply overrides in place. Returns the dotted paths that came from the environment."""
    from_env: set[str] = set()
    secret_vars = set(SECRET_ENV_VARS.values())
    for var in sorted(environ):
        if not var.startswith(ENV_PREFIX) or var in secret_vars:
            continue
        path = _env_path(var)
        if path is None:
            logger.warning("ignoring unknown environment variable %s", var)
            continue
        node = data
        for part in path[:-1]:
            child = node.get(part)
            if not isinstance(child, dict):
                child = {}
                node[part] = child
            node = child
        node[path[-1]] = _parse_env_value(environ[var])
        from_env.add(".".join(path))
    return from_env


def _read_secrets(environ: Mapping[str, str]) -> Secrets:
    values = {
        field: SecretStr(environ[var]) for field, var in SECRET_ENV_VARS.items() if environ.get(var)
    }
    return Secrets(**values)


def _check_secrets(config: Config, secrets: Secrets) -> None:
    problems: list[str] = []
    auth = config.metrics_source.auth.type
    if config.source == "metrics":
        if auth == "bearer" and secrets.metrics_bearer_token is None:
            problems.append(
                "metrics_source.auth.type is bearer but TIMELAG_METRICS_BEARER_TOKEN is not set"
            )
        if auth == "basic" and (
            secrets.metrics_username is None or secrets.metrics_password is None
        ):
            problems.append(
                "metrics_source.auth.type is basic but TIMELAG_METRICS_USERNAME and "
                "TIMELAG_METRICS_PASSWORD are not both set"
            )
    needs_kafka = config.source == "kafka" or config.exact_mode
    if (
        needs_kafka
        and config.kafka_source.sasl_mechanism is not None
        and (secrets.kafka_username is None or secrets.kafka_password is None)
    ):
        problems.append(
            "kafka_source.sasl_mechanism is set but TIMELAG_KAFKA_USERNAME and "
            "TIMELAG_KAFKA_PASSWORD are not both set"
        )
    if problems:
        raise ConfigError("invalid configuration:\n" + "\n".join(f"  - {p}" for p in problems))


def _format_validation_error(exc: ValidationError, from_env: set[str]) -> str:
    lines = []
    for err in exc.errors(include_url=False, include_input=False):
        loc = ".".join(str(p) for p in err["loc"]) or "(top level)"
        msg = err["msg"]
        if err["type"] == "extra_forbidden":
            msg = "unknown key"
        hint = ""
        if loc in from_env:
            hint = f" (from {ENV_PREFIX}{loc.upper().replace('.', '__')})"
        lines.append(f"  - {loc}: {msg}{hint}")
    return "invalid configuration:\n" + "\n".join(lines)


def load_config(path: str | Path | None, environ: Mapping[str, str]) -> LoadedConfig:
    """Load and validate configuration. Raises :class:`ConfigError`."""
    data: dict[str, Any] = _read_yaml(Path(path)) if path is not None else {}
    _reject_secrets_in_file(data)
    from_env = _apply_env_overrides(data, environ)
    try:
        config = Config.model_validate(data)
    except ValidationError as exc:
        raise ConfigError(_format_validation_error(exc, from_env)) from None
    secrets = _read_secrets(environ)
    _check_secrets(config, secrets)
    return LoadedConfig(config=config, secrets=secrets)
