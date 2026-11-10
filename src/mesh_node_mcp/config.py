"""Service configuration loaded from YAML.

Secrets are never stored in the file itself: each auth token names an
environment variable that holds its value, so the config file can be mounted
read-only and committed to version control without leaking credentials.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Annotated, Any, Literal

import yaml
from pydantic import (
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    model_validator,
)

DEFAULT_CONFIG_PATH = Path("/config/config.yaml")
CONFIG_PATH_ENV = "MESH_NODE_MCP_CONFIG"

# Gateway ids appear in tool arguments and log lines, so keep them short and shell-safe.
GATEWAY_ID_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,31}$"


class ConfigError(Exception):
    """Raised when the configuration file is missing, unreadable or invalid."""


class _Model(BaseModel):
    # Unknown keys are rejected so that typos surface at startup instead of being ignored.
    model_config = ConfigDict(extra="forbid", frozen=True)


class ServerConfig(_Model):
    host: str = "0.0.0.0"
    port: int = Field(default=8080, ge=1, le=65535)
    path: str = Field(default="/mcp", pattern=r"^/[A-Za-z0-9/_-]*$")


class TokenConfig(_Model):
    name: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
    value_env: str = Field(pattern=r"^[A-Za-z_][A-Za-z0-9_]*$")


class AuthConfig(_Model):
    tokens: list[TokenConfig] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_names(self) -> AuthConfig:
        names = [t.name for t in self.tokens]
        if len(names) != len(set(names)):
            raise ValueError("auth token names must be unique")
        return self


def _restart_policy(value: Any) -> Any:
    """Accept the boolean YAML makes of a bare `no`, which is how operators write it."""
    return "no" if value is False else value


# Modelled on Docker's restart policies. `unless-stopped` reconnects after an
# unplanned drop and stays down after a manual stop; `no` connects once when the
# service starts and stays down after any drop. The policy is declarative: no
# tool changes it at runtime, only the desired state (gateway_stop/start).
RestartPolicy = Annotated[Literal["unless-stopped", "no"], BeforeValidator(_restart_policy)]

DEFAULT_RESTART_POLICY: RestartPolicy = "unless-stopped"


class TcpGatewayConfig(_Model):
    id: str = Field(pattern=GATEWAY_ID_PATTERN)
    transport: Literal["tcp"]
    host: str = Field(min_length=1)
    port: int = Field(default=4403, ge=1, le=65535)
    read_only: bool = False
    restart: RestartPolicy = DEFAULT_RESTART_POLICY


class SerialGatewayConfig(_Model):
    id: str = Field(pattern=GATEWAY_ID_PATTERN)
    transport: Literal["serial"]
    device: str = Field(min_length=1)
    read_only: bool = False
    restart: RestartPolicy = DEFAULT_RESTART_POLICY


GatewayConfig = Annotated[TcpGatewayConfig | SerialGatewayConfig, Field(discriminator="transport")]


class RateLimitConfig(_Model):
    burst: int = Field(default=3, ge=1)
    per_minute: int = Field(default=6, ge=1)


class SafetyConfig(_Model):
    read_only: bool = False
    disabled_tools: list[str] = Field(default_factory=list)
    confirmation_ttl_seconds: int = Field(default=120, ge=10, le=3600)
    mesh_rate_limit: RateLimitConfig = Field(default_factory=RateLimitConfig)
    # Channel URLs contain the channel keys, so the export tool exists only when
    # the operator opts in.
    expose_channel_keys: bool = False


class DiscoveryConfig(_Model):
    # A /22 is roughly 1000 hosts; anything wider is almost certainly a mistake on a LAN.
    max_scan_prefix: int = Field(default=22, ge=16, le=32)
    scan_concurrency: int = Field(default=64, ge=1, le=512)
    connect_timeout_seconds: float = Field(default=1.5, gt=0, le=30)


class WebhooksConfig(_Model):
    # Any authenticated token can register a webhook URL, including one used from
    # outside the local network, so by default the service refuses to post to
    # private, loopback and link-local addresses. Turning this on is meant for
    # local development; https stays mandatory either way.
    allow_private_targets: bool = False


class RemoteAdminConfig(_Model):
    # Answers from nodes several hops away routinely take 30 seconds or more.
    reply_timeout_seconds: int = Field(default=90, ge=15, le=300)
    # Commands a node carries out are never acknowledged, so this only bounds the
    # wait for a refusal; later refusals are still recorded in the background.
    command_wait_seconds: int = Field(default=30, ge=5, le=300)


DEFAULT_MESSAGE_RETENTION_DAYS = 30
# Watched nodes are kept longer than messages: the point of the watch list is
# trends over weeks (W-3).
DEFAULT_WATCH_RETENTION_DAYS = 90
DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS = 7
DEFAULT_ARRIVAL_RETENTION_DAYS = 7
# Matches the watch retention, so traceroute success can be read over the same span.
DEFAULT_PROBE_RETENTION_DAYS = 90


class StorageConfig(_Model):
    path: Path = Path("/data/mesh-node-mcp.db")
    message_retention_days: int = Field(default=DEFAULT_MESSAGE_RETENTION_DAYS, ge=1)
    watch_retention_days: int = Field(default=DEFAULT_WATCH_RETENTION_DAYS, ge=1)
    webhook_failure_retention_days: int = Field(
        default=DEFAULT_WEBHOOK_FAILURE_RETENTION_DAYS, ge=1
    )
    arrival_retention_days: int = Field(default=DEFAULT_ARRIVAL_RETENTION_DAYS, ge=1)
    probe_retention_days: int = Field(default=DEFAULT_PROBE_RETENTION_DAYS, ge=1)


class LoggingConfig(_Model):
    level: Literal["DEBUG", "INFO", "WARNING", "ERROR"] = "INFO"
    format: Literal["text", "json"] = "text"


class AppConfig(_Model):
    server: ServerConfig = Field(default_factory=ServerConfig)
    auth: AuthConfig
    gateways: list[GatewayConfig] = Field(default_factory=list)
    safety: SafetyConfig = Field(default_factory=SafetyConfig)
    discovery: DiscoveryConfig = Field(default_factory=DiscoveryConfig)
    webhooks: WebhooksConfig = Field(default_factory=WebhooksConfig)
    remote_admin: RemoteAdminConfig = Field(default_factory=RemoteAdminConfig)
    storage: StorageConfig = Field(default_factory=StorageConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)

    @model_validator(mode="after")
    def _unique_gateways(self) -> AppConfig:
        ids = [g.id for g in self.gateways]
        duplicates = sorted({i for i in ids if ids.count(i) > 1})
        if duplicates:
            raise ValueError(f"duplicate gateway id: {', '.join(duplicates)}")
        devices = [g.device for g in self.gateways if isinstance(g, SerialGatewayConfig)]
        shared = sorted({d for d in devices if devices.count(d) > 1})
        if shared:
            raise ValueError(f"serial device used by more than one gateway: {', '.join(shared)}")
        addresses = [
            f"{g.host.lower()}:{g.port}" for g in self.gateways if isinstance(g, TcpGatewayConfig)
        ]
        repeated = sorted({a for a in addresses if addresses.count(a) > 1})
        if repeated:
            raise ValueError(f"address used by more than one gateway: {', '.join(repeated)}")
        return self


def resolve_config_path(cli_path: str | None) -> Path:
    if cli_path:
        return Path(cli_path)
    env_path = os.environ.get(CONFIG_PATH_ENV)
    return Path(env_path) if env_path else DEFAULT_CONFIG_PATH


def load_config(path: Path) -> AppConfig:
    try:
        raw = yaml.safe_load(path.read_text(encoding="utf-8"))
    except FileNotFoundError as exc:
        raise ConfigError(f"config file not found: {path}") from exc
    except OSError as exc:
        raise ConfigError(f"cannot read config file {path}: {exc}") from exc
    except yaml.YAMLError as exc:
        raise ConfigError(f"invalid YAML in {path}: {exc}") from exc

    if not isinstance(raw, dict):
        raise ConfigError(f"config file {path} must contain a mapping at the top level")

    try:
        return AppConfig.model_validate(raw)
    except ValidationError as exc:
        raise ConfigError(_format_validation_error(path, exc)) from exc


def resolve_tokens(auth: AuthConfig, environ: dict[str, str] | None = None) -> dict[str, SecretStr]:
    """Map token name to secret value, failing if any referenced variable is unset or empty."""
    env = os.environ if environ is None else environ
    resolved: dict[str, SecretStr] = {}
    missing: list[str] = []
    for token in auth.tokens:
        value = env.get(token.value_env, "")
        if not value:
            missing.append(f"{token.value_env} (token '{token.name}')")
            continue
        resolved[token.name] = SecretStr(value)
    if missing:
        raise ConfigError("environment variables not set: " + ", ".join(missing))
    return resolved


def _format_validation_error(path: Path, exc: ValidationError) -> str:
    lines = [f"invalid configuration in {path}:"]
    for err in exc.errors():
        location = ".".join(str(part) for part in err["loc"]) or "<root>"
        lines.append(f"  - {location}: {err['msg']}")
    return "\n".join(lines)
