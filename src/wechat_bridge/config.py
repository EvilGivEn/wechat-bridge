from __future__ import annotations

import os
from dataclasses import dataclass
from datetime import UTC, timedelta
from datetime import timezone as dt_timezone
from pathlib import Path
from urllib.parse import urlparse
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

_LOCAL_NO_PROXY_HOSTS = frozenset({"127.0.0.1", "localhost", "::1", "host.docker.internal"})


def should_trust_proxy_env(url: str) -> bool:
    """Bypass system HTTP_PROXY / HTTPS_PROXY when connecting to loopback or Docker host endpoints."""
    host = (urlparse(url).hostname or "").lower()
    return host not in _LOCAL_NO_PROXY_HOSTS


def _env_bool(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _env_int(name: str, default: int) -> int:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return int(raw.strip())


def _env_float(name: str, default: float) -> float:
    raw = os.environ.get(name)
    if raw is None or not raw.strip():
        return default
    return float(raw.strip())


@dataclass(slots=True)
class BridgeSettings:
    host: str = "0.0.0.0"
    port: int = 8765
    public_base_url: str = "http://127.0.0.1:8765"
    api_key: str | None = None
    data_dir: Path = Path("./data")
    sdk_state_dir: Path = Path("./data/sdk-state")
    timezone_name: str = "Asia/Shanghai"
    auto_typing: bool = True
    allow_unbound_senders: bool = False
    webhook_url: str | None = None
    webhook_secret: str | None = None
    webhook_timeout_seconds: float = 30.0

    @property
    def timezone(self) -> ZoneInfo | dt_timezone:
        try:
            return ZoneInfo(self.timezone_name)
        except ZoneInfoNotFoundError:
            if self.timezone_name in {"Asia/Shanghai", "Asia/Chongqing", "PRC"}:
                return dt_timezone(timedelta(hours=8), name="Asia/Shanghai")
            return UTC

    @property
    def db_path(self) -> Path:
        return self.data_dir / "bridge.sqlite3"

    @property
    def media_dir(self) -> Path:
        return self.data_dir / "media"

    @property
    def outbound_temp_dir(self) -> Path:
        return self.data_dir / "tmp_outbound"

    def ensure_dirs(self) -> None:
        self.data_dir.mkdir(parents=True, exist_ok=True)
        self.sdk_state_dir.mkdir(parents=True, exist_ok=True)
        self.media_dir.mkdir(parents=True, exist_ok=True)
        self.outbound_temp_dir.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls, *, data_dir_override: str | Path | None = None) -> BridgeSettings:
        port = _env_int("WECHAT_BRIDGE_PORT", 8765)
        raw_data_dir = (
            Path(data_dir_override)
            if data_dir_override is not None
            else Path(os.environ.get("WECHAT_BRIDGE_DATA_DIR", "./data"))
        ).expanduser().resolve()

        raw_sdk_dir = os.environ.get("WECHAT_BRIDGE_SDK_STATE_DIR") or os.environ.get(
            "WECHAT_CLAWBOT_SDK_STATE_DIR"
        )
        sdk_state_dir = (
            Path(raw_sdk_dir).expanduser().resolve()
            if raw_sdk_dir
            else (raw_data_dir / "sdk-state")
        )

        public_base = os.environ.get(
            "WECHAT_BRIDGE_PUBLIC_BASE_URL",
            f"http://127.0.0.1:{port}",
        ).strip().rstrip("/")

        return cls(
            host=os.environ.get("WECHAT_BRIDGE_HOST", "0.0.0.0").strip() or "0.0.0.0",
            port=port,
            public_base_url=public_base,
            api_key=os.environ.get("WECHAT_BRIDGE_API_KEY", "").strip() or None,
            data_dir=raw_data_dir,
            sdk_state_dir=sdk_state_dir,
            timezone_name=os.environ.get("WECHAT_BRIDGE_TIMEZONE", "Asia/Shanghai").strip() or "Asia/Shanghai",
            auto_typing=_env_bool("WECHAT_BRIDGE_AUTO_TYPING", True),
            allow_unbound_senders=_env_bool("WECHAT_BRIDGE_ALLOW_UNBOUND_SENDERS", False),
            webhook_url=os.environ.get("WECHAT_BRIDGE_WEBHOOK_URL", "").strip() or None,
            webhook_secret=os.environ.get("WECHAT_BRIDGE_WEBHOOK_SECRET", "").strip() or None,
            webhook_timeout_seconds=_env_float("WECHAT_BRIDGE_WEBHOOK_TIMEOUT_SECONDS", 30.0),
        )
