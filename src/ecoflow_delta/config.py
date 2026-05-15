"""Application configuration loaded from environment variables and ``.env``.

Uses ``pydantic-settings`` so we get:

* Type-checked values at startup.
* ``SecretStr`` for credentials, which means they will not leak into
  ``repr()``, ``model_dump()``, or log output unless explicitly unwrapped.
* A clean way to point environment variables (``ECOFLOW_ACCESS_KEY``)
  at fields (``access_key``).
"""

from __future__ import annotations

from pathlib import Path

from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from .errors import EcoFlowConfigError


class Settings(BaseSettings):
    """Runtime configuration for the ecoflow_delta CLI.

    All fields are populated from environment variables prefixed with
    ``ECOFLOW_`` (case-insensitive). A ``.env`` file in the project root
    is also read automatically.
    """

    model_config = SettingsConfigDict(
        env_prefix="ECOFLOW_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    access_key: SecretStr | None = Field(
        default=None,
        description="EcoFlow IoT Open API access key.",
    )
    secret_key: SecretStr | None = Field(
        default=None,
        description="EcoFlow IoT Open API secret key. Used for HMAC signing.",
    )
    api_base_url: str = Field(
        default="https://api.ecoflow.com",
        description="Base URL for the EcoFlow IoT Open API.",
    )
    default_device_sn: str | None = Field(
        default=None,
        description="Default DELTA 3 Plus serial number for commands that take one.",
    )
    db_path: Path = Field(
        default=Path("data/ecoflow.sqlite3"),
        description="Path to the SQLite database used by `poll`.",
    )
    sample_dir: Path = Field(
        default=Path("samples"),
        description="Directory where raw API responses are saved.",
    )

    def require_credentials(self) -> tuple[str, str]:
        """Return the access key and secret key, or raise ``EcoFlowConfigError``.

        We *never* return the ``SecretStr`` wrappers — by the time you call
        this, you're about to hand the keys to the signing function, so the
        wrappers don't help anymore. They do still protect ``repr()`` of the
        ``Settings`` object itself.
        """
        if self.access_key is None or self.secret_key is None:
            raise EcoFlowConfigError(
                "EcoFlow credentials are not configured. Set ECOFLOW_ACCESS_KEY "
                "and ECOFLOW_SECRET_KEY in your environment or .env file."
            )
        access = self.access_key.get_secret_value()
        secret = self.secret_key.get_secret_value()
        if not access or not secret:
            raise EcoFlowConfigError("EcoFlow credentials are present but empty. Check .env.")
        return access, secret
