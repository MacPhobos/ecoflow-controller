"""Tests for the pydantic-settings configuration layer.

The tests use ``monkeypatch.setenv`` and a deliberately empty
``_env_file`` argument so we don't pick up a stray ``.env`` in the working
directory; this keeps the tests deterministic on any developer's machine.
"""

from __future__ import annotations

from pathlib import Path

import pytest

from ecoflow_delta.config import Settings
from ecoflow_delta.errors import EcoFlowConfigError


def _settings_no_env_file(**env: str) -> Settings:
    """Build a Settings instance ignoring any on-disk .env file."""
    # pydantic-settings looks at _env_file=None to skip the .env file
    # entirely. We still pass through whatever env vars the caller wants
    # set via monkeypatch.
    del env  # only used for documentation; the real env comes from monkeypatch
    return Settings(_env_file=None)  # type: ignore[call-arg]


class TestSettings:
    def test_loads_credentials_from_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ECOFLOW_ACCESS_KEY", "AK_FROM_ENV")
        monkeypatch.setenv("ECOFLOW_SECRET_KEY", "SK_FROM_ENV")
        settings = _settings_no_env_file()
        assert settings.access_key is not None
        assert settings.secret_key is not None
        assert settings.access_key.get_secret_value() == "AK_FROM_ENV"
        assert settings.secret_key.get_secret_value() == "SK_FROM_ENV"

    def test_defaults_when_no_env_set(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ECOFLOW_ACCESS_KEY", raising=False)
        monkeypatch.delenv("ECOFLOW_SECRET_KEY", raising=False)
        monkeypatch.delenv("ECOFLOW_DEFAULT_DEVICE_SN", raising=False)
        monkeypatch.delenv("ECOFLOW_API_BASE_URL", raising=False)
        settings = _settings_no_env_file()
        assert settings.access_key is None
        assert settings.secret_key is None
        assert settings.default_device_sn is None
        assert settings.api_base_url == "https://api.ecoflow.com"
        assert settings.db_path == Path("data/ecoflow.sqlite3")
        assert settings.sample_dir == Path("samples")

    def test_db_path_and_sample_dir_can_be_overridden(
        self, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
    ) -> None:
        monkeypatch.setenv("ECOFLOW_DB_PATH", str(tmp_path / "custom.sqlite3"))
        monkeypatch.setenv("ECOFLOW_SAMPLE_DIR", str(tmp_path / "samples"))
        settings = _settings_no_env_file()
        assert settings.db_path == tmp_path / "custom.sqlite3"
        assert settings.sample_dir == tmp_path / "samples"

    def test_repr_does_not_leak_secret_values(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # SecretStr's contract: the *literal* secret should never appear
        # in repr() or model_dump() — pydantic renders it as "**********".
        monkeypatch.setenv("ECOFLOW_ACCESS_KEY", "VERY_SECRET_ACCESS_KEY")
        monkeypatch.setenv("ECOFLOW_SECRET_KEY", "VERY_SECRET_SECRET_KEY")
        settings = _settings_no_env_file()
        rendered = repr(settings)
        assert "VERY_SECRET_ACCESS_KEY" not in rendered
        assert "VERY_SECRET_SECRET_KEY" not in rendered

    def test_model_dump_does_not_leak_secret_values(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ECOFLOW_ACCESS_KEY", "PLAINTEXT_AK")
        monkeypatch.setenv("ECOFLOW_SECRET_KEY", "PLAINTEXT_SK")
        settings = _settings_no_env_file()
        dumped = settings.model_dump()
        # SecretStr renders as its placeholder in model_dump.
        assert "PLAINTEXT_AK" not in str(dumped)
        assert "PLAINTEXT_SK" not in str(dumped)


class TestRequireCredentials:
    def test_returns_unwrapped_keys_when_set(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ECOFLOW_ACCESS_KEY", "AK_X")
        monkeypatch.setenv("ECOFLOW_SECRET_KEY", "SK_X")
        settings = _settings_no_env_file()
        access, secret = settings.require_credentials()
        assert access == "AK_X"
        assert secret == "SK_X"

    def test_raises_when_access_key_missing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ECOFLOW_ACCESS_KEY", raising=False)
        monkeypatch.setenv("ECOFLOW_SECRET_KEY", "SK_X")
        settings = _settings_no_env_file()
        with pytest.raises(EcoFlowConfigError):
            settings.require_credentials()

    def test_raises_when_secret_key_missing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ECOFLOW_ACCESS_KEY", "AK_X")
        monkeypatch.delenv("ECOFLOW_SECRET_KEY", raising=False)
        settings = _settings_no_env_file()
        with pytest.raises(EcoFlowConfigError):
            settings.require_credentials()

    def test_raises_when_both_missing(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ECOFLOW_ACCESS_KEY", raising=False)
        monkeypatch.delenv("ECOFLOW_SECRET_KEY", raising=False)
        settings = _settings_no_env_file()
        with pytest.raises(EcoFlowConfigError):
            settings.require_credentials()


class TestMqttSettings:
    """Tests for the consumer-app email/password fields used by the MQTT path."""

    def test_loads_mqtt_credentials_from_environment(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.setenv("ECOFLOW_EMAIL", "user@example.com")
        monkeypatch.setenv("ECOFLOW_PASSWORD", "hunter2")
        settings = _settings_no_env_file()
        assert settings.email == "user@example.com"
        assert settings.password is not None
        assert settings.password.get_secret_value() == "hunter2"

    def test_defaults_to_none_when_unset(self, monkeypatch: pytest.MonkeyPatch) -> None:
        monkeypatch.delenv("ECOFLOW_EMAIL", raising=False)
        monkeypatch.delenv("ECOFLOW_PASSWORD", raising=False)
        settings = _settings_no_env_file()
        assert settings.email is None
        assert settings.password is None

    def test_password_does_not_leak_in_repr(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # Same SecretStr contract we apply to the developer secret key —
        # mobile-app passwords shouldn't appear in logs either.
        monkeypatch.setenv("ECOFLOW_EMAIL", "user@example.com")
        monkeypatch.setenv("ECOFLOW_PASSWORD", "MY_REAL_PASSWORD_PLAINTEXT")
        settings = _settings_no_env_file()
        assert "MY_REAL_PASSWORD_PLAINTEXT" not in repr(settings)
        assert "MY_REAL_PASSWORD_PLAINTEXT" not in str(settings.model_dump())

    def test_require_mqtt_credentials_returns_pair_when_set(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ECOFLOW_EMAIL", "u@x.com")
        monkeypatch.setenv("ECOFLOW_PASSWORD", "pw1234")
        settings = _settings_no_env_file()
        email, pw = settings.require_mqtt_credentials()
        assert email == "u@x.com"
        assert pw == "pw1234"

    def test_require_mqtt_credentials_raises_when_email_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.delenv("ECOFLOW_EMAIL", raising=False)
        monkeypatch.setenv("ECOFLOW_PASSWORD", "pw")
        settings = _settings_no_env_file()
        with pytest.raises(EcoFlowConfigError) as exc_info:
            settings.require_mqtt_credentials()
        # Error message must name the env vars the user actually has to
        # set, not the Python attribute names.
        assert "ECOFLOW_EMAIL" in str(exc_info.value)
        assert "ECOFLOW_PASSWORD" in str(exc_info.value)

    def test_require_mqtt_credentials_raises_when_password_missing(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("ECOFLOW_EMAIL", "u@x.com")
        monkeypatch.delenv("ECOFLOW_PASSWORD", raising=False)
        settings = _settings_no_env_file()
        with pytest.raises(EcoFlowConfigError):
            settings.require_mqtt_credentials()

    def test_rest_and_mqtt_creds_independent(self, monkeypatch: pytest.MonkeyPatch) -> None:
        # The two auth realms are independent — having one set must not
        # accidentally satisfy the other's `require_*` check.
        monkeypatch.setenv("ECOFLOW_ACCESS_KEY", "AK")
        monkeypatch.setenv("ECOFLOW_SECRET_KEY", "SK")
        monkeypatch.delenv("ECOFLOW_EMAIL", raising=False)
        monkeypatch.delenv("ECOFLOW_PASSWORD", raising=False)
        settings = _settings_no_env_file()
        # REST is fine
        assert settings.require_credentials() == ("AK", "SK")
        # MQTT is not
        with pytest.raises(EcoFlowConfigError):
            settings.require_mqtt_credentials()
