"""Application settings."""

from __future__ import annotations

from pathlib import Path

from pydantic import field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict

_PROJECT_ROOT = Path(__file__).resolve().parents[2]
_ENV_FILE = _PROJECT_ROOT / ".env"
_ENV_EXAMPLE_FILE = _PROJECT_ROOT / ".env.example"
_ENV_FILE_PATHS = (str(_ENV_FILE),) if _ENV_FILE.exists() else (str(_ENV_EXAMPLE_FILE),)


class Settings(BaseSettings):
    """MailService configuration loaded from environment variables."""

    rabbitmq_url: str = "amqp://guest:guest@localhost:5672/"
    mail_exchange: str = "mail.notifications"
    mail_queue: str = "mail.send"
    mail_routing_key: str = "email.send"

    email_enabled: bool = True
    smtp_from_email: str = ""
    smtp_host: str = "smtp.yandex.ru"
    smtp_port: int = 465
    smtp_password: str = ""

    log_level: str = "INFO"

    @field_validator("smtp_from_email", "smtp_password", mode="before")
    @classmethod
    def _strip_smtp_credentials(cls, value: object) -> object:
        if isinstance(value, str):
            return value.strip()
        return value

    @property
    def smtp_configured(self) -> bool:
        """Return whether SMTP credentials are available."""
        return bool(self.smtp_from_email and self.smtp_password)

    model_config = SettingsConfigDict(
        env_file=_ENV_FILE_PATHS,
        env_file_encoding="utf-8",
        extra="ignore",
    )


setting = Settings()
