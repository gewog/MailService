"""Message contract shared with PomodoroTime via Kafka."""

from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, Field


class WelcomeEmailMessage(BaseModel):
    """Welcome email for a newly registered user."""

    type: Literal["welcome_email"] = "welcome_email"
    to: str
    correlation_id: str | None = None


class PlainEmailMessage(BaseModel):
    """Generic plain-text email."""

    type: Literal["email"] = "email"
    to: str
    subject: str
    text: str
    correlation_id: str | None = None


MailMessage = Annotated[
    WelcomeEmailMessage | PlainEmailMessage,
    Field(discriminator="type"),
]


class IncomingMailEnvelope(BaseModel):
    """Validated Kafka mail job payload."""

    message: MailMessage

    @classmethod
    def from_payload(cls, payload: dict[str, object]) -> IncomingMailEnvelope:
        """Parse and validate a raw JSON payload."""
        message_type = payload.get("type")
        if message_type == "welcome_email":
            return cls(message=WelcomeEmailMessage.model_validate(payload))
        if message_type == "email":
            return cls(message=PlainEmailMessage.model_validate(payload))
        msg = f"Unsupported message type: {message_type!r}"
        raise ValueError(msg)
