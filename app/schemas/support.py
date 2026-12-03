from datetime import datetime
from typing import Optional

from pydantic import BaseModel, ConfigDict, Field


class SupportRequestCreate(BaseModel):
    """Incoming HTTP payload for submitting a customer support request."""

    model_config = ConfigDict(str_strip_whitespace=True)

    sender: str = Field(..., min_length=1, description="Customer email address or identifier")
    subject: str = Field(..., min_length=1, description="Support request subject")
    body: str = Field(..., min_length=1, description="Customer message body")
    email_id: Optional[str] = Field(
        default=None, min_length=1, description="Optional source email or message ID"
    )
    thread_id: Optional[str] = Field(
        default=None, min_length=1, description="Optional source thread ID"
    )
    channel: str = Field(
        default="api", min_length=1, description="Source channel such as api or gmail"
    )


class SupportRequestEvent(BaseModel):
    """Kafka event payload published to the support requests topic."""

    request_id: str
    email_id: Optional[str] = None
    thread_id: Optional[str] = None
    sender: str
    subject: str
    body: str
    channel: str
    created_at: datetime


class SupportRequestAccepted(BaseModel):
    """HTTP response returned when a support request is queued to Kafka."""

    request_id: str
    status: str = "queued"
    topic: str
