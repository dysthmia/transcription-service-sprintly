from __future__ import annotations

import re
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class KafkaEvent(BaseModel):
    """Общие поля для всех входящих/исходящих событий"""

    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=255)
    event_type: str
    schema_version: int = Field(ge=1, le=1_000)
    correlation_id: str = Field(min_length=1, max_length=255)
    job_id: str = Field(min_length=1, max_length=255)
    user_id: str = Field(min_length=1, max_length=255)


class S3Source(BaseModel):
    """Reference to a source object in S3-compatible storage."""
    
    #запрещает передавать в модель поля, не объявленные в классе.
    model_config = ConfigDict(extra="forbid")

    type: Literal["s3"]
    bucket: str = Field(min_length=1, max_length=255)
    key: str = Field(min_length=1, max_length=1_024)


class YouTubeSource(BaseModel):
    """A supported public YouTube video URL."""

    model_config = ConfigDict(extra="forbid")

    type: Literal["youtube"]
    url: str = Field(min_length=43, max_length=43)

    @field_validator("url")
    @classmethod
    def validate_youtube_url(cls, value: str) -> str:
        if not re.fullmatch(r"https://www\.youtube\.com/watch\?v=[A-Za-z0-9_-]{11}", value):
            raise ValueError("URL must be a canonical HTTPS YouTube watch URL")
        return value


class MaterialUploadedEvent(KafkaEvent):
    """Входящее событие, запрашивающее обработку загруженного материала."""

    event_type: Literal["material_uploaded"]
    schema_version: int = Field(ge=1, le=2)
    material_id: str = Field(min_length=1, max_length=255)
    source: S3Source | YouTubeSource = Field(discriminator="type")

    @field_validator("schema_version", mode="before")
    @classmethod
    def validate_schema_version_type(cls, value: object) -> object:
        if type(value) not in (int, float):
            raise ValueError("schema_version must be a JSON number")
        return value

    @model_validator(mode="after")
    def validate_version_source(self) -> MaterialUploadedEvent:
        if (self.schema_version == 1) != isinstance(self.source, S3Source):
            raise ValueError("S3 requires schema version 1; YouTube requires version 2")
        return self


class SummaryLocation(BaseModel):
    """Местоположение сгенерированного Markdown."""

    model_config = ConfigDict(extra="forbid")

    bucket: str = Field(min_length=1, max_length=255)
    key: str = Field(min_length=1, max_length=1_024)


class SummaryGeneratedEvent(KafkaEvent):
    """Исходящее событие публикуется после сохранения MD."""

    event_type: Literal["summary_generated"]
    material_id: str = Field(min_length=1, max_length=255)
    summary: SummaryLocation


class TranscriptionFailedEvent(KafkaEvent):
    """Исходящее событие, когда задание достигает конечной точки сбоя."""

    event_type: Literal["transcription_failed"]
    material_id: str = Field(min_length=1, max_length=255)
    failed_stage: Literal["download", "extract", "clean", "summarize", "upload"]
    error_code: str = Field(min_length=1, max_length=128)
    error_message: str = Field(min_length=1, max_length=4_096)
    retryable: bool
