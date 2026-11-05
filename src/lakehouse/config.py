"""Runtime configuration, read from environment variables.

Locally the lakehouse runs on MinIO (S3 compatible). On AWS the same code
points at real S3 buckets by changing LAKEHOUSE_ROOT and dropping S3_ENDPOINT.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field


def _env(name: str, default: str | None = None) -> str | None:
    value = os.getenv(name, default)
    return value if value not in ("", None) else default


@dataclass(frozen=True)
class Settings:
    kafka_bootstrap: str = field(default_factory=lambda: _env("KAFKA_BOOTSTRAP", "localhost:29092"))
    events_topic: str = field(default_factory=lambda: _env("EVENTS_TOPIC", "ecommerce.events"))
    customers_topic: str = field(default_factory=lambda: _env("CUSTOMERS_TOPIC", "ecommerce.customers"))

    lakehouse_root: str = field(default_factory=lambda: _env("LAKEHOUSE_ROOT", "s3a://lakehouse"))
    s3_endpoint: str | None = field(default_factory=lambda: _env("S3_ENDPOINT"))
    aws_access_key: str | None = field(default_factory=lambda: _env("AWS_ACCESS_KEY_ID"))
    aws_secret_key: str | None = field(default_factory=lambda: _env("AWS_SECRET_ACCESS_KEY"))

    trigger_interval: str = field(default_factory=lambda: _env("TRIGGER_INTERVAL", "30 seconds"))
    watermark_delay: str = field(default_factory=lambda: _env("WATERMARK_DELAY", "10 minutes"))
    gold_lookback_days: int = field(default_factory=lambda: int(_env("GOLD_LOOKBACK_DAYS", "3")))

    # Table paths -----------------------------------------------------------
    def path(self, *parts: str) -> str:
        return "/".join([self.lakehouse_root.rstrip("/"), *parts])

    @property
    def bronze_events(self) -> str:
        return self.path("bronze", "events")

    @property
    def bronze_customers(self) -> str:
        return self.path("bronze", "customers")

    @property
    def silver_events(self) -> str:
        return self.path("silver", "events")

    @property
    def silver_quarantine(self) -> str:
        return self.path("silver", "events_quarantine")

    @property
    def gold_daily_sales(self) -> str:
        return self.path("gold", "daily_sales")

    @property
    def gold_funnel(self) -> str:
        return self.path("gold", "daily_funnel")

    @property
    def gold_dim_customer(self) -> str:
        return self.path("gold", "dim_customer")

    def checkpoint(self, name: str) -> str:
        return self.path("_checkpoints", name)


settings = Settings()
