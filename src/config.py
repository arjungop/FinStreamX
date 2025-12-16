"""
Centralized configuration management for FinStreamX platform.
Loads settings from environment variables with sensible defaults.
"""

import os
from pathlib import Path
from dataclasses import dataclass, field
from typing import Optional
from dotenv import load_dotenv

# Load environment variables from .env file
load_dotenv()


@dataclass
class KafkaConfig:
    """Kafka/Redpanda connection settings."""
    bootstrap_servers: str = field(
        default_factory=lambda: os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    topic_transactions: str = field(
        default_factory=lambda: os.getenv("KAFKA_TOPIC_TRANSACTIONS", "transactions")
    )
    consumer_group: str = field(
        default_factory=lambda: os.getenv("KAFKA_CONSUMER_GROUP", "finstreamx-consumer-group")
    )
    auto_offset_reset: str = "earliest"
    enable_auto_commit: bool = True
    session_timeout_ms: int = 30000
    max_poll_records: int = 500


@dataclass
class DataLakeConfig:
    """Data lake path configuration following medallion architecture."""
    base_path: Path = field(default_factory=lambda: Path("./data"))
    
    @property
    def raw_path(self) -> Path:
        """Bronze layer - raw ingested data."""
        path = Path(os.getenv("DATA_RAW_PATH", self.base_path / "raw"))
        path.mkdir(parents=True, exist_ok=True)
        return path
    
    @property
    def clean_path(self) -> Path:
        """Silver layer - cleaned and validated data."""
        path = Path(os.getenv("DATA_CLEAN_PATH", self.base_path / "clean"))
        path.mkdir(parents=True, exist_ok=True)
        return path
    
    @property
    def analytics_path(self) -> Path:
        """Gold layer - aggregated analytics data."""
        path = Path(os.getenv("DATA_ANALYTICS_PATH", self.base_path / "analytics"))
        path.mkdir(parents=True, exist_ok=True)
        return path
    
    @property
    def reference_path(self) -> Path:
        """Reference/dimension data."""
        path = Path(os.getenv("DATA_REFERENCE_PATH", self.base_path / "reference"))
        path.mkdir(parents=True, exist_ok=True)
        return path


@dataclass
class DatabaseConfig:
    """DuckDB warehouse configuration."""
    db_path: str = field(
        default_factory=lambda: os.getenv("DUCKDB_PATH", "./data/finstreamx.duckdb")
    )
    read_only: bool = False


@dataclass
class ValidationConfig:
    """Data validation thresholds and rules."""
    max_transaction_amount: float = field(
        default_factory=lambda: float(os.getenv("MAX_TRANSACTION_AMOUNT", "1000000.00"))
    )
    min_transaction_amount: float = field(
        default_factory=lambda: float(os.getenv("MIN_TRANSACTION_AMOUNT", "0.01"))
    )
    late_event_threshold_seconds: int = field(
        default_factory=lambda: int(os.getenv("LATE_EVENT_THRESHOLD_SECONDS", "3600"))
    )
    allowed_currencies: list = field(
        default_factory=lambda: ["USD", "EUR", "GBP", "INR", "JPY", "CAD", "AUD"]
    )
    allowed_transaction_types: list = field(
        default_factory=lambda: ["purchase", "refund", "transfer", "withdrawal", "deposit"]
    )
    allowed_statuses: list = field(
        default_factory=lambda: ["pending", "completed", "failed", "cancelled", "flagged"]
    )


@dataclass
class LoggingConfig:
    """Logging configuration."""
    level: str = field(
        default_factory=lambda: os.getenv("LOG_LEVEL", "INFO")
    )
    format: str = field(
        default_factory=lambda: os.getenv("LOG_FORMAT", "json")
    )


@dataclass
class Settings:
    """Main settings container aggregating all configuration."""
    kafka: KafkaConfig = field(default_factory=KafkaConfig)
    data_lake: DataLakeConfig = field(default_factory=DataLakeConfig)
    database: DatabaseConfig = field(default_factory=DatabaseConfig)
    validation: ValidationConfig = field(default_factory=ValidationConfig)
    logging: LoggingConfig = field(default_factory=LoggingConfig)


# Global settings instance
settings = Settings()


def get_settings() -> Settings:
    """Get the global settings instance."""
    return settings
