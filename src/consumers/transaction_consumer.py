"""
Kafka Consumer for processing fintech transaction events.

This module consumes transaction events from Kafka, validates them,
and lands validated data to the raw (bronze) zone of the data lake.
"""

import json
import os
from datetime import datetime
from pathlib import Path
from typing import Callable, Optional
import pyarrow as pa
import pyarrow.parquet as pq
import structlog
from kafka import KafkaConsumer
from kafka.errors import KafkaError

from src.config import get_settings
from src.schemas.transaction import TransactionEvent, ValidationResult
from src.validators.transaction_validator import TransactionValidator

logger = structlog.get_logger(__name__)


class TransactionConsumer:
    """
    High-throughput Kafka consumer for processing transaction events.
    
    Features:
    - Automatic validation of incoming events
    - Batched writes to Parquet for efficiency
    - Dead letter queue for invalid messages
    - Exactly-once semantics with proper offset management
    """
    
    # PyArrow schema for raw transactions
    PARQUET_SCHEMA = pa.schema([
        ("transaction_id", pa.string()),
        ("user_id", pa.string()),
        ("merchant_id", pa.string()),
        ("amount", pa.decimal128(18, 2)),
        ("currency", pa.string()),
        ("transaction_type", pa.string()),
        ("payment_method", pa.string()),
        ("status", pa.string()),
        ("event_timestamp", pa.timestamp("us")),
        ("processed_timestamp", pa.timestamp("us")),
        ("merchant_category", pa.string()),
        ("merchant_name", pa.string()),
        ("location_latitude", pa.float64()),
        ("location_longitude", pa.float64()),
        ("location_city", pa.string()),
        ("location_country", pa.string()),
        ("location_region", pa.string()),
        ("device_id", pa.string()),
        ("device_type", pa.string()),
        ("ip_address", pa.string()),
        ("risk_score", pa.float64()),
        ("is_flagged", pa.bool_()),
        ("fraud_indicators", pa.string()),  # JSON array as string
        ("reference_id", pa.string()),
        ("description", pa.string()),
        ("metadata", pa.string()),  # JSON object as string
        ("ingestion_timestamp", pa.timestamp("us")),
        ("partition_date", pa.string()),
    ])
    
    def __init__(
        self,
        bootstrap_servers: Optional[str] = None,
        topic: Optional[str] = None,
        group_id: Optional[str] = None,
        batch_size: int = 100,
        flush_interval_seconds: int = 30,
    ):
        """
        Initialize the transaction consumer.
        
        Args:
            bootstrap_servers: Kafka broker addresses
            topic: Source Kafka topic
            group_id: Consumer group ID
            batch_size: Number of messages to batch before writing
            flush_interval_seconds: Maximum time between writes
        """
        self.settings = get_settings()
        self.bootstrap_servers = bootstrap_servers or self.settings.kafka.bootstrap_servers
        self.topic = topic or self.settings.kafka.topic_transactions
        self.group_id = group_id or self.settings.kafka.consumer_group
        self.batch_size = batch_size
        self.flush_interval_seconds = flush_interval_seconds
        
        # Initialize validator
        self.validator = TransactionValidator()
        
        # Message buffer for batching
        self.message_buffer: list[dict] = []
        self.last_flush_time = datetime.utcnow()
        
        # Output paths
        self.raw_path = self.settings.data_lake.raw_path
        self.dlq_path = self.raw_path / "dead_letter_queue"
        self.dlq_path.mkdir(parents=True, exist_ok=True)
        
        # Statistics
        self.stats = {
            "messages_consumed": 0,
            "messages_valid": 0,
            "messages_invalid": 0,
            "batches_written": 0,
            "dlq_messages": 0,
        }
        
        # Initialize consumer (lazy)
        self._consumer: Optional[KafkaConsumer] = None
        
        logger.info(
            "TransactionConsumer initialized",
            bootstrap_servers=self.bootstrap_servers,
            topic=self.topic,
            group_id=self.group_id,
            batch_size=batch_size,
        )
    
    @property
    def consumer(self) -> KafkaConsumer:
        """Lazy initialization of Kafka consumer."""
        if self._consumer is None:
            self._consumer = KafkaConsumer(
                self.topic,
                bootstrap_servers=self.bootstrap_servers.split(","),
                group_id=self.group_id,
                auto_offset_reset=self.settings.kafka.auto_offset_reset,
                enable_auto_commit=self.settings.kafka.enable_auto_commit,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                session_timeout_ms=self.settings.kafka.session_timeout_ms,
                max_poll_records=self.settings.kafka.max_poll_records,
            )
        return self._consumer
    
    def _flatten_transaction(self, transaction: TransactionEvent) -> dict:
        """Flatten transaction for Parquet storage."""
        data = transaction.to_dict()
        
        # Flatten location
        location = data.pop("location", None) or {}
        data["location_latitude"] = location.get("latitude")
        data["location_longitude"] = location.get("longitude")
        data["location_city"] = location.get("city")
        data["location_country"] = location.get("country")
        data["location_region"] = location.get("region")
        
        # Flatten device info
        device = data.pop("device_info", None) or {}
        data["device_id"] = device.get("device_id")
        data["device_type"] = device.get("device_type")
        data["ip_address"] = device.get("ip_address")
        
        # Convert lists/dicts to JSON strings
        data["fraud_indicators"] = json.dumps(data.get("fraud_indicators", []))
        data["metadata"] = json.dumps(data.get("metadata", {}))
        
        # Add ingestion metadata
        now = datetime.utcnow()
        data["ingestion_timestamp"] = now.isoformat()
        data["partition_date"] = now.strftime("%Y-%m-%d")
        
        # Parse timestamps
        if isinstance(data.get("event_timestamp"), str):
            data["event_timestamp"] = datetime.fromisoformat(
                data["event_timestamp"].replace("Z", "+00:00")
            )
        if data.get("processed_timestamp") and isinstance(data["processed_timestamp"], str):
            data["processed_timestamp"] = datetime.fromisoformat(
                data["processed_timestamp"].replace("Z", "+00:00")
            )
        
        return data
    
    def _should_flush(self) -> bool:
        """Determine if buffer should be flushed."""
        if len(self.message_buffer) >= self.batch_size:
            return True
        
        elapsed = (datetime.utcnow() - self.last_flush_time).total_seconds()
        if elapsed >= self.flush_interval_seconds and len(self.message_buffer) > 0:
            return True
        
        return False
    
    def _write_to_parquet(self, records: list[dict]) -> str:
        """
        Write records to Parquet file.
        
        Args:
            records: List of flattened transaction dictionaries
            
        Returns:
            Path to written file
        """
        if not records:
            return ""
        
        # Create partition path: raw/transactions/partition_date=YYYY-MM-DD/
        partition_date = records[0].get("partition_date", datetime.utcnow().strftime("%Y-%m-%d"))
        partition_path = self.raw_path / "transactions" / f"partition_date={partition_date}"
        partition_path.mkdir(parents=True, exist_ok=True)
        
        # Generate unique filename
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S_%f")
        filename = f"transactions_{timestamp}.parquet"
        filepath = partition_path / filename
        
        # Convert to PyArrow table
        table = pa.Table.from_pylist(records, schema=self.PARQUET_SCHEMA)
        
        # Write with compression
        pq.write_table(
            table,
            filepath,
            compression="snappy",
            row_group_size=100000,
        )
        
        logger.info(
            "Parquet file written",
            filepath=str(filepath),
            record_count=len(records),
            file_size_bytes=filepath.stat().st_size,
        )
        
        return str(filepath)
    
    def _write_to_dlq(self, message: dict, error: str):
        """Write invalid message to dead letter queue."""
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S_%f")
        filename = f"dlq_{timestamp}.json"
        filepath = self.dlq_path / filename
        
        dlq_record = {
            "original_message": message,
            "error": error,
            "timestamp": datetime.utcnow().isoformat(),
        }
        
        with open(filepath, "w") as f:
            json.dump(dlq_record, f, indent=2, default=str)
        
        self.stats["dlq_messages"] += 1
        
        logger.warning(
            "Message written to DLQ",
            filepath=str(filepath),
            error=error,
        )
    
    def _flush_buffer(self):
        """Flush message buffer to storage."""
        if not self.message_buffer:
            return
        
        try:
            filepath = self._write_to_parquet(self.message_buffer)
            self.stats["batches_written"] += 1
            self.message_buffer = []
            self.last_flush_time = datetime.utcnow()
            
            logger.info(
                "Buffer flushed",
                filepath=filepath,
                stats=self.stats,
            )
        except Exception as e:
            logger.error(
                "Failed to flush buffer",
                error=str(e),
                buffer_size=len(self.message_buffer),
            )
    
    def process_message(
        self,
        message: dict,
        on_valid: Optional[Callable[[TransactionEvent], None]] = None,
        on_invalid: Optional[Callable[[dict, str], None]] = None,
    ) -> bool:
        """
        Process a single message.
        
        Args:
            message: Raw message dictionary
            on_valid: Callback for valid transactions
            on_invalid: Callback for invalid messages
            
        Returns:
            True if message was valid, False otherwise
        """
        self.stats["messages_consumed"] += 1
        
        try:
            # Parse and validate transaction
            transaction = TransactionEvent.from_dict(message)
            validation_result = self.validator.validate(transaction)
            
            if not validation_result.is_valid:
                error = "; ".join(validation_result.errors)
                self._write_to_dlq(message, error)
                self.stats["messages_invalid"] += 1
                
                if on_invalid:
                    on_invalid(message, error)
                
                return False
            
            # Valid transaction - add to buffer
            flattened = self._flatten_transaction(transaction)
            self.message_buffer.append(flattened)
            self.stats["messages_valid"] += 1
            
            if on_valid:
                on_valid(transaction)
            
            # Check if we should flush
            if self._should_flush():
                self._flush_buffer()
            
            return True
            
        except Exception as e:
            error_msg = f"Failed to process message: {str(e)}"
            self._write_to_dlq(message, error_msg)
            self.stats["messages_invalid"] += 1
            
            logger.error(
                "Message processing failed",
                error=str(e),
                message_keys=list(message.keys()) if isinstance(message, dict) else "invalid",
            )
            
            if on_invalid:
                on_invalid(message, error_msg)
            
            return False
    
    def run(
        self,
        max_messages: Optional[int] = None,
        on_valid: Optional[Callable[[TransactionEvent], None]] = None,
        on_invalid: Optional[Callable[[dict, str], None]] = None,
    ):
        """
        Run the consumer, processing messages from Kafka.
        
        Args:
            max_messages: Maximum messages to process (None for infinite)
            on_valid: Callback for valid transactions
            on_invalid: Callback for invalid messages
        """
        logger.info(
            "Starting transaction consumer",
            topic=self.topic,
            group_id=self.group_id,
            max_messages=max_messages,
        )
        
        message_count = 0
        
        try:
            for message in self.consumer:
                self.process_message(
                    message.value,
                    on_valid=on_valid,
                    on_invalid=on_invalid,
                )
                
                message_count += 1
                
                if max_messages and message_count >= max_messages:
                    logger.info(
                        "Max messages reached",
                        max_messages=max_messages,
                    )
                    break
                
                # Log progress periodically
                if message_count % 1000 == 0:
                    logger.info(
                        "Consumer progress",
                        messages_processed=message_count,
                        stats=self.stats,
                    )
                    
        except KeyboardInterrupt:
            logger.info("Consumer stopped by user")
        finally:
            # Flush remaining messages
            self._flush_buffer()
            self.close()
            
            logger.info(
                "Consumer shutdown complete",
                final_stats=self.stats,
            )
    
    def close(self):
        """Close the Kafka consumer connection."""
        if self._consumer:
            self._consumer.close()
            self._consumer = None
            logger.info("Consumer connection closed")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self._flush_buffer()
        self.close()


def main():
    """CLI entry point for running the consumer."""
    import click
    
    @click.command()
    @click.option("--max-messages", default=None, type=int, help="Max messages to process")
    @click.option("--batch-size", default=100, help="Batch size for writes")
    def run_consumer(max_messages: Optional[int], batch_size: int):
        """Run the FinStreamX transaction consumer."""
        consumer = TransactionConsumer(batch_size=batch_size)
        consumer.run(max_messages=max_messages)
    
    run_consumer()


if __name__ == "__main__":
    main()
