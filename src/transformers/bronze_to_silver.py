"""
Bronze to Silver transformation layer.

Transforms raw transaction data from the bronze (raw) zone to the
silver (clean) zone with the following operations:
- Deduplication across partitions
- Data type standardization
- Quality score calculation
- Null handling and default values
- Schema enforcement
"""

import json
from datetime import datetime
from decimal import Decimal
from pathlib import Path
from typing import Optional
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
import structlog

from src.config import get_settings

logger = structlog.get_logger(__name__)


class BronzeToSilverTransformer:
    """
    Transforms raw (bronze) transaction data to clean (silver) format.
    
    The silver layer contains:
    - Deduplicated records
    - Standardized data types
    - Validated and cleaned values
    - Data quality scores
    """
    
    # Schema for silver layer
    SILVER_SCHEMA = pa.schema([
        # Core identifiers
        ("transaction_id", pa.string()),
        ("user_id", pa.string()),
        ("merchant_id", pa.string()),
        
        # Financials (standardized)
        ("amount", pa.decimal128(18, 2)),
        ("amount_usd", pa.decimal128(18, 2)),  # Normalized to USD
        ("currency", pa.string()),
        
        # Transaction classification
        ("transaction_type", pa.string()),
        ("payment_method", pa.string()),
        ("status", pa.string()),
        
        # Timestamps (standardized to UTC)
        ("event_timestamp", pa.timestamp("us", tz="UTC")),
        ("processed_timestamp", pa.timestamp("us", tz="UTC")),
        
        # Merchant details
        ("merchant_category", pa.string()),
        ("merchant_name", pa.string()),
        
        # Location (flattened and cleaned)
        ("location_latitude", pa.float64()),
        ("location_longitude", pa.float64()),
        ("location_city", pa.string()),
        ("location_country", pa.string()),
        ("location_region", pa.string()),
        
        # Device
        ("device_id", pa.string()),
        ("device_type", pa.string()),
        ("ip_address", pa.string()),
        
        # Risk
        ("risk_score", pa.float64()),
        ("is_flagged", pa.bool_()),
        ("fraud_indicators", pa.list_(pa.string())),  # Parsed from JSON
        
        # References
        ("reference_id", pa.string()),
        ("description", pa.string()),
        
        # Data quality metadata
        ("data_quality_score", pa.float64()),
        ("quality_issues", pa.list_(pa.string())),
        
        # Lineage
        ("source_file", pa.string()),
        ("ingestion_timestamp", pa.timestamp("us", tz="UTC")),
        ("transformation_timestamp", pa.timestamp("us", tz="UTC")),
        ("partition_date", pa.string()),
    ])
    
    # Exchange rates for USD normalization (simplified)
    EXCHANGE_RATES_TO_USD = {
        "USD": 1.0,
        "EUR": 1.10,
        "GBP": 1.27,
        "INR": 0.012,
        "JPY": 0.0067,
        "CAD": 0.74,
        "AUD": 0.65,
    }
    
    def __init__(self):
        """Initialize the transformer."""
        self.settings = get_settings()
        self.bronze_path = self.settings.data_lake.raw_path
        self.silver_path = self.settings.data_lake.clean_path
        
        # Tracking
        self.stats = {
            "files_processed": 0,
            "records_read": 0,
            "records_written": 0,
            "duplicates_removed": 0,
            "quality_issues_found": 0,
        }
        
        logger.info(
            "BronzeToSilverTransformer initialized",
            bronze_path=str(self.bronze_path),
            silver_path=str(self.silver_path),
        )
    
    def _convert_to_usd(self, amount: float, currency: str) -> float:
        """Convert amount to USD for normalization."""
        rate = self.EXCHANGE_RATES_TO_USD.get(currency, 1.0)
        return round(amount * rate, 2)
    
    def _calculate_quality_score(self, row: dict) -> tuple[float, list[str]]:
        """
        Calculate data quality score for a record.
        
        Returns:
            Tuple of (quality_score 0-100, list of issues)
        """
        score = 100.0
        issues = []
        
        # Check for missing critical fields
        critical_fields = ["user_id", "merchant_id", "amount", "transaction_id"]
        for field in critical_fields:
            if not row.get(field):
                score -= 20
                issues.append(f"missing_{field}")
        
        # Check for valid location
        lat = row.get("location_latitude")
        lon = row.get("location_longitude")
        if lat is None or lon is None:
            score -= 5
            issues.append("missing_location")
        elif not (-90 <= lat <= 90) or not (-180 <= lon <= 180):
            score -= 10
            issues.append("invalid_coordinates")
        
        # Check for device info
        if not row.get("device_id"):
            score -= 5
            issues.append("missing_device_id")
        
        # Check for valid timestamps
        if not row.get("event_timestamp"):
            score -= 15
            issues.append("missing_event_timestamp")
        
        # Check amount validity
        try:
            amount = float(row.get("amount", 0))
            if amount <= 0:
                score -= 10
                issues.append("invalid_amount")
        except (TypeError, ValueError):
            score -= 15
            issues.append("unparseable_amount")
        
        return max(0, score), issues
    
    def _parse_fraud_indicators(self, indicators_str: str) -> list[str]:
        """Parse fraud indicators from JSON string."""
        if not indicators_str:
            return []
        try:
            indicators = json.loads(indicators_str)
            return indicators if isinstance(indicators, list) else []
        except (json.JSONDecodeError, TypeError):
            return []
    
    def _transform_record(self, row: dict, source_file: str) -> dict:
        """Transform a single record from bronze to silver format."""
        now = datetime.utcnow()
        
        # Calculate quality metrics
        quality_score, quality_issues = self._calculate_quality_score(row)
        
        if quality_issues:
            self.stats["quality_issues_found"] += len(quality_issues)
        
        # Parse and normalize amount
        try:
            amount = float(row.get("amount", 0))
        except (TypeError, ValueError):
            amount = 0.0
        
        currency = row.get("currency", "USD")
        amount_usd = self._convert_to_usd(amount, currency)
        
        # Parse timestamps
        event_ts = row.get("event_timestamp")
        if isinstance(event_ts, str):
            try:
                event_ts = datetime.fromisoformat(event_ts.replace("Z", "+00:00"))
            except ValueError:
                event_ts = now
        
        processed_ts = row.get("processed_timestamp")
        if processed_ts and isinstance(processed_ts, str):
            try:
                processed_ts = datetime.fromisoformat(processed_ts.replace("Z", "+00:00"))
            except ValueError:
                processed_ts = None
        
        ingestion_ts = row.get("ingestion_timestamp")
        if isinstance(ingestion_ts, str):
            try:
                ingestion_ts = datetime.fromisoformat(ingestion_ts.replace("Z", "+00:00"))
            except ValueError:
                ingestion_ts = now
        
        return {
            # Core identifiers
            "transaction_id": row.get("transaction_id", ""),
            "user_id": row.get("user_id", ""),
            "merchant_id": row.get("merchant_id", ""),
            
            # Financials
            "amount": Decimal(str(amount)),
            "amount_usd": Decimal(str(amount_usd)),
            "currency": currency,
            
            # Classification
            "transaction_type": row.get("transaction_type", "unknown"),
            "payment_method": row.get("payment_method", "unknown"),
            "status": row.get("status", "unknown"),
            
            # Timestamps
            "event_timestamp": event_ts,
            "processed_timestamp": processed_ts,
            
            # Merchant
            "merchant_category": row.get("merchant_category", "unknown"),
            "merchant_name": row.get("merchant_name", ""),
            
            # Location
            "location_latitude": row.get("location_latitude"),
            "location_longitude": row.get("location_longitude"),
            "location_city": row.get("location_city", ""),
            "location_country": row.get("location_country", ""),
            "location_region": row.get("location_region", ""),
            
            # Device
            "device_id": row.get("device_id", ""),
            "device_type": row.get("device_type", ""),
            "ip_address": row.get("ip_address", ""),
            
            # Risk
            "risk_score": row.get("risk_score"),
            "is_flagged": row.get("is_flagged", False),
            "fraud_indicators": self._parse_fraud_indicators(row.get("fraud_indicators", "[]")),
            
            # References
            "reference_id": row.get("reference_id", ""),
            "description": row.get("description", ""),
            
            # Quality
            "data_quality_score": quality_score,
            "quality_issues": quality_issues,
            
            # Lineage
            "source_file": source_file,
            "ingestion_timestamp": ingestion_ts,
            "transformation_timestamp": now,
            "partition_date": row.get("partition_date", now.strftime("%Y-%m-%d")),
        }
    
    def _read_bronze_files(self, partition_date: Optional[str] = None) -> list[tuple[Path, pa.Table]]:
        """
        Read all bronze parquet files.
        
        Args:
            partition_date: Optional specific partition to process
            
        Returns:
            List of (filepath, table) tuples
        """
        transactions_path = self.bronze_path / "transactions"
        
        if not transactions_path.exists():
            logger.warning("Bronze transactions path does not exist", path=str(transactions_path))
            return []
        
        files = []
        
        # Find partition directories
        for partition_dir in transactions_path.iterdir():
            if not partition_dir.is_dir():
                continue
            
            # Filter by date if specified
            if partition_date and f"partition_date={partition_date}" not in partition_dir.name:
                continue
            
            # Read parquet files in partition
            for parquet_file in partition_dir.glob("*.parquet"):
                try:
                    table = pq.read_table(parquet_file)
                    files.append((parquet_file, table))
                    self.stats["files_processed"] += 1
                    self.stats["records_read"] += len(table)
                    
                    logger.info(
                        "Read bronze file",
                        file=str(parquet_file),
                        records=len(table),
                    )
                except Exception as e:
                    logger.error(
                        "Failed to read bronze file",
                        file=str(parquet_file),
                        error=str(e),
                    )
        
        return files
    
    def _deduplicate(self, table: pa.Table) -> pa.Table:
        """
        Remove duplicate transactions based on transaction_id.
        
        Args:
            table: Input table
            
        Returns:
            Deduplicated table
        """
        original_count = len(table)
        
        # Group by transaction_id and take first occurrence
        df = table.to_pandas()
        df_deduped = df.drop_duplicates(subset=["transaction_id"], keep="first")
        
        duplicates_removed = original_count - len(df_deduped)
        self.stats["duplicates_removed"] += duplicates_removed
        
        if duplicates_removed > 0:
            logger.info(
                "Removed duplicates",
                original_count=original_count,
                final_count=len(df_deduped),
                duplicates_removed=duplicates_removed,
            )
        
        return pa.Table.from_pandas(df_deduped)
    
    def transform(
        self,
        partition_date: Optional[str] = None,
        output_partition: Optional[str] = None,
    ) -> Path:
        """
        Execute bronze to silver transformation.
        
        Args:
            partition_date: Specific partition to process (None for all)
            output_partition: Output partition date (defaults to today)
            
        Returns:
            Path to output file
        """
        logger.info(
            "Starting bronze to silver transformation",
            partition_date=partition_date,
        )
        
        # Read bronze files
        bronze_files = self._read_bronze_files(partition_date)
        
        if not bronze_files:
            logger.warning("No bronze files found to process")
            return Path()
        
        # Transform all records
        all_records = []
        for filepath, table in bronze_files:
            for row in table.to_pylist():
                transformed = self._transform_record(row, str(filepath))
                all_records.append(transformed)
        
        if not all_records:
            logger.warning("No records to transform")
            return Path()
        
        # Create table and deduplicate
        silver_table = pa.Table.from_pylist(all_records)
        silver_table = self._deduplicate(silver_table)
        
        # Write to silver zone
        output_date = output_partition or datetime.utcnow().strftime("%Y-%m-%d")
        output_dir = self.silver_path / "transactions" / f"partition_date={output_date}"
        output_dir.mkdir(parents=True, exist_ok=True)
        
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S_%f")
        output_file = output_dir / f"transactions_{timestamp}.parquet"
        
        pq.write_table(
            silver_table,
            output_file,
            compression="snappy",
        )
        
        self.stats["records_written"] = len(silver_table)
        
        logger.info(
            "Bronze to silver transformation complete",
            output_file=str(output_file),
            stats=self.stats,
        )
        
        return output_file
    
    def get_stats(self) -> dict:
        """Get transformation statistics."""
        return self.stats.copy()
    
    def reset_stats(self):
        """Reset transformation statistics."""
        for key in self.stats:
            self.stats[key] = 0


def main():
    """CLI entry point for bronze to silver transformation."""
    import click
    
    @click.command()
    @click.option("--partition-date", default=None, help="Specific partition date to process")
    def run_transformation(partition_date: Optional[str]):
        """Run bronze to silver transformation."""
        transformer = BronzeToSilverTransformer()
        output_file = transformer.transform(partition_date=partition_date)
        
        if output_file:
            click.echo(f"Transformation complete. Output: {output_file}")
            click.echo(f"Stats: {transformer.get_stats()}")
        else:
            click.echo("No data processed")
    
    run_transformation()


if __name__ == "__main__":
    main()
