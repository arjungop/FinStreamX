"""
Silver to Gold transformation layer.

Transforms clean transaction data from the silver (clean) zone to the
gold (analytics) zone with aggregations and business metrics:
- Daily transaction summaries
- Merchant performance metrics
- User activity analytics
- Fraud pattern analysis
- Geographic distribution
"""

from datetime import datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Optional
import pyarrow as pa
import pyarrow.parquet as pq
import pyarrow.compute as pc
import structlog

from src.config import get_settings

logger = structlog.get_logger(__name__)


class SilverToGoldTransformer:
    """
    Transforms clean (silver) data to analytics-ready (gold) format.
    
    Produces multiple aggregated datasets:
    - daily_transaction_summary: Daily aggregates by various dimensions
    - merchant_metrics: Per-merchant performance analysis
    - user_activity: Per-user behavior patterns
    - fraud_analysis: Fraud pattern aggregations
    - geographic_distribution: Regional transaction patterns
    """
    
    def __init__(self):
        """Initialize the transformer."""
        self.settings = get_settings()
        self.silver_path = self.settings.data_lake.clean_path
        self.gold_path = self.settings.data_lake.analytics_path
        
        self.stats = {
            "files_processed": 0,
            "records_read": 0,
            "aggregations_created": 0,
        }
        
        logger.info(
            "SilverToGoldTransformer initialized",
            silver_path=str(self.silver_path),
            gold_path=str(self.gold_path),
        )
    
    def _read_silver_data(
        self,
        partition_date: Optional[str] = None,
    ) -> Optional[pa.Table]:
        """
        Read silver parquet files.
        
        Args:
            partition_date: Specific partition to process
            
        Returns:
            Combined PyArrow table or None
        """
        transactions_path = self.silver_path / "transactions"
        
        if not transactions_path.exists():
            logger.warning("Silver transactions path does not exist")
            return None
        
        tables = []
        
        for partition_dir in transactions_path.iterdir():
            if not partition_dir.is_dir():
                continue
            
            if partition_date and f"partition_date={partition_date}" not in partition_dir.name:
                continue
            
            for parquet_file in partition_dir.glob("*.parquet"):
                try:
                    table = pq.read_table(parquet_file)
                    tables.append(table)
                    self.stats["files_processed"] += 1
                    self.stats["records_read"] += len(table)
                except Exception as e:
                    logger.error(
                        "Failed to read silver file",
                        file=str(parquet_file),
                        error=str(e),
                    )
        
        if not tables:
            return None
        
        return pa.concat_tables(tables)
    
    def _create_daily_summary(self, df) -> pa.Table:
        """
        Create daily transaction summary aggregations.
        
        Metrics per day:
        - Total transactions
        - Total volume (USD)
        - Average transaction value
        - Unique users
        - Unique merchants
        - Fraud rate
        """
        # Group by date
        summary = df.groupby("partition_date").agg({
            "transaction_id": "count",
            "amount_usd": ["sum", "mean", "std", "min", "max"],
            "user_id": "nunique",
            "merchant_id": "nunique",
            "is_flagged": "sum",
            "risk_score": "mean",
            "data_quality_score": "mean",
        }).reset_index()
        
        # Flatten column names
        summary.columns = [
            "date",
            "transaction_count",
            "total_volume_usd",
            "avg_transaction_usd",
            "std_transaction_usd",
            "min_transaction_usd",
            "max_transaction_usd",
            "unique_users",
            "unique_merchants",
            "flagged_transactions",
            "avg_risk_score",
            "avg_quality_score",
        ]
        
        # Calculate fraud rate
        summary["fraud_rate"] = (
            summary["flagged_transactions"] / summary["transaction_count"] * 100
        ).round(4)
        
        # Add metadata
        summary["created_at"] = datetime.utcnow()
        
        return pa.Table.from_pandas(summary)
    
    def _create_merchant_metrics(self, df) -> pa.Table:
        """
        Create per-merchant performance metrics.
        
        Metrics per merchant:
        - Transaction count
        - Total revenue
        - Average transaction
        - Customer count
        - Fraud rate
        - Most common payment method
        """
        merchant_summary = df.groupby(["merchant_id", "merchant_category", "merchant_name"]).agg({
            "transaction_id": "count",
            "amount_usd": ["sum", "mean"],
            "user_id": "nunique",
            "is_flagged": "sum",
            "risk_score": "mean",
        }).reset_index()
        
        merchant_summary.columns = [
            "merchant_id",
            "merchant_category",
            "merchant_name",
            "transaction_count",
            "total_revenue_usd",
            "avg_transaction_usd",
            "unique_customers",
            "flagged_transactions",
            "avg_risk_score",
        ]
        
        # Calculate fraud rate
        merchant_summary["fraud_rate"] = (
            merchant_summary["flagged_transactions"] / 
            merchant_summary["transaction_count"] * 100
        ).round(4)
        
        # Calculate revenue per customer
        merchant_summary["revenue_per_customer"] = (
            merchant_summary["total_revenue_usd"] / 
            merchant_summary["unique_customers"]
        ).round(2)
        
        merchant_summary["partition_date"] = df["partition_date"].max()
        merchant_summary["created_at"] = datetime.utcnow()
        
        return pa.Table.from_pandas(merchant_summary)
    
    def _create_user_activity(self, df) -> pa.Table:
        """
        Create per-user activity analytics.
        
        Metrics per user:
        - Transaction frequency
        - Total spend
        - Average transaction
        - Preferred merchant categories
        - Preferred payment methods
        - Risk profile
        """
        user_summary = df.groupby("user_id").agg({
            "transaction_id": "count",
            "amount_usd": ["sum", "mean", "std"],
            "merchant_id": "nunique",
            "is_flagged": "sum",
            "risk_score": "mean",
            "merchant_category": lambda x: x.mode().iloc[0] if len(x.mode()) > 0 else "unknown",
            "payment_method": lambda x: x.mode().iloc[0] if len(x.mode()) > 0 else "unknown",
        }).reset_index()
        
        user_summary.columns = [
            "user_id",
            "transaction_count",
            "total_spend_usd",
            "avg_transaction_usd",
            "std_transaction_usd",
            "unique_merchants",
            "flagged_transactions",
            "avg_risk_score",
            "preferred_category",
            "preferred_payment_method",
        ]
        
        # Calculate activity score (simple heuristic)
        user_summary["activity_score"] = (
            (user_summary["transaction_count"] * 0.3) +
            (user_summary["unique_merchants"] * 0.2) +
            (user_summary["total_spend_usd"] / 100 * 0.5)
        ).round(2).clip(0, 100)
        
        # Risk category
        user_summary["risk_category"] = user_summary["avg_risk_score"].apply(
            lambda x: "high" if x >= 70 else ("medium" if x >= 40 else "low")
        )
        
        user_summary["partition_date"] = df["partition_date"].max()
        user_summary["created_at"] = datetime.utcnow()
        
        return pa.Table.from_pandas(user_summary)
    
    def _create_fraud_analysis(self, df) -> pa.Table:
        """
        Create fraud pattern analysis.
        
        Aggregates:
        - Fraud by category
        - Fraud by payment method
        - Fraud by time of day
        - Common fraud indicators
        """
        # Filter to flagged transactions
        fraud_df = df[df["is_flagged"] == True].copy()
        
        if len(fraud_df) == 0:
            # Return empty table with correct schema
            return pa.Table.from_pylist([])
        
        # By category
        by_category = fraud_df.groupby("merchant_category").agg({
            "transaction_id": "count",
            "amount_usd": "sum",
            "risk_score": "mean",
        }).reset_index()
        by_category.columns = ["merchant_category", "fraud_count", "fraud_volume_usd", "avg_risk_score"]
        by_category["dimension"] = "merchant_category"
        by_category["dimension_value"] = by_category["merchant_category"]
        
        # By payment method
        by_payment = fraud_df.groupby("payment_method").agg({
            "transaction_id": "count",
            "amount_usd": "sum",
            "risk_score": "mean",
        }).reset_index()
        by_payment.columns = ["payment_method", "fraud_count", "fraud_volume_usd", "avg_risk_score"]
        by_payment["dimension"] = "payment_method"
        by_payment["dimension_value"] = by_payment["payment_method"]
        
        # By country
        by_country = fraud_df.groupby("location_country").agg({
            "transaction_id": "count",
            "amount_usd": "sum",
            "risk_score": "mean",
        }).reset_index()
        by_country.columns = ["location_country", "fraud_count", "fraud_volume_usd", "avg_risk_score"]
        by_country["dimension"] = "country"
        by_country["dimension_value"] = by_country["location_country"]
        
        # Combine
        import pandas as pd
        combined = pd.concat([
            by_category[["dimension", "dimension_value", "fraud_count", "fraud_volume_usd", "avg_risk_score"]],
            by_payment[["dimension", "dimension_value", "fraud_count", "fraud_volume_usd", "avg_risk_score"]],
            by_country[["dimension", "dimension_value", "fraud_count", "fraud_volume_usd", "avg_risk_score"]],
        ], ignore_index=True)
        
        combined["partition_date"] = df["partition_date"].max()
        combined["created_at"] = datetime.utcnow()
        
        return pa.Table.from_pandas(combined)
    
    def _create_geographic_distribution(self, df) -> pa.Table:
        """
        Create geographic distribution analysis.
        
        Metrics by region:
        - Transaction count
        - Volume
        - Average transaction
        - Active users
        - Top merchants
        """
        geo_summary = df.groupby(["location_country", "location_region", "location_city"]).agg({
            "transaction_id": "count",
            "amount_usd": ["sum", "mean"],
            "user_id": "nunique",
            "merchant_id": "nunique",
            "is_flagged": "sum",
        }).reset_index()
        
        geo_summary.columns = [
            "country",
            "region",
            "city",
            "transaction_count",
            "total_volume_usd",
            "avg_transaction_usd",
            "unique_users",
            "unique_merchants",
            "flagged_transactions",
        ]
        
        geo_summary["fraud_rate"] = (
            geo_summary["flagged_transactions"] / 
            geo_summary["transaction_count"] * 100
        ).round(4)
        
        geo_summary["partition_date"] = df["partition_date"].max()
        geo_summary["created_at"] = datetime.utcnow()
        
        return pa.Table.from_pandas(geo_summary)
    
    def _create_hourly_patterns(self, df) -> pa.Table:
        """
        Create hourly transaction patterns.
        
        Useful for identifying peak hours and anomalies.
        """
        df = df.copy()
        df["hour"] = df["event_timestamp"].dt.hour
        
        hourly = df.groupby(["partition_date", "hour"]).agg({
            "transaction_id": "count",
            "amount_usd": ["sum", "mean"],
            "is_flagged": "sum",
        }).reset_index()
        
        hourly.columns = [
            "partition_date",
            "hour",
            "transaction_count",
            "total_volume_usd",
            "avg_transaction_usd",
            "flagged_transactions",
        ]
        
        hourly["created_at"] = datetime.utcnow()
        
        return pa.Table.from_pandas(hourly)
    
    def _write_gold_table(
        self,
        table: pa.Table,
        table_name: str,
        partition_date: str,
    ) -> Path:
        """Write a gold table to parquet."""
        output_dir = self.gold_path / table_name / f"partition_date={partition_date}"
        output_dir.mkdir(parents=True, exist_ok=True)
        
        timestamp = datetime.utcnow().strftime("%Y%m%d_%H%M%S_%f")
        output_file = output_dir / f"{table_name}_{timestamp}.parquet"
        
        pq.write_table(table, output_file, compression="snappy")
        
        logger.info(
            "Gold table written",
            table_name=table_name,
            file=str(output_file),
            records=len(table),
        )
        
        self.stats["aggregations_created"] += 1
        
        return output_file
    
    def transform(
        self,
        partition_date: Optional[str] = None,
    ) -> dict[str, Path]:
        """
        Execute silver to gold transformation.
        
        Args:
            partition_date: Specific partition to process
            
        Returns:
            Dictionary of table name to output file path
        """
        logger.info(
            "Starting silver to gold transformation",
            partition_date=partition_date,
        )
        
        # Read silver data
        table = self._read_silver_data(partition_date)
        
        if table is None or len(table) == 0:
            logger.warning("No silver data found to process")
            return {}
        
        # Convert to pandas for aggregations
        df = table.to_pandas()
        
        # Ensure datetime types
        if "event_timestamp" in df.columns:
            df["event_timestamp"] = df["event_timestamp"].dt.tz_localize(None)
        
        output_date = partition_date or datetime.utcnow().strftime("%Y-%m-%d")
        outputs = {}
        
        # Create all aggregations
        try:
            # Daily summary
            daily_summary = self._create_daily_summary(df)
            outputs["daily_transaction_summary"] = self._write_gold_table(
                daily_summary, "daily_transaction_summary", output_date
            )
            
            # Merchant metrics
            merchant_metrics = self._create_merchant_metrics(df)
            outputs["merchant_metrics"] = self._write_gold_table(
                merchant_metrics, "merchant_metrics", output_date
            )
            
            # User activity
            user_activity = self._create_user_activity(df)
            outputs["user_activity"] = self._write_gold_table(
                user_activity, "user_activity", output_date
            )
            
            # Fraud analysis
            fraud_analysis = self._create_fraud_analysis(df)
            if len(fraud_analysis) > 0:
                outputs["fraud_analysis"] = self._write_gold_table(
                    fraud_analysis, "fraud_analysis", output_date
                )
            
            # Geographic distribution
            geo_distribution = self._create_geographic_distribution(df)
            outputs["geographic_distribution"] = self._write_gold_table(
                geo_distribution, "geographic_distribution", output_date
            )
            
            # Hourly patterns
            hourly_patterns = self._create_hourly_patterns(df)
            outputs["hourly_patterns"] = self._write_gold_table(
                hourly_patterns, "hourly_patterns", output_date
            )
            
        except Exception as e:
            logger.error(
                "Error during silver to gold transformation",
                error=str(e),
            )
            raise
        
        logger.info(
            "Silver to gold transformation complete",
            outputs=list(outputs.keys()),
            stats=self.stats,
        )
        
        return outputs
    
    def get_stats(self) -> dict:
        """Get transformation statistics."""
        return self.stats.copy()


def main():
    """CLI entry point for silver to gold transformation."""
    import click
    
    @click.command()
    @click.option("--partition-date", default=None, help="Specific partition date to process")
    def run_transformation(partition_date: Optional[str]):
        """Run silver to gold transformation."""
        transformer = SilverToGoldTransformer()
        outputs = transformer.transform(partition_date=partition_date)
        
        if outputs:
            click.echo("Transformation complete. Outputs:")
            for name, path in outputs.items():
                click.echo(f"  - {name}: {path}")
            click.echo(f"Stats: {transformer.get_stats()}")
        else:
            click.echo("No data processed")
    
    run_transformation()


if __name__ == "__main__":
    main()
