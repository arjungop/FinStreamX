"""
Data Warehouse Manager for FinStreamX.

Handles DuckDB operations including:
- Schema creation and management
- Data loading from gold layer
- Query execution
- Dimension management
"""

import json
from datetime import datetime, date
from decimal import Decimal
from pathlib import Path
from typing import Optional, Union
import duckdb
import pyarrow.parquet as pq
import structlog

from src.config import get_settings

logger = structlog.get_logger(__name__)


class WarehouseManager:
    """
    Manages DuckDB warehouse operations.
    
    Provides methods for:
    - Initializing schema
    - Loading dimensions
    - Loading facts from gold layer
    - Running analytics queries
    """
    
    def __init__(self, db_path: Optional[str] = None):
        """
        Initialize warehouse manager.
        
        Args:
            db_path: Path to DuckDB file (None for in-memory)
        """
        self.settings = get_settings()
        self.db_path = db_path or self.settings.database.db_path
        
        # Ensure parent directory exists
        if self.db_path != ":memory:":
            Path(self.db_path).parent.mkdir(parents=True, exist_ok=True)
        
        self._conn: Optional[duckdb.DuckDBPyConnection] = None
        
        logger.info("WarehouseManager initialized", db_path=self.db_path)
    
    @property
    def conn(self) -> duckdb.DuckDBPyConnection:
        """Lazy connection initialization."""
        if self._conn is None:
            self._conn = duckdb.connect(self.db_path)
        return self._conn
    
    def initialize_schema(self) -> bool:
        """
        Initialize warehouse schema from DDL file.
        
        Returns:
            True if successful
        """
        ddl_path = Path(__file__).parent / "ddl.sql"
        
        if not ddl_path.exists():
            logger.error("DDL file not found", path=str(ddl_path))
            return False
        
        try:
            with open(ddl_path, "r") as f:
                ddl_content = f.read()
            
            # Split and execute statements
            statements = [s.strip() for s in ddl_content.split(";") if s.strip()]
            
            for stmt in statements:
                # Skip comments-only statements
                if stmt.startswith("--") or stmt.startswith("/*"):
                    continue
                    
                try:
                    self.conn.execute(stmt)
                except Exception as e:
                    # Log but continue - some statements may fail on re-run
                    logger.debug("Statement execution note", error=str(e)[:100])
            
            logger.info("Schema initialized successfully")
            return True
            
        except Exception as e:
            logger.error("Failed to initialize schema", error=str(e))
            return False
    
    def populate_time_dimension(
        self,
        start_date: date = date(2020, 1, 1),
        end_date: date = date(2030, 12, 31),
    ) -> int:
        """
        Populate the time dimension table.
        
        Args:
            start_date: Start of date range
            end_date: End of date range
            
        Returns:
            Number of rows inserted
        """
        sql = """
        INSERT OR IGNORE INTO dim_time
        SELECT 
            CAST(strftime(d::DATE, '%Y%m%d') AS INTEGER) AS time_key,
            d::DATE AS date_value,
            EXTRACT(YEAR FROM d) AS year,
            EXTRACT(QUARTER FROM d) AS quarter,
            EXTRACT(MONTH FROM d) AS month,
            strftime(d::DATE, '%B') AS month_name,
            EXTRACT(WEEK FROM d) AS week_of_year,
            EXTRACT(DAY FROM d) AS day_of_month,
            EXTRACT(ISODOW FROM d) AS day_of_week,
            strftime(d::DATE, '%A') AS day_name,
            EXTRACT(ISODOW FROM d) >= 6 AS is_weekend,
            d::DATE = LAST_DAY(d::DATE) AS is_month_end,
            EXTRACT(MONTH FROM d) IN (3, 6, 9, 12) AND d::DATE = LAST_DAY(d::DATE) AS is_quarter_end,
            EXTRACT(YEAR FROM d) AS fiscal_year,
            EXTRACT(QUARTER FROM d) AS fiscal_quarter,
            strftime(d::DATE, '%Y-%m') AS year_month,
            strftime(d::DATE, '%Y') || '-Q' || EXTRACT(QUARTER FROM d) AS year_quarter
        FROM generate_series(
            ?::DATE, 
            ?::DATE, 
            INTERVAL '1 DAY'
        ) AS t(d)
        """
        
        try:
            self.conn.execute(sql, [start_date, end_date])
            count = self.conn.execute("SELECT COUNT(*) FROM dim_time").fetchone()[0]
            logger.info("Time dimension populated", row_count=count)
            return count
        except Exception as e:
            logger.error("Failed to populate time dimension", error=str(e))
            return 0
    
    def load_payment_methods(self) -> int:
        """
        Load payment method dimension.
        
        Returns:
            Number of rows inserted
        """
        payment_methods = [
            (1, "credit_card", "Credit Card", "card", "various", True, 0.029),
            (2, "debit_card", "Debit Card", "card", "various", True, 0.015),
            (3, "bank_transfer", "Bank Transfer", "transfer", "ach", False, 0.005),
            (4, "digital_wallet", "Digital Wallet", "wallet", "various", True, 0.025),
            (5, "crypto", "Cryptocurrency", "crypto", "blockchain", False, 0.01),
        ]
        
        try:
            self.conn.executemany(
                """
                INSERT OR IGNORE INTO dim_payment_method 
                (payment_method_key, payment_method_code, payment_method_name, 
                 payment_type, payment_network, is_instant, processing_fee_pct)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                payment_methods
            )
            count = self.conn.execute("SELECT COUNT(*) FROM dim_payment_method").fetchone()[0]
            logger.info("Payment methods loaded", row_count=count)
            return count
        except Exception as e:
            logger.error("Failed to load payment methods", error=str(e))
            return 0
    
    def load_reference_data(self) -> dict:
        """
        Load reference data (users, merchants) from JSON files.
        
        Returns:
            Dictionary with load counts
        """
        reference_path = self.settings.data_lake.reference_path
        results = {"users": 0, "merchants": 0}
        
        # Load users
        users_file = reference_path / "users.json"
        if users_file.exists():
            try:
                with open(users_file, "r") as f:
                    users = json.load(f)
                
                for i, user in enumerate(users, 1):
                    self.conn.execute(
                        """
                        INSERT OR REPLACE INTO dim_users 
                        (user_key, user_id, user_segment, risk_tier, kyc_verified)
                        VALUES (?, ?, ?, ?, ?)
                        """,
                        [
                            i,
                            user["user_id"],
                            user.get("segment", "standard"),
                            user.get("risk_tier", "low"),
                            user.get("kyc_verified", False),
                        ]
                    )
                
                results["users"] = len(users)
                logger.info("Users loaded", count=len(users))
            except Exception as e:
                logger.error("Failed to load users", error=str(e))
        
        # Load merchants
        merchants_file = reference_path / "merchants.json"
        if merchants_file.exists():
            try:
                with open(merchants_file, "r") as f:
                    merchants = json.load(f)
                
                for i, merchant in enumerate(merchants, 1):
                    self.conn.execute(
                        """
                        INSERT OR REPLACE INTO dim_merchants 
                        (merchant_key, merchant_id, merchant_name, merchant_category, 
                         business_type, risk_tier, is_verified)
                        VALUES (?, ?, ?, ?, ?, ?, ?)
                        """,
                        [
                            i,
                            merchant["merchant_id"],
                            merchant.get("name", ""),
                            merchant["category"],
                            merchant.get("business_type", "hybrid"),
                            merchant.get("risk_tier", "low"),
                            merchant.get("is_verified", True),
                        ]
                    )
                
                results["merchants"] = len(merchants)
                logger.info("Merchants loaded", count=len(merchants))
            except Exception as e:
                logger.error("Failed to load merchants", error=str(e))
        
        return results
    
    def load_facts_from_gold(
        self,
        partition_date: Optional[str] = None,
    ) -> int:
        """
        Load fact data from gold layer parquet files.
        
        Args:
            partition_date: Specific partition to load
            
        Returns:
            Number of facts loaded
        """
        gold_path = self.settings.data_lake.analytics_path
        
        # For this example, we'll load from daily_transaction_summary
        summary_path = gold_path / "daily_transaction_summary"
        
        if not summary_path.exists():
            logger.warning("Gold summary path does not exist")
            return 0
        
        total_loaded = 0
        
        for partition_dir in summary_path.iterdir():
            if not partition_dir.is_dir():
                continue
            
            if partition_date and f"partition_date={partition_date}" not in partition_dir.name:
                continue
            
            for parquet_file in partition_dir.glob("*.parquet"):
                try:
                    # Read parquet directly with DuckDB
                    query = f"""
                    INSERT INTO fact_daily_aggregates
                    SELECT 
                        row_number() OVER () AS aggregate_key,
                        CAST(strftime(date::DATE, '%Y%m%d') AS INTEGER) AS time_key,
                        NULL AS merchant_category,
                        NULL AS payment_method,
                        NULL AS country_code,
                        NULL AS transaction_type,
                        transaction_count,
                        unique_users,
                        unique_merchants,
                        total_volume_usd AS total_amount_usd,
                        avg_transaction_usd AS avg_amount_usd,
                        0 AS min_amount_usd,
                        0 AS max_amount_usd,
                        0 AS total_fees_usd,
                        flagged_transactions AS flagged_count,
                        fraud_rate,
                        avg_risk_score,
                        CURRENT_TIMESTAMP AS loaded_at
                    FROM read_parquet('{parquet_file}')
                    """
                    
                    self.conn.execute(query)
                    
                    # Get count of loaded rows
                    table = pq.read_table(parquet_file)
                    total_loaded += len(table)
                    
                    logger.info(
                        "Loaded facts from gold",
                        file=str(parquet_file),
                        rows=len(table),
                    )
                    
                except Exception as e:
                    logger.error(
                        "Failed to load from gold file",
                        file=str(parquet_file),
                        error=str(e),
                    )
        
        return total_loaded
    
    def execute_query(
        self,
        query: str,
        params: Optional[list] = None,
    ) -> list[dict]:
        """
        Execute a query and return results as list of dicts.
        
        Args:
            query: SQL query
            params: Query parameters
            
        Returns:
            List of result dictionaries
        """
        try:
            if params:
                result = self.conn.execute(query, params)
            else:
                result = self.conn.execute(query)
            
            columns = [desc[0] for desc in result.description]
            rows = result.fetchall()
            
            return [dict(zip(columns, row)) for row in rows]
            
        except Exception as e:
            logger.error("Query execution failed", error=str(e), query=query[:200])
            raise
    
    def get_kpi_summary(self) -> dict:
        """
        Get KPI summary for executive dashboard.
        
        Returns:
            Dictionary of KPIs
        """
        query = """
        SELECT 
            COALESCE(SUM(transaction_count), 0) AS total_transactions,
            COALESCE(SUM(total_amount_usd), 0) AS total_volume_usd,
            COALESCE(AVG(avg_amount_usd), 0) AS avg_transaction_usd,
            COALESCE(SUM(unique_users), 0) AS total_users,
            COALESCE(SUM(unique_merchants), 0) AS total_merchants,
            COALESCE(SUM(flagged_count), 0) AS flagged_transactions,
            COALESCE(AVG(fraud_rate), 0) AS avg_fraud_rate,
            COALESCE(AVG(avg_risk_score), 0) AS avg_risk_score
        FROM fact_daily_aggregates
        """
        
        results = self.execute_query(query)
        return results[0] if results else {}
    
    def close(self):
        """Close database connection."""
        if self._conn:
            self._conn.close()
            self._conn = None
            logger.info("Warehouse connection closed")
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close()


def main():
    """CLI entry point for warehouse management."""
    import click
    
    @click.group()
    def cli():
        """FinStreamX Warehouse Management CLI."""
        pass
    
    @cli.command()
    def init():
        """Initialize warehouse schema."""
        with WarehouseManager() as wh:
            if wh.initialize_schema():
                click.echo("Schema initialized successfully")
                
                # Populate dimensions
                wh.populate_time_dimension()
                wh.load_payment_methods()
                wh.load_reference_data()
                
                click.echo("Dimensions populated")
            else:
                click.echo("Failed to initialize schema", err=True)
    
    @cli.command()
    @click.option("--partition-date", help="Specific partition to load")
    def load(partition_date: Optional[str]):
        """Load data from gold layer."""
        with WarehouseManager() as wh:
            count = wh.load_facts_from_gold(partition_date)
            click.echo(f"Loaded {count} fact records")
    
    @cli.command()
    def kpis():
        """Display KPI summary."""
        with WarehouseManager() as wh:
            kpis = wh.get_kpi_summary()
            click.echo("KPI Summary:")
            for key, value in kpis.items():
                click.echo(f"  {key}: {value}")
    
    cli()


if __name__ == "__main__":
    main()
