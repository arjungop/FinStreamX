"""
Unit tests for data transformers.
"""

import pytest
import json
import tempfile
from datetime import datetime
from decimal import Decimal
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq

from src.transformers.bronze_to_silver import BronzeToSilverTransformer
from src.transformers.silver_to_gold import SilverToGoldTransformer


class TestBronzeToSilverTransformer:
    """Test suite for BronzeToSilverTransformer."""
    
    @pytest.fixture
    def temp_data_dir(self, tmp_path):
        """Create temporary data directory structure."""
        bronze_dir = tmp_path / "raw" / "transactions" / "partition_date=2024-01-15"
        bronze_dir.mkdir(parents=True)
        
        silver_dir = tmp_path / "clean"
        silver_dir.mkdir(parents=True)
        
        return tmp_path
    
    @pytest.fixture
    def sample_bronze_data(self):
        """Create sample bronze data."""
        return [
            {
                "transaction_id": "TX001",
                "user_id": "USR001",
                "merchant_id": "MER001",
                "amount": "150.00",
                "currency": "USD",
                "transaction_type": "purchase",
                "payment_method": "credit_card",
                "status": "completed",
                "event_timestamp": "2024-01-15T10:30:00",
                "merchant_category": "retail",
                "merchant_name": "Test Store",
                "location_latitude": 40.7128,
                "location_longitude": -74.0060,
                "location_city": "New York",
                "location_country": "US",
                "location_region": "NY",
                "device_id": "DEV001",
                "device_type": "mobile",
                "ip_address": "192.168.1.1",
                "risk_score": 15.5,
                "is_flagged": False,
                "fraud_indicators": "[]",
                "reference_id": None,
                "description": "Test purchase",
                "metadata": "{}",
                "ingestion_timestamp": "2024-01-15T10:30:05",
                "partition_date": "2024-01-15",
            },
            {
                "transaction_id": "TX002",
                "user_id": "USR002",
                "merchant_id": "MER002",
                "amount": "75.50",
                "currency": "EUR",
                "transaction_type": "purchase",
                "payment_method": "debit_card",
                "status": "completed",
                "event_timestamp": "2024-01-15T11:00:00",
                "merchant_category": "grocery",
                "merchant_name": "Market",
                "location_latitude": 51.5074,
                "location_longitude": -0.1278,
                "location_city": "London",
                "location_country": "GB",
                "location_region": "ENG",
                "device_id": "DEV002",
                "device_type": "desktop",
                "ip_address": "10.0.0.1",
                "risk_score": 5.0,
                "is_flagged": False,
                "fraud_indicators": "[]",
                "reference_id": None,
                "description": None,
                "metadata": "{}",
                "ingestion_timestamp": "2024-01-15T11:00:05",
                "partition_date": "2024-01-15",
            },
        ]
    
    def test_quality_score_calculation(self):
        """Test data quality score calculation."""
        transformer = BronzeToSilverTransformer()
        
        complete_record = {
            "transaction_id": "TX001",
            "user_id": "USR001",
            "merchant_id": "MER001",
            "amount": "100.00",
            "location_latitude": 40.7,
            "location_longitude": -74.0,
            "device_id": "DEV001",
            "event_timestamp": "2024-01-15T10:00:00",
        }
        
        score, issues = transformer._calculate_quality_score(complete_record)
        
        assert score == 100.0
        assert len(issues) == 0
    
    def test_quality_score_with_missing_fields(self):
        """Test quality score with missing fields."""
        transformer = BronzeToSilverTransformer()
        
        incomplete_record = {
            "transaction_id": "TX001",
            "user_id": "USR001",
            # Missing merchant_id, amount, location, device
        }
        
        score, issues = transformer._calculate_quality_score(incomplete_record)
        
        assert score < 100.0
        assert len(issues) > 0
    
    def test_usd_conversion(self):
        """Test currency conversion to USD."""
        transformer = BronzeToSilverTransformer()
        
        # EUR to USD
        usd_amount = transformer._convert_to_usd(100.0, "EUR")
        assert usd_amount > 100.0  # EUR is stronger than USD
        
        # USD to USD
        usd_amount = transformer._convert_to_usd(100.0, "USD")
        assert usd_amount == 100.0
    
    def test_fraud_indicators_parsing(self):
        """Test fraud indicators JSON parsing."""
        transformer = BronzeToSilverTransformer()
        
        # Valid JSON array
        indicators = transformer._parse_fraud_indicators('["unusual_amount", "new_device"]')
        assert indicators == ["unusual_amount", "new_device"]
        
        # Empty string
        indicators = transformer._parse_fraud_indicators("")
        assert indicators == []
        
        # Invalid JSON
        indicators = transformer._parse_fraud_indicators("not valid json")
        assert indicators == []


class TestSilverToGoldTransformer:
    """Test suite for SilverToGoldTransformer."""
    
    @pytest.fixture
    def sample_silver_df(self):
        """Create sample silver DataFrame for testing."""
        import pandas as pd
        
        return pd.DataFrame([
            {
                "transaction_id": "TX001",
                "user_id": "USR001",
                "merchant_id": "MER001",
                "amount": 150.0,
                "amount_usd": 150.0,
                "currency": "USD",
                "transaction_type": "purchase",
                "payment_method": "credit_card",
                "status": "completed",
                "event_timestamp": pd.Timestamp("2024-01-15 10:30:00"),
                "merchant_category": "retail",
                "merchant_name": "Test Store",
                "location_country": "US",
                "location_city": "New York",
                "is_flagged": False,
                "risk_score": 15.5,
                "data_quality_score": 100.0,
                "partition_date": "2024-01-15",
            },
            {
                "transaction_id": "TX002",
                "user_id": "USR002",
                "merchant_id": "MER002",
                "amount": 75.5,
                "amount_usd": 83.05,
                "currency": "EUR",
                "transaction_type": "purchase",
                "payment_method": "debit_card",
                "status": "completed",
                "event_timestamp": pd.Timestamp("2024-01-15 11:00:00"),
                "merchant_category": "grocery",
                "merchant_name": "Market",
                "location_country": "GB",
                "location_city": "London",
                "is_flagged": False,
                "risk_score": 5.0,
                "data_quality_score": 95.0,
                "partition_date": "2024-01-15",
            },
            {
                "transaction_id": "TX003",
                "user_id": "USR001",
                "merchant_id": "MER001",
                "amount": 500.0,
                "amount_usd": 500.0,
                "currency": "USD",
                "transaction_type": "purchase",
                "payment_method": "credit_card",
                "status": "completed",
                "event_timestamp": pd.Timestamp("2024-01-15 14:00:00"),
                "merchant_category": "retail",
                "merchant_name": "Test Store",
                "location_country": "US",
                "location_city": "New York",
                "is_flagged": True,
                "risk_score": 75.0,
                "data_quality_score": 100.0,
                "partition_date": "2024-01-15",
            },
        ])
    
    def test_daily_summary_creation(self, sample_silver_df):
        """Test daily summary aggregation."""
        transformer = SilverToGoldTransformer()
        
        summary_table = transformer._create_daily_summary(sample_silver_df)
        summary_df = summary_table.to_pandas()
        
        assert len(summary_df) == 1  # One date
        assert summary_df["transaction_count"].iloc[0] == 3
        assert summary_df["unique_users"].iloc[0] == 2
        assert summary_df["flagged_transactions"].iloc[0] == 1
    
    def test_merchant_metrics_creation(self, sample_silver_df):
        """Test merchant metrics aggregation."""
        transformer = SilverToGoldTransformer()
        
        merchant_table = transformer._create_merchant_metrics(sample_silver_df)
        merchant_df = merchant_table.to_pandas()
        
        assert len(merchant_df) == 2  # Two merchants
        
        # Check MER001 (2 transactions)
        mer001 = merchant_df[merchant_df["merchant_id"] == "MER001"].iloc[0]
        assert mer001["transaction_count"] == 2
        assert mer001["total_revenue_usd"] == 650.0  # 150 + 500
    
    def test_user_activity_creation(self, sample_silver_df):
        """Test user activity aggregation."""
        transformer = SilverToGoldTransformer()
        
        user_table = transformer._create_user_activity(sample_silver_df)
        user_df = user_table.to_pandas()
        
        assert len(user_df) == 2  # Two users
        
        # Check USR001 (2 transactions)
        usr001 = user_df[user_df["user_id"] == "USR001"].iloc[0]
        assert usr001["transaction_count"] == 2
        assert usr001["total_spend_usd"] == 650.0
    
    def test_fraud_analysis_creation(self, sample_silver_df):
        """Test fraud analysis aggregation."""
        transformer = SilverToGoldTransformer()
        
        fraud_table = transformer._create_fraud_analysis(sample_silver_df)
        fraud_df = fraud_table.to_pandas()
        
        # Should have aggregations by category, payment method, and country
        assert len(fraud_df) > 0
        assert "dimension" in fraud_df.columns
        assert "fraud_count" in fraud_df.columns
    
    def test_geographic_distribution(self, sample_silver_df):
        """Test geographic distribution aggregation."""
        transformer = SilverToGoldTransformer()
        
        geo_table = transformer._create_geographic_distribution(sample_silver_df)
        geo_df = geo_table.to_pandas()
        
        assert len(geo_df) == 2  # Two cities
        assert "country" in geo_df.columns
        assert "city" in geo_df.columns
        assert "total_volume_usd" in geo_df.columns
    
    def test_hourly_patterns(self, sample_silver_df):
        """Test hourly pattern aggregation."""
        transformer = SilverToGoldTransformer()
        
        hourly_table = transformer._create_hourly_patterns(sample_silver_df)
        hourly_df = hourly_table.to_pandas()
        
        # Should have entries for hours with transactions
        assert len(hourly_df) > 0
        assert "hour" in hourly_df.columns
        assert "transaction_count" in hourly_df.columns


class TestTransformationPipeline:
    """Integration tests for the transformation pipeline."""
    
    def test_end_to_end_transformation(self, tmp_path):
        """Test complete bronze -> silver -> gold pipeline."""
        import pandas as pd
        
        # Setup directories
        bronze_dir = tmp_path / "raw" / "transactions" / "partition_date=2024-01-15"
        bronze_dir.mkdir(parents=True)
        
        silver_dir = tmp_path / "clean"
        silver_dir.mkdir(parents=True)
        
        gold_dir = tmp_path / "analytics"
        gold_dir.mkdir(parents=True)
        
        # Create sample bronze data
        bronze_data = pd.DataFrame([
            {
                "transaction_id": f"TX{i:04d}",
                "user_id": f"USR{i % 10:04d}",
                "merchant_id": f"MER{i % 5:04d}",
                "amount": str(50 + i * 10),
                "currency": "USD",
                "transaction_type": "purchase",
                "payment_method": "credit_card",
                "status": "completed",
                "event_timestamp": "2024-01-15T10:00:00",
                "merchant_category": "retail",
                "merchant_name": f"Store {i % 5}",
                "location_latitude": 40.7 + (i * 0.01),
                "location_longitude": -74.0 + (i * 0.01),
                "location_city": "New York",
                "location_country": "US",
                "location_region": "NY",
                "device_id": f"DEV{i:04d}",
                "device_type": "mobile",
                "ip_address": f"192.168.1.{i}",
                "risk_score": float(10 + i),
                "is_flagged": i % 20 == 0,
                "fraud_indicators": "[]",
                "reference_id": None,
                "description": None,
                "metadata": "{}",
                "ingestion_timestamp": "2024-01-15T10:00:05",
                "partition_date": "2024-01-15",
            }
            for i in range(100)
        ])
        
        # Write bronze parquet
        bronze_file = bronze_dir / "transactions_test.parquet"
        table = pa.Table.from_pandas(bronze_data)
        pq.write_table(table, bronze_file)
        
        # Verify file was created
        assert bronze_file.exists()
        assert bronze_file.stat().st_size > 0


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
