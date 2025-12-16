"""
Unit tests for transaction validators.
"""

import pytest
from datetime import datetime, timedelta
from decimal import Decimal

from src.schemas.transaction import (
    TransactionEvent,
    TransactionType,
    TransactionStatus,
    PaymentMethod,
    Currency,
    MerchantCategory,
    GeoLocation,
    DeviceInfo,
)
from src.validators.transaction_validator import TransactionValidator


class TestTransactionValidator:
    """Test suite for TransactionValidator."""
    
    @pytest.fixture
    def validator(self):
        """Create a fresh validator for each test."""
        return TransactionValidator(
            dedup_window_seconds=3600,
            dedup_cache_size=1000,
        )
    
    @pytest.fixture
    def valid_transaction(self):
        """Create a valid transaction for testing."""
        return TransactionEvent(
            transaction_id="TX-TEST-001",
            user_id="USR000001",
            merchant_id="MER001",
            amount=Decimal("100.00"),
            currency=Currency.USD,
            transaction_type=TransactionType.PURCHASE,
            payment_method=PaymentMethod.CREDIT_CARD,
            merchant_category=MerchantCategory.RETAIL,
            status=TransactionStatus.COMPLETED,
            event_timestamp=datetime.utcnow(),
            location=GeoLocation(
                latitude=40.7128,
                longitude=-74.0060,
                city="New York",
                country="US",
            ),
            device_info=DeviceInfo(
                device_id="DEV123456",
                device_type="mobile",
            ),
        )
    
    def test_valid_transaction_passes(self, validator, valid_transaction):
        """Test that a valid transaction passes validation."""
        result = validator.validate(valid_transaction)
        
        assert result.is_valid is True
        assert len(result.errors) == 0
    
    def test_duplicate_detection(self, validator, valid_transaction):
        """Test that duplicate transactions are detected."""
        # First validation should pass
        result1 = validator.validate(valid_transaction)
        assert result1.is_valid is True
        
        # Second validation of same transaction should fail
        result2 = validator.validate(valid_transaction)
        assert result2.is_valid is False
        assert any("Duplicate" in e for e in result2.errors)
    
    def test_amount_too_low(self, validator, valid_transaction):
        """Test that amounts below minimum are rejected."""
        valid_transaction.amount = Decimal("0.001")
        
        result = validator.validate(valid_transaction)
        
        assert result.is_valid is False
        assert any("below minimum" in e for e in result.errors)
    
    def test_amount_too_high(self, validator, valid_transaction):
        """Test that amounts above maximum are rejected."""
        valid_transaction.amount = Decimal("9999999.99")
        
        result = validator.validate(valid_transaction)
        
        assert result.is_valid is False
        assert any("exceeds maximum" in e for e in result.errors)
    
    def test_late_event_detection(self, validator, valid_transaction):
        """Test that late events are flagged as warnings."""
        # Set event timestamp to 2 hours ago
        valid_transaction.event_timestamp = datetime.utcnow() - timedelta(hours=2)
        
        result = validator.validate(valid_transaction)
        
        # Late events are warnings, not errors
        assert result.is_valid is True
        assert any("Late event" in w for w in result.warnings)
    
    def test_future_timestamp_detection(self, validator, valid_transaction):
        """Test that future timestamps are flagged."""
        # Set event timestamp to 2 hours in the future
        valid_transaction.event_timestamp = datetime.utcnow() + timedelta(hours=2)
        
        result = validator.validate(valid_transaction)
        
        assert any("Future timestamp" in w for w in result.warnings)
    
    def test_refund_amount_limit(self, validator, valid_transaction):
        """Test that large refunds are rejected."""
        valid_transaction.transaction_type = TransactionType.REFUND
        valid_transaction.amount = Decimal("15000.00")
        valid_transaction.reference_id = "ORIG-TX-001"
        
        result = validator.validate(valid_transaction)
        
        assert result.is_valid is False
        assert any("refund limit" in e.lower() for e in result.errors)
    
    def test_flagged_without_risk_score(self, validator, valid_transaction):
        """Test that flagged transactions require risk score."""
        valid_transaction.is_flagged = True
        valid_transaction.risk_score = None
        
        result = validator.validate(valid_transaction)
        
        assert result.is_valid is False
        assert any("risk score" in e.lower() for e in result.errors)
    
    def test_high_value_requires_device_info(self, validator):
        """Test that high-value transactions require device info."""
        transaction = TransactionEvent(
            transaction_id="TX-HIGH-001",
            user_id="USR000001",
            merchant_id="MER001",
            amount=Decimal("7500.00"),
            currency=Currency.USD,
            transaction_type=TransactionType.PURCHASE,
            payment_method=PaymentMethod.CREDIT_CARD,
            merchant_category=MerchantCategory.RETAIL,
            device_info=None,  # Missing device info
        )
        
        result = validator.validate(transaction)
        
        assert result.is_valid is False
        assert any("device information" in e.lower() for e in result.errors)
    
    def test_batch_validation(self, validator):
        """Test batch validation functionality."""
        transactions = [
            TransactionEvent(
                transaction_id=f"TX-BATCH-{i:03d}",
                user_id="USR000001",
                merchant_id="MER001",
                amount=Decimal("50.00"),
                currency=Currency.USD,
                transaction_type=TransactionType.PURCHASE,
                payment_method=PaymentMethod.CREDIT_CARD,
                merchant_category=MerchantCategory.RETAIL,
                device_info=DeviceInfo(device_id=f"DEV{i}", device_type="mobile"),
            )
            for i in range(10)
        ]
        
        valid, invalid = validator.validate_batch(transactions)
        
        assert len(valid) == 10
        assert len(invalid) == 0
    
    def test_stats_tracking(self, validator, valid_transaction):
        """Test that validation statistics are tracked."""
        validator.validate(valid_transaction)
        
        stats = validator.get_stats()
        
        assert stats["total_validated"] == 1
        assert stats["valid"] == 1
    
    def test_cache_cleanup(self, validator):
        """Test that deduplication cache is cleaned up."""
        # Add many transactions
        for i in range(100):
            tx = TransactionEvent(
                transaction_id=f"TX-CACHE-{i:04d}",
                user_id="USR000001",
                merchant_id="MER001",
                amount=Decimal("25.00"),
                currency=Currency.USD,
                transaction_type=TransactionType.PURCHASE,
                payment_method=PaymentMethod.CREDIT_CARD,
                merchant_category=MerchantCategory.RETAIL,
                device_info=DeviceInfo(device_id="DEV123", device_type="mobile"),
            )
            validator.validate(tx)
        
        stats = validator.get_stats()
        assert stats["cache_size"] <= validator.dedup_cache_size


class TestSchemaValidator:
    """Test suite for SchemaValidator."""
    
    def test_required_fields_missing(self):
        """Test detection of missing required fields."""
        from src.validators.transaction_validator import SchemaValidator
        
        incomplete_data = {
            "amount": "100.00",
            "currency": "USD",
        }
        
        is_valid, errors = SchemaValidator.validate_schema(incomplete_data)
        
        assert is_valid is False
        assert any("Missing required fields" in e for e in errors)
    
    def test_complete_data_passes(self):
        """Test that complete data passes schema validation."""
        from src.validators.transaction_validator import SchemaValidator
        
        complete_data = {
            "user_id": "USR001",
            "merchant_id": "MER001",
            "amount": "100.00",
            "currency": "USD",
            "transaction_type": "purchase",
            "payment_method": "credit_card",
            "merchant_category": "retail",
        }
        
        is_valid, errors = SchemaValidator.validate_schema(complete_data)
        
        assert is_valid is True
        assert len(errors) == 0
    
    def test_sanitize_removes_none(self):
        """Test that sanitize removes None values."""
        from src.validators.transaction_validator import SchemaValidator
        
        data = {
            "user_id": "USR001",
            "merchant_id": None,
            "amount": "100.00",
        }
        
        sanitized = SchemaValidator.sanitize(data)
        
        assert "merchant_id" not in sanitized
        assert sanitized["user_id"] == "USR001"


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
