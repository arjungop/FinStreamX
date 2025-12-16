"""
Transaction validation logic for the FinStreamX platform.

Implements comprehensive validation rules for fintech transactions:
- Schema validation (structure and types)
- Duplicate detection (within time window)
- Amount bounds checking
- Late event detection
- Business rule validation
"""

from datetime import datetime, timedelta
from decimal import Decimal
from typing import Optional, Set
import structlog

from src.config import get_settings
from src.schemas.transaction import (
    TransactionEvent,
    ValidationResult,
    Currency,
    TransactionType,
    TransactionStatus,
)

logger = structlog.get_logger(__name__)


class TransactionValidator:
    """
    Comprehensive transaction validator with multi-layer validation rules.
    
    Validation layers:
    1. Schema validation (handled by Pydantic)
    2. Duplicate detection (using in-memory LRU cache)
    3. Amount bounds checking
    4. Late event detection
    5. Business rule validation
    """
    
    def __init__(
        self,
        dedup_window_seconds: int = 3600,
        dedup_cache_size: int = 100000,
    ):
        """
        Initialize the validator.
        
        Args:
            dedup_window_seconds: Time window for duplicate detection
            dedup_cache_size: Maximum size of deduplication cache
        """
        self.settings = get_settings()
        self.dedup_window_seconds = dedup_window_seconds
        self.dedup_cache_size = dedup_cache_size
        
        # Deduplication cache: {transaction_id: timestamp}
        self._seen_transactions: dict[str, datetime] = {}
        
        # Statistics
        self.stats = {
            "total_validated": 0,
            "valid": 0,
            "invalid_schema": 0,
            "invalid_duplicate": 0,
            "invalid_amount": 0,
            "invalid_late": 0,
            "invalid_business_rule": 0,
        }
        
        logger.info(
            "TransactionValidator initialized",
            dedup_window_seconds=dedup_window_seconds,
            dedup_cache_size=dedup_cache_size,
        )
    
    def _cleanup_dedup_cache(self):
        """Remove expired entries from deduplication cache."""
        if len(self._seen_transactions) < self.dedup_cache_size:
            return
        
        cutoff = datetime.utcnow() - timedelta(seconds=self.dedup_window_seconds)
        expired = [
            tid for tid, ts in self._seen_transactions.items()
            if ts < cutoff
        ]
        
        for tid in expired:
            del self._seen_transactions[tid]
        
        if expired:
            logger.debug(
                "Cleaned up dedup cache",
                entries_removed=len(expired),
                cache_size=len(self._seen_transactions),
            )
    
    def _check_duplicate(self, transaction: TransactionEvent) -> Optional[str]:
        """
        Check if transaction is a duplicate.
        
        Args:
            transaction: Transaction to check
            
        Returns:
            Error message if duplicate, None otherwise
        """
        self._cleanup_dedup_cache()
        
        tid = transaction.transaction_id
        
        if tid in self._seen_transactions:
            original_time = self._seen_transactions[tid]
            return (
                f"Duplicate transaction detected. Original seen at "
                f"{original_time.isoformat()}. Transaction ID: {tid}"
            )
        
        # Add to cache
        self._seen_transactions[tid] = datetime.utcnow()
        return None
    
    def _check_amount_bounds(self, transaction: TransactionEvent) -> Optional[str]:
        """
        Check if transaction amount is within acceptable bounds.
        
        Args:
            transaction: Transaction to check
            
        Returns:
            Error message if out of bounds, None otherwise
        """
        config = self.settings.validation
        amount = float(transaction.amount)
        
        if amount < config.min_transaction_amount:
            return (
                f"Transaction amount {amount} is below minimum "
                f"threshold of {config.min_transaction_amount}"
            )
        
        if amount > config.max_transaction_amount:
            return (
                f"Transaction amount {amount} exceeds maximum "
                f"threshold of {config.max_transaction_amount}"
            )
        
        return None
    
    def _check_late_event(self, transaction: TransactionEvent) -> Optional[str]:
        """
        Check if transaction is a late event (beyond acceptable threshold).
        
        Args:
            transaction: Transaction to check
            
        Returns:
            Warning message if late, None otherwise (late events are warnings, not errors)
        """
        config = self.settings.validation
        
        event_time = transaction.event_timestamp
        current_time = datetime.utcnow()
        
        # Handle timezone-naive comparison
        if event_time.tzinfo is not None:
            event_time = event_time.replace(tzinfo=None)
        
        delay_seconds = (current_time - event_time).total_seconds()
        
        if delay_seconds > config.late_event_threshold_seconds:
            return (
                f"Late event detected. Event timestamp: {event_time.isoformat()}, "
                f"delay: {delay_seconds:.0f} seconds "
                f"(threshold: {config.late_event_threshold_seconds}s)"
            )
        
        # Check for future timestamps (clock skew)
        if delay_seconds < -60:  # More than 1 minute in the future
            return (
                f"Future timestamp detected. Event timestamp: {event_time.isoformat()}, "
                f"appears to be {abs(delay_seconds):.0f} seconds in the future"
            )
        
        return None
    
    def _check_currency(self, transaction: TransactionEvent) -> Optional[str]:
        """
        Check if currency is supported.
        
        Args:
            transaction: Transaction to check
            
        Returns:
            Error message if unsupported, None otherwise
        """
        config = self.settings.validation
        currency = transaction.currency
        
        # Handle both enum and string
        currency_str = currency.value if hasattr(currency, "value") else str(currency)
        
        if currency_str not in config.allowed_currencies:
            return (
                f"Unsupported currency: {currency_str}. "
                f"Allowed currencies: {config.allowed_currencies}"
            )
        
        return None
    
    def _check_business_rules(self, transaction: TransactionEvent) -> list[str]:
        """
        Check business-specific validation rules.
        
        Args:
            transaction: Transaction to check
            
        Returns:
            List of error messages for violated rules
        """
        errors = []
        
        # Rule 1: Refunds must not exceed a certain amount
        if transaction.transaction_type == TransactionType.REFUND:
            if float(transaction.amount) > 10000:
                errors.append(
                    f"Refund amount {transaction.amount} exceeds maximum refund limit of 10000"
                )
        
        # Rule 2: Flagged transactions should have a risk score
        if transaction.is_flagged and transaction.risk_score is None:
            errors.append(
                "Flagged transaction must have a risk score"
            )
        
        # Rule 3: High-value transactions should have device info
        if float(transaction.amount) > 5000 and transaction.device_info is None:
            errors.append(
                "High-value transactions (>5000) must include device information"
            )
        
        # Rule 4: Crypto payments not allowed for certain categories
        from src.schemas.transaction import PaymentMethod, MerchantCategory
        if (
            transaction.payment_method == PaymentMethod.CRYPTO and
            transaction.merchant_category in [
                MerchantCategory.GROCERY,
                MerchantCategory.HEALTHCARE,
            ]
        ):
            errors.append(
                f"Cryptocurrency payments not allowed for "
                f"{transaction.merchant_category} category"
            )
        
        # Rule 5: Transaction ID format validation
        if not transaction.transaction_id or len(transaction.transaction_id) < 10:
            errors.append(
                "Transaction ID must be at least 10 characters"
            )
        
        return errors
    
    def validate(self, transaction: TransactionEvent) -> ValidationResult:
        """
        Perform comprehensive validation on a transaction.
        
        Args:
            transaction: Transaction to validate
            
        Returns:
            ValidationResult with validation status and any errors/warnings
        """
        self.stats["total_validated"] += 1
        
        errors: list[str] = []
        warnings: list[str] = []
        
        # Check for duplicates
        dup_error = self._check_duplicate(transaction)
        if dup_error:
            errors.append(dup_error)
            self.stats["invalid_duplicate"] += 1
        
        # Check amount bounds
        amount_error = self._check_amount_bounds(transaction)
        if amount_error:
            errors.append(amount_error)
            self.stats["invalid_amount"] += 1
        
        # Check for late events (warning only)
        late_warning = self._check_late_event(transaction)
        if late_warning:
            warnings.append(late_warning)
            self.stats["invalid_late"] += 1
        
        # Check currency
        currency_error = self._check_currency(transaction)
        if currency_error:
            errors.append(currency_error)
            self.stats["invalid_business_rule"] += 1
        
        # Check business rules
        business_errors = self._check_business_rules(transaction)
        if business_errors:
            errors.extend(business_errors)
            self.stats["invalid_business_rule"] += len(business_errors)
        
        # Determine overall validity
        is_valid = len(errors) == 0
        
        if is_valid:
            self.stats["valid"] += 1
        
        result = ValidationResult(
            transaction_id=transaction.transaction_id,
            is_valid=is_valid,
            errors=errors,
            warnings=warnings,
        )
        
        # Log validation result
        if not is_valid:
            logger.warning(
                "Transaction validation failed",
                transaction_id=transaction.transaction_id,
                errors=errors,
                warnings=warnings,
            )
        elif warnings:
            logger.info(
                "Transaction validated with warnings",
                transaction_id=transaction.transaction_id,
                warnings=warnings,
            )
        
        return result
    
    def validate_batch(
        self,
        transactions: list[TransactionEvent],
    ) -> tuple[list[TransactionEvent], list[tuple[TransactionEvent, ValidationResult]]]:
        """
        Validate a batch of transactions.
        
        Args:
            transactions: List of transactions to validate
            
        Returns:
            Tuple of (valid_transactions, list of (invalid_transaction, result))
        """
        valid = []
        invalid = []
        
        for transaction in transactions:
            result = self.validate(transaction)
            if result.is_valid:
                valid.append(transaction)
            else:
                invalid.append((transaction, result))
        
        logger.info(
            "Batch validation complete",
            total=len(transactions),
            valid=len(valid),
            invalid=len(invalid),
        )
        
        return valid, invalid
    
    def get_stats(self) -> dict:
        """Get validation statistics."""
        return {
            **self.stats,
            "cache_size": len(self._seen_transactions),
        }
    
    def reset_stats(self):
        """Reset validation statistics."""
        for key in self.stats:
            self.stats[key] = 0
    
    def clear_cache(self):
        """Clear the deduplication cache."""
        self._seen_transactions.clear()
        logger.info("Deduplication cache cleared")


class SchemaValidator:
    """
    Static schema validation utilities.
    
    These methods validate raw dictionaries before they're
    converted to Pydantic models.
    """
    
    REQUIRED_FIELDS = {
        "user_id",
        "merchant_id",
        "amount",
        "currency",
        "transaction_type",
        "payment_method",
        "merchant_category",
    }
    
    @classmethod
    def validate_schema(cls, data: dict) -> tuple[bool, list[str]]:
        """
        Validate that required fields are present.
        
        Args:
            data: Raw transaction dictionary
            
        Returns:
            Tuple of (is_valid, list of errors)
        """
        errors = []
        
        # Check required fields
        missing = cls.REQUIRED_FIELDS - set(data.keys())
        if missing:
            errors.append(f"Missing required fields: {missing}")
        
        # Check field types
        if "amount" in data:
            try:
                float(data["amount"])
            except (TypeError, ValueError):
                errors.append(f"Invalid amount format: {data['amount']}")
        
        # Check transaction_id if present
        if "transaction_id" in data:
            tid = data["transaction_id"]
            if not isinstance(tid, str) or len(tid) < 1:
                errors.append("transaction_id must be a non-empty string")
        
        return len(errors) == 0, errors
    
    @classmethod
    def sanitize(cls, data: dict) -> dict:
        """
        Sanitize input data by removing unexpected fields and normalizing values.
        
        Args:
            data: Raw transaction dictionary
            
        Returns:
            Sanitized dictionary
        """
        # Remove any None values
        sanitized = {k: v for k, v in data.items() if v is not None}
        
        # Normalize string fields
        string_fields = ["user_id", "merchant_id", "transaction_id", "currency"]
        for field in string_fields:
            if field in sanitized and isinstance(sanitized[field], str):
                sanitized[field] = sanitized[field].strip()
        
        # Normalize amount
        if "amount" in sanitized:
            try:
                sanitized["amount"] = str(Decimal(str(sanitized["amount"])))
            except Exception:
                pass  # Let validation handle invalid amounts
        
        return sanitized
