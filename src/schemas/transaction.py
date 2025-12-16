"""
Pydantic schema definitions for fintech transaction events.
Provides strict validation for all transaction data flowing through the platform.
"""

from datetime import datetime
from decimal import Decimal
from enum import Enum
from typing import Optional
from pydantic import BaseModel, Field, field_validator, model_validator
import uuid


class TransactionType(str, Enum):
    """Supported transaction types in the platform."""
    PURCHASE = "purchase"
    REFUND = "refund"
    TRANSFER = "transfer"
    WITHDRAWAL = "withdrawal"
    DEPOSIT = "deposit"


class TransactionStatus(str, Enum):
    """Transaction processing status."""
    PENDING = "pending"
    COMPLETED = "completed"
    FAILED = "failed"
    CANCELLED = "cancelled"
    FLAGGED = "flagged"


class PaymentMethod(str, Enum):
    """Supported payment methods."""
    CREDIT_CARD = "credit_card"
    DEBIT_CARD = "debit_card"
    BANK_TRANSFER = "bank_transfer"
    DIGITAL_WALLET = "digital_wallet"
    CRYPTO = "crypto"


class Currency(str, Enum):
    """Supported currencies."""
    USD = "USD"
    EUR = "EUR"
    GBP = "GBP"
    INR = "INR"
    JPY = "JPY"
    CAD = "CAD"
    AUD = "AUD"


class MerchantCategory(str, Enum):
    """Merchant Category Codes (MCC) groups."""
    RETAIL = "retail"
    GROCERY = "grocery"
    RESTAURANT = "restaurant"
    TRAVEL = "travel"
    ENTERTAINMENT = "entertainment"
    UTILITIES = "utilities"
    HEALTHCARE = "healthcare"
    EDUCATION = "education"
    FINANCIAL_SERVICES = "financial_services"
    TECHNOLOGY = "technology"


class GeoLocation(BaseModel):
    """Geographic location for transaction origin."""
    latitude: float = Field(..., ge=-90, le=90)
    longitude: float = Field(..., ge=-180, le=180)
    city: Optional[str] = None
    country: str = Field(..., min_length=2, max_length=2)  # ISO 3166-1 alpha-2
    region: Optional[str] = None


class DeviceInfo(BaseModel):
    """Device information for fraud detection."""
    device_id: str = Field(..., min_length=1)
    device_type: str = Field(..., pattern="^(mobile|desktop|tablet|pos_terminal|atm)$")
    ip_address: Optional[str] = None
    user_agent: Optional[str] = None


class TransactionEvent(BaseModel):
    """
    Core transaction event schema.
    
    This is the primary data structure for all financial transactions
    flowing through the FinStreamX platform.
    """
    # Identifiers
    transaction_id: str = Field(
        default_factory=lambda: str(uuid.uuid4()),
        description="Unique transaction identifier (UUID)"
    )
    user_id: str = Field(..., min_length=1, description="User/customer identifier")
    merchant_id: str = Field(..., min_length=1, description="Merchant identifier")
    
    # Transaction Details
    amount: Decimal = Field(
        ...,
        gt=0,
        le=Decimal("1000000.00"),
        description="Transaction amount (positive value)"
    )
    currency: Currency = Field(..., description="ISO 4217 currency code")
    transaction_type: TransactionType = Field(..., description="Type of transaction")
    payment_method: PaymentMethod = Field(..., description="Payment method used")
    
    # Status & Timestamps
    status: TransactionStatus = Field(
        default=TransactionStatus.PENDING,
        description="Current transaction status"
    )
    event_timestamp: datetime = Field(
        default_factory=datetime.utcnow,
        description="When the transaction occurred"
    )
    processed_timestamp: Optional[datetime] = Field(
        default=None,
        description="When the transaction was processed"
    )
    
    # Merchant Info
    merchant_category: MerchantCategory = Field(..., description="Merchant category code")
    merchant_name: Optional[str] = Field(default=None, max_length=255)
    
    # Location & Device
    location: Optional[GeoLocation] = Field(default=None, description="Transaction location")
    device_info: Optional[DeviceInfo] = Field(default=None, description="Device used")
    
    # Risk & Fraud
    risk_score: Optional[float] = Field(
        default=None,
        ge=0,
        le=100,
        description="ML-computed risk score (0-100)"
    )
    is_flagged: bool = Field(default=False, description="Flagged for manual review")
    fraud_indicators: list[str] = Field(
        default_factory=list,
        description="List of triggered fraud rules"
    )
    
    # Metadata
    reference_id: Optional[str] = Field(
        default=None,
        description="External reference (e.g., order ID)"
    )
    description: Optional[str] = Field(default=None, max_length=500)
    metadata: dict = Field(default_factory=dict, description="Additional custom fields")
    
    @field_validator("amount", mode="before")
    @classmethod
    def convert_amount_to_decimal(cls, v):
        """Ensure amount is a Decimal for precise financial calculations."""
        if isinstance(v, (int, float, str)):
            return Decimal(str(v))
        return v
    
    @model_validator(mode="after")
    def validate_refund_has_reference(self):
        """Refunds should have a reference to the original transaction."""
        if self.transaction_type == TransactionType.REFUND and not self.reference_id:
            # Log warning but don't fail - reference might be in metadata
            pass
        return self
    
    def to_dict(self) -> dict:
        """Convert to dictionary for serialization."""
        data = self.model_dump()
        # Convert Decimal to string for JSON serialization
        data["amount"] = str(data["amount"])
        # Convert datetime to ISO format
        data["event_timestamp"] = data["event_timestamp"].isoformat()
        if data["processed_timestamp"]:
            data["processed_timestamp"] = data["processed_timestamp"].isoformat()
        return data
    
    @classmethod
    def from_dict(cls, data: dict) -> "TransactionEvent":
        """Create from dictionary (e.g., from JSON)."""
        # Handle datetime parsing
        if isinstance(data.get("event_timestamp"), str):
            data["event_timestamp"] = datetime.fromisoformat(
                data["event_timestamp"].replace("Z", "+00:00")
            )
        if data.get("processed_timestamp") and isinstance(data["processed_timestamp"], str):
            data["processed_timestamp"] = datetime.fromisoformat(
                data["processed_timestamp"].replace("Z", "+00:00")
            )
        return cls(**data)

    class Config:
        """Pydantic configuration."""
        use_enum_values = True
        json_encoders = {
            Decimal: str,
            datetime: lambda v: v.isoformat()
        }


class TransactionBatch(BaseModel):
    """Batch of transactions for bulk processing."""
    batch_id: str = Field(default_factory=lambda: str(uuid.uuid4()))
    transactions: list[TransactionEvent] = Field(..., min_length=1)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    source: str = Field(default="streaming", description="Data source identifier")
    
    @property
    def total_amount(self) -> Decimal:
        """Calculate total amount in the batch."""
        return sum(t.amount for t in self.transactions)
    
    @property
    def transaction_count(self) -> int:
        """Get number of transactions in batch."""
        return len(self.transactions)


class ValidationResult(BaseModel):
    """Result of transaction validation."""
    transaction_id: str
    is_valid: bool
    errors: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)
    validated_at: datetime = Field(default_factory=datetime.utcnow)
